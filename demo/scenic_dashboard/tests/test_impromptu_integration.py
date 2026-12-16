"""Exercise the CARLA policy and local serving protocol together, without a GPU."""

import json
import math
import os
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np

from scenic_integration.impromptu_vla import ImpromptuAgent, preflight
from demo.scenic_dashboard.serve_impromptu import Generation, ImpromptuServer


VALID_TRAJECTORY = (
    "<PLANNING>Predicted future movement details for the next 3 seconds "
    "(sampled at 0.5-second intervals), including BEV location in x and y directions "
    "(in meters). Positive x means forward direction while positive y means leftwards. "
    "The output is formatted as [x, y]: "
    "[2,1], [4,2], [6,3], [8,4], [10,5], [12,6]</PLANNING>"
)


class StubBackend:
    def __init__(self):
        self.requests = []
        self.response = VALID_TRAJECTORY

    def generate(self, request):
        self.requests.append(request)
        return Generation(self.response, 100, 60)


class StubSensorInterface:
    def __init__(self):
        self.samples = {}
        self.calls = 0

    def get_data(self):
        self.calls += 1
        return self.samples


class StubCarla:
    Location = SimpleNamespace
    VehicleControl = SimpleNamespace


class StubVehicle:
    def __init__(self):
        self.applied_controls = []
        self.transform = SimpleNamespace(location=SimpleNamespace(x=100.0, y=200.0, z=0.1),
                                         rotation=SimpleNamespace(yaw=0.0, pitch=0.0, roll=0.0))

    def get_transform(self):
        return self.transform

    def get_world(self):
        return SimpleNamespace(get_settings=lambda: SimpleNamespace(fixed_delta_seconds=0.05))

    def apply_control(self, control):
        self.applied_controls.append(control)


class StubPID:
    def __init__(self):
        self.calls = []

    def run_step(self, target_speed, waypoint):
        self.calls.append((target_speed, waypoint.transform.location))
        return SimpleNamespace(throttle=0.2, brake=0.0, steer=-0.1, manual_gear_shift=True)


class ImpromptuIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.backend = StubBackend()
        self.server = ImpromptuServer(("127.0.0.1", 0), self.backend)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01})
        self.thread.start()
        self.addCleanup(self.close_server)
        self.settings = {"endpoint": f"http://127.0.0.1:{self.server.server_address[1]}/v1"}
        self.clock = SimpleNamespace(time=0.0)
        self.clock.get_time = lambda: self.clock.time
        self.sensors = StubSensorInterface()
        for sensor_id, bgra in (("CAM_FRONT", (0, 0, 255, 255)),
                                ("CAM_FRONT_LEFT", (0, 255, 0, 255)),
                                ("CAM_FRONT_RIGHT", (255, 0, 0, 255))):
            pixels = np.empty((900, 1600, 4), dtype=np.uint8)
            pixels[:] = bgra
            self.sensors.samples[sensor_id] = (10, pixels)
        self.sensors.samples["speed"] = (10, {"speed": 4.0})
        self.sensors.samples["imu"] = (10, np.array([1.0, 0.5, 0, 0, 0, 0, 0]))
        self.vehicle = StubVehicle()
        self.pid = StubPID()
        # Protocol/control fixtures deliberately start moving. Select the
        # comparison startup behavior explicitly; settling is tested below.
        with patch.dict(os.environ, {"METSR_IMPROMPTU_STARTUP": "spike_only"}):
            self.agent = ImpromptuAgent(self.settings, self.sensors, StubCarla, self.clock,
                                       pid_factory=lambda *args, **kwargs: self.pid)
        route = [(SimpleNamespace(location=SimpleNamespace(x=x, y=200.0, z=0.1)),
                  SimpleNamespace(name="LANEFOLLOW")) for x in (100, 150, 200)]
        self.agent.set_global_plan([], route)
        self.addCleanup(self.agent.destroy)

    def close_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

    def test_released_front_contract_round_trip_keeps_inline_image_and_strict_rejection(self):
        with patch.dict(os.environ, {"METSR_IMPROMPTU_STARTUP": "spike_only",
                                    "METSR_IMPROMPTU_INPUT": "released_front_positions"}):
            agent = ImpromptuAgent(self.settings, self.sensors, StubCarla, self.clock,
                                  pid_factory=lambda *args, **kwargs: self.pid)
        self.addCleanup(agent.destroy)
        agent.set_global_plan([], self.agent._route)
        control = agent(self.vehicle)
        self.assertEqual(control.throttle, .2)
        request = self.backend.requests[-1]
        self.assertEqual(len(request.images), 1)
        self.assertEqual(request.images[0].getpixel((0, 0)), (255, 0, 0))
        content = request.messages[0]["content"]
        self.assertEqual([item["type"] for item in content], ["text", "image", "text"])
        self.assertTrue(content[0]["text"].endswith("of a vehicle "))
        self.assertTrue(content[2]["text"].startswith(". Your task"))
        self.assertNotIn("<image>", content[0]["text"] + content[2]["text"])
        self.assertFalse(agent.last_prediction["navigation_in_prompt"])
        self.assertEqual(agent.last_prediction["input_profile"], "released_front_positions")
        # A changed input contract must not relax the forward-driving guard.
        self.backend.response = "<PLANNING>" + ",".join(["[-0.12,0]"] * 6) + "</PLANNING>"
        self.clock.time = .5
        with self.assertRaisesRegex(RuntimeError, "reverse/behind-ego"):
            agent(self.vehicle)
        self.assertIsNone(agent._trajectory)
        self.assertEqual(self.vehicle.applied_controls[-1].brake, 1.)

    def test_real_http_preflight_image_order_trajectory_and_control(self):
        result = preflight(self.settings)
        self.assertEqual(result["status"], "ready")
        self.assertEqual(result["model"], "impromptu-vla-3b")
        control = self.agent(self.vehicle)
        self.assertEqual(control.throttle, 0.2)
        self.assertFalse(control.manual_gear_shift)
        self.assertEqual(len(self.backend.requests), 1)
        request = self.backend.requests[0]
        self.assertEqual([image.getpixel((0, 0)) for image in request.images],
                         [(255, 0, 0), (0, 255, 0), (0, 0, 255)])
        self.assertTrue(all(image.width * image.height <= 262144 for image in request.images))
        speed_kmh, target = self.pid.calls[0]
        self.assertAlmostEqual(speed_kmh, math.hypot(2, 1) / 0.5 * 3.6)
        self.assertEqual((target.x, target.y), (102.0, 199.0))
        self.assertEqual(self.agent.last_prediction["waypoints"][0], (2.0, 1.0))
        self.assertEqual(self.agent.last_prediction["waypoint_interval_s"], 0.5)

        # The simulation consumes fresh sensor batches between inferences, while
        # following the fixed world trajectory instead of translating it again.
        self.clock.time = 0.1
        self.vehicle.transform.location.x = 100.4
        self.agent(self.vehicle)
        self.assertEqual(self.sensors.calls, 2)
        self.assertEqual(len(self.backend.requests), 1)
        self.assertEqual((self.pid.calls[-1][1].x, self.pid.calls[-1][1].y), (102.0, 199.0))
        self.clock.time = 0.5
        self.vehicle.transform.location.x = 102.0
        self.sensors.samples["speed"] = (20, {"speed": 5.0})
        self.agent(self.vehicle)
        self.assertEqual(len(self.backend.requests), 2)
        self.assertEqual((self.pid.calls[-1][1].x, self.pid.calls[-1][1].y), (104.0, 199.0))

    def test_malformed_model_response_fails_and_is_audited_with_brake_only(self):
        with tempfile.TemporaryDirectory() as directory:
            audit = Path(directory) / "inferences.jsonl"
            self.agent.set_audit_path(audit)
            for response in ("<PLANNING></PLANNING>", "<PLANNING>[2,0], [4,0]</PLANNING>"):
                self.backend.response = response
                with self.assertRaisesRegex(RuntimeError, "six"):
                    self.agent(self.vehicle)
            self.assertEqual(self.pid.calls, [])
            self.assertEqual([(c.throttle, c.brake) for c in self.vehicle.applied_controls],
                             [(0., 1.), (0., 1.)])
            self.assertIsNone(self.agent.last_prediction)
            records = [json.loads(line) for line in audit.read_text().splitlines()]
            self.assertIn("no waypoints", records[0]["error"])
            self.assertEqual(records[0]["response"], "<PLANNING></PLANNING>")
            record = records[-1]
            self.assertEqual(record["status"], "failed")
            self.assertEqual(record["response"], self.backend.response)
            self.assertIn("Navigation instruction: Go straight.", record["prompt"])

    def test_cruise_intent_keeps_stationary_observations_and_valid_stop(self):
        self.sensors.samples["speed"] = (10, {"speed": 0.0})
        self.sensors.samples["imu"] = (10, np.zeros(7))
        self.backend.response = "<PLANNING>" + ", ".join(["[0,0]"] * 6) + "</PLANNING>"
        # Repeated real HTTP requests must retain measured stationary history,
        # even though the prompt supplies a nonzero desired driving speed.
        for index in range(6):
            self.clock.time = index * 0.5
            control = self.agent(self.vehicle)
            self.assertEqual(control.throttle, 0.0)
            self.assertEqual(control.brake, 1.0)
        self.assertEqual(self.pid.calls, [])
        self.assertEqual(len(self.backend.requests), 6)
        prompt = "\n".join(block["text"] for message in self.backend.requests[-1].messages
                           for block in message["content"] if block["type"] == "text")
        self.assertIn("Driving goal: Follow the route and accelerate smoothly from rest when the road ahead is clear.", prompt)
        self.assertIn("Desired cruising speed is 5.0 m/s; obey stop signs and other traffic rules.", prompt)
        self.assertEqual(prompt.count("Velocity: 0.00 m/s"), 6)
        self.assertNotIn("Velocity: 5.00 m/s", prompt)
        self.assertTrue(self.agent.last_prediction["stationary_prediction"])
        self.assertEqual(self.agent.last_prediction["desired_cruise_speed_mps"], 5.0)
        self.assertEqual(self.agent.last_prediction["target_speed_mps"], 0.0)

    def test_mismatched_served_model_fails_preflight(self):
        with self.assertRaisesRegex(RuntimeError, "does not advertise"):
            preflight({**self.settings, "model": "incorrect-checkpoint-alias"})
        self.assertEqual(self.backend.requests, [])

    def test_default_settling_makes_no_http_request_until_three_current_samples(self):
        route = list(self.agent._route)
        self.agent.destroy()
        self.clock.frame = 10
        self.clock.get_frame = lambda: self.clock.frame
        with patch.dict(os.environ):
            os.environ.pop("METSR_IMPROMPTU_STARTUP", None)
            self.agent = ImpromptuAgent(self.settings, self.sensors, StubCarla, self.clock,
                                       pid_factory=lambda *args, **kwargs: self.pid)
        self.agent.set_global_plan([], route)
        self.addCleanup(self.agent.destroy)
        for index in range(3):
            self.clock.time, self.clock.frame = index * .05, 10 + index
            self.sensors.samples["speed"] = (self.clock.frame, {"speed": 0.})
            self.sensors.samples["imu"] = (self.clock.frame, np.array([0., 0., 9.81, 0., 0., 0., 0.]))
            if index == 0:
                with self.assertWarnsRegex(RuntimeWarning, "startup IMU transient"):
                    control = self.agent(self.vehicle)
            else:
                control = self.agent(self.vehicle)
            if index < 2:
                self.assertEqual((control.throttle, control.brake), (0., 1.))
                self.assertEqual(self.backend.requests, [])
                self.assertEqual(list(self.agent._history), [])
        self.assertEqual(len(self.backend.requests), 1)
        self.assertEqual(self.sensors.calls, 3)
        self.assertEqual(control.throttle, .2)
        self.assertEqual(self.agent.last_prediction["startup_profile"], "settled")
        self.assertEqual(self.agent.last_prediction["startup_gate"]["accepted_frame"], 12)
        self.assertEqual([sample.time for sample in self.agent._history], [.1])


if __name__ == "__main__":
    unittest.main()
