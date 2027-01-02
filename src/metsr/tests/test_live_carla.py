"""CARLA and METS-R on one clock.

Needs Docker, the carla package and a CARLA server that these tests may change:

    METSR_LIVE_TESTS=1 METSR_CARLA=localhost:2000 python -m unittest metsr.tests.test_live_carla

``METSR_TRAFFIC_MANAGER`` is a free port for CARLA's traffic manager, 8000 by default.
"""

import csv
import importlib.util
import math
import os
import unittest

import metsr
from metsr.carla import Carla, CarlaWorld
from metsr.cosim import follow
from metsr.errors import ConfigurationError, CoSimulationError
from metsr.tests.live import LiveCase, simulators_in

ADDRESS = os.environ.get("METSR_CARLA")
TRAFFIC = {"vehicles": 6, "trips_per_hour": 1200}


class HandoffTest(LiveCase):
    """Supply front-bumper samples directly so the native path can be tested without a CARLA server."""

    def front(self, session):
        return session.query_vehicle(17, private_veh=True, transform_coords=True)["data"][0]

    def release(self, session, x, y, bearing=90, z=0):
        if not session.query_capabilities().get("smoothCoSimHandoff"):
            self.skipTest("This simulator predates smooth co-simulation handoffs")
        self.assertEqual(session.set_cosim_road("W_in")["data"][0]["status"], "ok")
        added = session.initialize_cosim_vehicle(17, -80, -4.8, 90, speed=7, segment_id="W_in",
                                                 destination_road_id="E_out", transform_coords=True)
        self.assertEqual(added["data"][0]["status"], "ok", added)
        result = session.teleport_cosim_vehicle(17, x, y, bearing, z=z, speed=7, private_veh=True,
                                                transform_coords=True, segment_resolution="routeProjection")
        self.assertEqual(result["data"][0]["status"], "ok", result)
        before = self.front(session)
        self.assertEqual(before["controlMode"], "cosim")
        self.assertEqual(session.release_cosim_road("W_in")["data"][0]["status"], "ok")
        after = self.front(session)
        self.assertEqual(after["controlMode"], "native")
        for key in ("x", "y", "z", "bearing", "speed", "distanceToSegmentEnd"):
            self.assertAlmostEqual(after[key], before[key], places=5, msg=key)
        return after

    def test_release_preserves_the_pose_and_converges_as_the_car_moves(self):
        with self.launch("intersection", seed=2) as session:
            # Lane 0 runs east at y = -4.8 m. The last sample is one metre off center.
            after = self.release(session, -80, -3.8, bearing=86, z=0.2)
            offsets = []
            for _ in range(10):
                session.tick()
                current = self.front(session)
                self.assertGreater(current["x"], after["x"])
                offsets.append(current["y"] + 4.8)
            self.assertGreater(offsets[0], 0.5)
            self.assertLess(offsets[0], 1)
            self.assertTrue(all(-1e-5 <= b <= a + 1e-5 for a, b in zip(offsets, offsets[1:])), offsets)
            self.assertAlmostEqual(offsets[-1], 0, places=5)
            self.assertAlmostEqual(current["bearing"], 90, places=5)

    def test_carla_can_reclaim_a_car_waiting_at_the_lane_end_mid_merge(self):
        with self.launch("intersection", seed=2) as session:
            # W_in has a red light. Release 3 m before the stop line and 0.3 m off center.
            start = self.release(session, -13.4, -4.5)
            self.assertAlmostEqual(start["distanceToSegmentEnd"], 3, places=5)
            for _ in range(10):
                session.tick()
                waiting = self.front(session)
                if waiting["laneIndex"] == -1:
                    break
            self.assertEqual((waiting["segmentId"], waiting["laneIndex"], waiting["speed"]), ("W_in", -1, 0))
            self.assertGreater(waiting["y"] + 4.8, 0.05)
            result = session.set_cosim_road("W_in")
            self.assertEqual(result["data"][0]["status"], "ok", result)
            taken = self.front(session)
            self.assertEqual(taken["controlMode"], "cosim")
            for key in ("x", "y", "z", "bearing", "speed"):
                self.assertAlmostEqual(taken[key], waiting[key], places=5, msg=key)


@unittest.skipUnless(ADDRESS and importlib.util.find_spec("carla"), "METSR_CARLA does not name a CARLA server, or the carla package is missing")
class CarlaTest(LiveCase):
    def setUp(self):
        super().setUp()
        import carla
        self.host, port = ADDRESS.rsplit(":", 1)
        self.port, self.carla = int(port), carla
        self.server = carla.Client(self.host, self.port)
        self.server.set_timeout(30)

    def adapter(self, **options):
        return Carla(self.host, self.port, traffic_manager_port=int(os.environ.get("METSR_TRAFFIC_MANAGER", 8000)), **options)

    def left_behind(self):
        """Return the actors and settings that a run left in the world."""
        world = self.server.get_world()
        if not world.get_settings().synchronous_mode:
            world.wait_for_tick()
        actors = world.get_actors()
        return [actor.type_id for kind in ("vehicle.*", "sensor.*") for actor in actors.filter(kind)], world.get_settings().synchronous_mode

    def test_one_synchronized_run(self):
        video = bool(os.environ.get("METSR_FFMPEG"))
        carla = self.adapter(cameras=("front",), lidar=True, record=("front", "lidar") if video else ())
        with self.launch("town05", seed=3, cosimulator=carla, traffic=TRAFFIC, record=1) as session:
            smooth = session.query_capabilities().get("smoothCoSimHandoff") is True
            self.assertEqual(dict(carla.facts())["Smooth handoff to METS-R"], "Supported" if smooth else "Not advertised")
            self.assertEqual({item["name"]: item["ok"] for item in session.cosimulator.checks},
                             {"time step": True, "one clock": True, "map": True, "coordinates": True, "no leftover vehicles": True})
            world, moments, driven = carla._world, [], 0
            for _ in range(150):
                session.tick()
                moment = world.get_snapshot()
                moments.append((moment.frame - session.current_tick, moment.timestamp.elapsed_seconds - session.time))
                driven = max(driven, len(carla.actors()))
            frames, offsets = zip(*moments)
            self.assertEqual(len(set(frames)), 1, "one frame per tick")
            self.assertLess(max(offsets) - min(offsets), 1e-4, "each frame takes 0.1 s, as a 32-bit number in CARLA")
            self.assertGreaterEqual(driven, 4)
            # METS-R has each vehicle where CARLA has it, on the road that it drives in CARLA.
            actors = carla.actors()
            poses = session.query_vehicle([key[0] for key in actors], private_veh=[key[1] for key in actors], transform_coords=True)["data"]
            for (key, place), pose in zip(actors.items(), poses):
                self.assertLess(math.dist(place, (pose["x"], pose["y"])), 0.01, key)
                if pose["segmentType"] == "road" and key[0] not in carla._lost:  # Others have just taken another turn.
                    lanes = [row["centerline"] for lane in range(4) for row in session.query_centerline([pose["segmentId"]], lane_index=lane, transform_coords=True)["data"]
                             if row.get("centerline")]
                    self.assertLess(min(math.dist(point[:2], place) for line in lanes for point in _dense(line)), 2.5, f"{key} on {pose['segmentId']}")
            self.assertTrue(all(picture.version > 100 and picture.jpeg() for picture in carla.pictures))
        self.assertEqual(self.left_behind(), ([], False))
        manifest = self.manifest(session)
        found = manifest["cosimulation"]
        self.assertIs(found["smooth_cosim_handoff"], smooth)
        self.assertEqual((manifest["status"], found["steps"], found["town"], found["unmatched_vehicles"], found["failed_vehicles"]), ("completed", 150, "Town05", 0, 0))
        with open(session.run_dir / "cosimulation" / "ego.csv", newline="", encoding="utf-8") as stream:
            rows = [row for row in csv.DictReader(stream)]
        self.assertGreater(len(rows), 25)
        for before, after in zip(rows, rows[1:]):
            if before["vehicle"] == after["vehicle"]:
                moved = math.dist(*[(float(row["x_m"]), float(row["y_m"])) for row in (before, after)])
                speeds = [float(row["carla_speed_mps"]) for row in (before, after)]
                self.assertLess(moved, 0.5 * max(speeds) + 1.0, "the recorded speed explains the distance between two samples")
        if video:
            self.check_video(session, manifest, 150)

    def approach_signal(self, session, adapter, distance, speed):
        """Drive 30 cm off center toward Town05 signal 1722 on the -22 to -23 route."""
        a, b = session.query_centerline("-22", lane_index=0, transform_coords=True)["data"][0]["centerline"][-2:]
        length = math.dist(a[:2], b[:2])
        ux, uy = (b[0] - a[0]) / length, (b[1] - a[1]) / length
        added = session.initialize_cosim_vehicle(
            42, b[0] - distance * ux - 0.3 * uy, b[1] - distance * uy + 0.3 * ux, math.degrees(math.atan2(ux, uy)) % 360,
            speed=speed, segment_id="-22", destination_road_id="-24", transform_coords=True)
        self.assertEqual(added["data"][0]["status"], "ok", added)
        session.tick()
        actor = adapter.vehicles()[42, True]
        actor.set_autopilot(False, adapter.traffic_manager_port)
        actor.apply_control(self.carla.VehicleControl(throttle=0.27))
        return actor, b, ux, uy

    def test_moving_takeover_advances_on_the_first_frame_with_or_without_a_mirror(self):
        from metsr.utils.carla_util import carla_observation

        adapter = self.adapter(roads=["-22"], cameras=())
        with self.launch("town05", seed=3, cosimulator=adapter) as session:
            if not session.query_capabilities().get("smoothCoSimHandoff"):
                self.skipTest("This simulator predates smooth co-simulation handoffs")

            def front():
                return session.query_vehicle(42, private_veh=True, transform_coords=True)["data"][0]

            actor, *_ = self.approach_signal(session, adapter, distance=39, speed=6)
            session.tick(8)
            for native_ticks in (1, 2, 17):
                with self.subTest(native_ticks=native_ticks):
                    old_id = actor.id
                    self.assertEqual(session.release_cosim_road("-22")["data"][0]["status"], "ok")
                    session.tick(native_ticks)
                    start = front()
                    self.assertEqual(start["controlMode"], "native")
                    self.assertGreater(start["speed"], 1)
                    if native_ticks < 17:
                        mirror = carla_observation(actor)
                        self.assertLess(math.dist([start[k] for k in "xyz"], [mirror[k] for k in "xyz"]), 0.001)
                    self.assertEqual(session.set_cosim_road("-22")["data"][0]["status"], "ok")
                    frame = adapter._world.get_snapshot().frame
                    session.tick()
                    self.assertEqual(adapter._world.get_snapshot().frame, frame + 1)
                    actor = adapter.vehicles()[42, True]
                    self.assertEqual(actor.id == old_id, native_ticks < 17)
                    observed, end = carla_observation(actor), front()
                    self.assertEqual(end["controlMode"], "cosim")
                    self.assertLess(math.dist([end[k] for k in "xyz"], [observed[k] for k in "xyz"]), 0.001)
                    self.assertAlmostEqual(end["speed"], observed["speed"], places=3)
                    distance = math.hypot(end["x"] - start["x"], end["y"] - start["y"])
                    self.assertAlmostEqual(distance, (start["speed"] + end["speed"]) * session.step_size / 2, delta=0.06)
                    self.assertLess(abs(end["z"] - start["z"]), 0.05)
                    actor.set_autopilot(False, adapter.traffic_manager_port)
                    actor.apply_control(self.carla.VehicleControl(throttle=0.27))
                    session.tick(2)
                    self.assertLess(abs(front()["z"] - start["z"]), 0.05)
        self.assertEqual(self.left_behind(), ([], False))

    def test_reclaim_the_same_actor_at_a_town05_red_light(self):
        from metsr.utils.carla_util import carla_observation

        adapter = self.adapter(roads=["-22"], cameras=())
        with self.launch("town05", seed=3, cosimulator=adapter) as session:
            if not session.query_capabilities().get("smoothCoSimHandoff"):
                self.skipTest("This simulator predates smooth co-simulation handoffs")

            def front():
                return session.query_vehicle(42, private_veh=True, transform_coords=True)["data"][0]

            def same_pose(a, b):
                self.assertLess(math.dist([a[k] for k in "xyz"], [b[k] for k in "xyz"]), 0.001)
                self.assertAlmostEqual(math.remainder(a["bearing"] - b["bearing"], 360), 0, places=3)
                self.assertAlmostEqual(a["speed"], b["speed"], places=3)

            actor, b, ux, uy = self.approach_signal(session, adapter, distance=11, speed=7)
            for _ in range(35):
                session.tick()
                if front()["distanceToSegmentEnd"] < 3.35:
                    break
            sent = carla_observation(actor)
            self.assertGreater(sent["speed"], 0)
            self.assertEqual(session.release_cosim_road("-22")["data"][0]["status"], "ok")
            pose = front()
            self.assertEqual(pose["controlMode"], "native")
            same_pose(pose, sent)
            for _ in range(30):
                session.tick()
                self.assertNotIn((42, True), adapter.vehicles())
                pose = front()
                mirror = carla_observation(actor)
                self.assertLess(math.dist([pose[k] for k in "xyz"], [mirror[k] for k in "xyz"]), 0.001)
                if pose["laneIndex"] == -1:
                    break
            self.assertEqual((pose["segmentId"], pose["laneIndex"], pose["speed"]), ("-22", -1, 0))
            self.assertGreater((pose["y"] - b[1]) * ux - (pose["x"] - b[0]) * uy, 0.05)
            reply = session.set_cosim_road("-22")
            self.assertEqual(reply["data"][0]["status"], "ok", reply)
            same_pose(front(), pose)
            session.tick()
            self.assertEqual(adapter.vehicles()[42, True].id, actor.id)
            same_pose(carla_observation(actor), pose)
            same_pose(front(), pose)
            session.tick()
            resumed = front()
            self.assertEqual(resumed["controlMode"], "cosim")
            self.assertLess(math.dist([resumed[k] for k in "xyz"], [pose[k] for k in "xyz"]), 0.05)
            self.assertEqual(adapter.outcome()["returned_vehicles"], 1)
        self.assertEqual(self.left_behind(), ([], False))

    def check_video(self, session, manifest, ticks, names=("front.mp4", "lidar.mp4")):
        import subprocess
        self.assertEqual(sorted(manifest["clocks"]["videos"]), list(names))
        for name, start in manifest["clocks"]["videos"].items():
            with open(session.run_dir / "video" / name.replace(".mp4", ".csv"), newline="", encoding="utf-8") as stream:
                frames = list(csv.DictReader(stream))
            first = round(start["start_s"] * 10)
            self.assertEqual([int(row["tick"]) for row in frames], list(range(first, ticks + 1)), "one picture per tick, without a gap")
            self.assertEqual(len({int(row["source_frame"]) - int(row["tick"]) for row in frames}), 1, "each picture is from its own tick")
            report = subprocess.run([os.environ["METSR_FFMPEG"], "-i", str(session.run_dir / "video" / name), "-f", "null", "-"], capture_output=True, text=True).stderr
            self.assertRegex(report, rf"frame= *{len(frames)} ")

    def test_camera_and_radio_share_the_clock(self):
        """Vehicles talk from where CARLA has them. The replay has the picture, the messages and the traffic of each moment."""
        video = bool(os.environ.get("METSR_FFMPEG"))
        carla = self.adapter(cameras=("front",), record=("front",) if video else ())
        with self.launch("town05", seed=3, cosimulator=carla, v2x=metsr.V2X("builtin", seed=4, max_vehicles=20), traffic=TRAFFIC, record=1) as session:
            senders = 0
            for _ in range(200):
                session.tick()
                places = {f"{'private' if private else 'public'}:{identifier}": place for (identifier, private), place in carla.actors().items()}
                for sender in session.radio.snapshot()["vehicles"]:
                    if sender["address"] in places:  # The others have not entered CARLA yet.
                        senders += 1
                        self.assertLess(math.dist(places[sender["address"]], (sender["x"], sender["y"])), 0.01, sender)
            self.assertGreater(senders, 300)
            totals = session.radio.summary()
        run = metsr.load_run(session.run_dir)
        self.assertTrue(run.complete, run.problems())
        packets = metsr.v2x.read_trace(run.path / "radio" / "trace.jsonl")["packets"]
        self.assertEqual(sum(packet["status"] == "received" and packet["received_s"] <= 20 for packet in packets), totals["received"])
        self.assertGreater(totals["received"], 100)
        self.assertEqual((run.final["time_s"], run.manifest["cosimulation"]["steps"], run.manifest["radio"]["state"]), (20, 200, "stopped"))
        if video:
            self.check_video(session, run.manifest, 200, ["front.mp4"])
        with metsr.Dashboard(output_dir=self.folder) as dashboard:
            shown = dashboard.replay(run).detail()
        self.assertEqual({panel["name"] for panel in shown["panels"]} & {"recorded-radio", "recorded-cosimulation"}, {"recorded-radio", "recorded-cosimulation"})
        self.assertEqual([item["file"] for item in shown["video"]], ["video/front.mp4"] if video else [])
        # The run owned its simulator and only borrowed CARLA.
        self.assertEqual((simulators_in(self.folder), self.left_behind()), ([], ([], False)))

    def test_a_reset_starts_with_an_empty_world(self):
        with self.launch("town05", seed=3, cosimulator=self.adapter(cameras=()), traffic=TRAFFIC) as session:
            session.tick(60)
            self.assertTrue(session.cosimulator.adapter.actors())
            session.reset()
            self.assertEqual(session.cosimulator.adapter.actors(), {})
            session.tick(60)
            self.assertTrue(session.cosimulator.adapter.actors())
            self.assertEqual(session.cosimulator.summary()["unmatched_vehicles"], 0)
        self.assertEqual(self.left_behind(), ([], False))

    def test_what_does_not_fit_is_refused(self):
        world = self.server.get_world()
        if not world.get_map().name.endswith("Town05"):
            world = self.server.load_world("Town05")
        van = world.spawn_actor(world.get_blueprint_library().filter("vehicle.*")[0], world.get_map().get_spawn_points()[0])
        try:
            with self.assertRaisesRegex(CoSimulationError, "no leftover vehicles: 1 already in CARLA"):
                self.launch("town05", cosimulator=self.adapter())
        finally:
            van.destroy()
        with self.assertRaisesRegex(ConfigurationError, "at most 0.1 s"):
            self.launch("four-zone", cosimulator=self.adapter(town="Town05"))
        self.assertEqual(self.left_behind(), ([], False))
        with self.assertRaisesRegex(CoSimulationError, "map: Town05.xodr is not the map of Town03 in CARLA"):
            self.launch("town05", cosimulator=self.adapter(town="Town03"))
        self.assertEqual(self.left_behind(), ([], False))

    def test_a_program_with_another_time_step(self):
        """The program keeps both clocks, and METS-R notices that they differ."""
        with self.launch("town05", seed=3) as session:
            client, world = session.client, self.server.get_world()
            if not world.get_map().name.endswith("Town05"):
                world = self.server.load_world("Town05")
            before = world.get_settings()
            settings = world.get_settings()
            settings.synchronous_mode, settings.fixed_delta_seconds = True, 0.05
            world.apply_settings(settings)
            try:
                with self.assertRaisesRegex(CoSimulationError, "(?s)time step: METS-R takes 0.1 s per tick and CARLA 0.05 s per step"):
                    follow(client, "Loop", config="town05", adapter=CarlaWorld(world, dict))
                settings.fixed_delta_seconds = 0.1
                world.apply_settings(settings)
                with follow(client, "Loop", config="town05", output_dir=self.folder, record=1, adapter=CarlaWorld(world, dict)) as looped:
                    for _ in range(20):
                        world.tick()
                        client.tick()
                self.assertEqual((looped.current_tick, self.manifest(looped)["cosimulation"]["steps"]), (20, 20))
                self.assertTrue(world.get_settings().synchronous_mode, "the settings belong to the program")
            finally:
                world.apply_settings(before)

    def test_no_server(self):
        with self.assertRaisesRegex(CoSimulationError, "No CARLA server answered at localhost:9"):
            self.launch("town05", cosimulator=Carla("localhost", 9, timeout_s=1))


def _dense(line, gap=0.5):
    """Return points on a polyline that are at most ``gap`` meters apart."""
    for a, b in zip(line, line[1:]):
        count = max(1, math.ceil(math.dist(a[:2], b[:2]) / gap))
        for step in range(count + 1):
            yield tuple(a[axis] + (b[axis] - a[axis]) * step / count for axis in range(2))


if __name__ == "__main__":
    unittest.main()
