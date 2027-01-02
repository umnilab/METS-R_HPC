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
