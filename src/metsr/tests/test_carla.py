"""The CARLA adapters without CARLA. :mod:`metsr.tests.test_live_carla` uses a real server."""

import csv
import json
from pathlib import Path
import types
import unittest
from unittest import mock

import numpy as np

import metsr
from metsr.carla import Carla, CarlaWorld, _camera_pixels, _lidar_pixels
from metsr.clients.METSRClient import METSRClient
from metsr.cosim import follow
from metsr.errors import ConfigurationError, CoSimulationError, MissingDependencyError, SimulationError
from metsr.tests.fake_carla import Car, World, fake_carla
from metsr.tests.fake_modules import fake_modules
from metsr.tests.fake_server import METERS_PER_TICK, FakeSimulator
from metsr.tests.recorded import needs_repository_maps
from metsr.tests.test_simulation import FakeCase

ROADS = '<OpenDRIVE><header date="{}"/><road name="a" length="{}" id="1"/><road length="50.5" id="2" name=""/></OpenDRIVE>'


class MapComparisonTest(FakeCase):
    def compare(self, theirs, ours=ROADS.format("2020", 100)):
        (self.folder / "Town05.xodr").write_text(ours, encoding="utf-8")
        with fake_carla(World(opendrive=theirs)) as carla:
            world = CarlaWorld(carla.world, dict)
            world.start(types.SimpleNamespace(session=None))
            return world.compare_map(self.folder / "Town05.net.xml")

    def test_equal_roads_are_the_same_map(self):
        self.assertRegex(str(self.compare(ROADS.format("2020", 100))), r"True, 'Town05.xodr is the map of Town05 in CARLA \(\w{12}\)'")
        self.assertRegex(str(self.compare(ROADS.format("2020", 100).replace("><", ">\r\n  <"))), "True, 'Town05.xodr is the map")
        self.assertRegex(str(self.compare(ROADS.format("2024", 100.004))), "True, .*the same 2 roads. Other parts")

    def test_other_roads_are_another_map(self):
        self.assertRegex(str(self.compare(ROADS.format("2020", 101))), "False, .*0 roads exist in only one of them, and 1 have another length")
        self.assertRegex(str(self.compare(ROADS.format("2020", 100).replace('id="2"', 'id="3"'))), "False, .*2 roads exist in only one")

    def test_a_network_without_its_source_cannot_be_compared(self):
        with fake_carla(World("Town99")) as carla:
            world = CarlaWorld(carla.world, dict)
            world.start(types.SimpleNamespace(session=None))
            self.assertEqual(world.compare_map(self.folder / "our_town.net.xml"), (None, "our_town.net.xml has no OpenDRIVE file beside it"))


class ConnectionTest(FakeCase):
    """Every failed start leaves both simulators as they were."""

    def launch_with(self, *, world=None, adapter=None, scenario="town05", **versions):
        with fake_carla(world, **versions) as carla:
            self.simulators()
            with self.launch(scenario, cosimulator=adapter or Carla(cameras=())) as session:
                return session, carla

    def test_the_package_is_optional(self):
        self.simulators()
        with fake_modules(carla=None), self.assertRaisesRegex(MissingDependencyError, "pip install carla=="):
            self.launch("town05", cosimulator=Carla())

    def test_a_server_that_does_not_answer_or_is_another_version(self):
        with self.assertRaisesRegex(CoSimulationError, "No CARLA server answered at localhost:2000. Start CARLA first"):
            self.launch_with(server=None)
        with self.assertRaisesRegex(CoSimulationError, r"package is version 0.9.15 and the server 0.9.16. Install carla==0.9.16"):
            self.launch_with(server="0.9.16")

    def test_the_settings_of_the_world_come_back(self):
        world = World(shift=50.0)
        with fake_carla(world):
            from metsr.utils import carla_util
            self.simulators()
            with mock.patch.object(carla_util, "configure_metsr_cosim_roads", return_value=[]), self.assertRaisesRegex(CoSimulationError, "coordinates: .* 50.00 m apart"):
                self.launch("town05", cosimulator=Carla(cameras=(), roads=["E00_01"]))
        self.assertEqual((world.settings.synchronous_mode, world.settings.fixed_delta_seconds), (False, None))

    def test_smooth_handoff_support_is_reported_for_the_connected_simulator(self):
        with fake_carla():
            from metsr.utils import carla_util
            self.simulators()
            for capabilities, expected in (({"smoothCoSimHandoff": True}, True), ({"smoothCoSimHandoff": False}, False), ({}, False)):
                adapter = Carla(cameras=(), roads=["E00_01"])
                with (
                    self.subTest(capabilities=capabilities),
                    mock.patch.object(METSRClient, "query_capabilities", return_value=capabilities),
                    mock.patch.object(carla_util, "configure_metsr_cosim_roads", return_value=[]),
                    mock.patch.object(adapter, "compare_map", return_value=(None, "")),
                ):
                    with self.launch("town05", cosimulator=adapter, record=1) as session:
                        self.assertEqual(dict(adapter.facts())["Smooth handoff to METS-R"], "Supported" if expected else "Not advertised")
                    self.assertIs(self.manifest(session)["cosimulation"]["smooth_cosim_handoff"], expected)

    def test_one_traffic_manager_drives_every_vehicle(self):
        """A call without a port would start a second one on port 8000."""
        for port, extra in ((8100, (8100,)), (8000, ())):
            with self.subTest(port), fake_carla() as carla:
                from metsr.utils import carla_util
                calls, car = [], Car(lambda: (0, 0))
                car.id, car.set_autopilot = 7, lambda *values: calls.append(values)
                for name in ("set_transform", "set_target_velocity", "apply_control", "enable_constant_velocity", "disable_constant_velocity"):
                    setattr(car, name, lambda *values: None)
                carla.VehicleControl = types.SimpleNamespace
                world = types.SimpleNamespace(get_blueprint_library=lambda: types.SimpleNamespace(find=str), try_spawn_actor=lambda *place: car)
                manager = types.SimpleNamespace(get_port=lambda: port, ignore_lights_percentage=lambda *values: None)
                with mock.patch.object(carla_util, "metsr_to_carla_location", lambda world, x, y, z=0.0: carla.Location(x, -y, z)):
                    carla_util.spawn_carla_vehicle(world, manager, 7, True, {"x": 0, "y": 0, "bearing": 90, "speed": 5})
                carla_util.stop_carla_vehicle(car)
                carla_util.resume_carla_vehicle(car)
                carla_util.destroy_carla_actor(car)
                self.assertEqual(calls, [(True, *extra), (False, *extra), (True, *extra), (False, *extra)])
                self.assertEqual((car.is_alive, carla_util._AUTOPILOT_PORTS), (False, {}))

    def test_a_server_that_is_gone_is_asked_once(self):
        """Its vehicles went with it. Waiting for an answer about each of them could take hours."""
        gone = RuntimeError("time-out of 5000ms while waiting for the simulator")
        with fake_carla():
            from metsr.utils import carla_util
            self.simulators()
            adapter = Carla(cameras=(), roads=["E00_01"])
            with mock.patch.object(carla_util, "configure_metsr_cosim_roads", return_value=[]), mock.patch.object(adapter, "compare_map", return_value=(None, "")):
                session = self.launch("town05", cosimulator=adapter)
            cars, sensors = [Car(lambda: (0, 0)) for _ in range(50)], [mock.Mock(is_alive=True) for _ in range(3)]
            for thing in cars + sensors:
                thing.destroy = mock.Mock(side_effect=gone)
            adapter._state.active_vehicles.update({(number, True): car for number, car in enumerate(cars)})
            adapter._sensors = {str(number): (sensor, None) for number, sensor in enumerate(sensors)}
            traffic = adapter._traffic
            with mock.patch.object(adapter._client, "get_server_version", side_effect=gone) as question:
                with self.assertRaisesRegex(CoSimulationError, "CARLA failed during the reset: time-out"):
                    session.reset()
                with self.assertRaisesRegex(SimulationError, "CARLA was not cleaned up completely: time-out"):
                    session.close()
        self.assertEqual(question.call_count, 2)
        self.assertEqual([thing.destroy.call_count for thing in cars + sensors], [0] * 53)
        self.assertEqual([sensor.stop.call_count for sensor in sensors], [1] * 3, "their streams would try to connect again and again")
        traffic.shut_down.assert_not_called()  # It ends the process when the server is gone.

    def test_wrong_options_are_named(self):
        with self.assertRaisesRegex(ConfigurationError, "Unknown cameras: rear. Use front, chase, overhead"):
            Carla(cameras=["rear"])
        with self.assertRaisesRegex(ConfigurationError, "switched off: lidar"):
            Carla(record=["front", "lidar"])
        with mock.patch("metsr.carla.find_ffmpeg", side_effect=MissingDependencyError("no ffmpeg")), self.assertRaisesRegex(MissingDependencyError, "no ffmpeg"):
            Carla(record=["front"])
        with self.assertRaisesRegex(ConfigurationError, "steps of at most 0.1 s"):
            self.launch_with(scenario="four-zone")
        with self.assertRaisesRegex(ConfigurationError, "no road nowhere"):
            self.launch_with(adapter=Carla(cameras=(), roads=["nowhere"]))
        with self.assertRaisesRegex(ConfigurationError, "Town12 is one of CARLA's large maps"):
            self.launch_with(adapter=Carla(cameras=(), town="Town12"))


@needs_repository_maps
class OutcomeTest(FakeCase):
    def test_trips_problems_and_collisions_are_counted_once(self):
        results = [[{"vehID": 1, "STATUS": "UNMATCHED"}], [{"vehID": 1, "STATUS": "ACTIVE"}, {"vehID": 2, "STATUS": "FAILED_TO_ENTER", "message": "no space"}],
                   [{"vehID": 1, "STATUS": "REACHED_DEST"}, {"vehID": 2, "STATUS": "FAILED_TO_ENTER", "message": "no space"}], [{"vehID": 3, "STATUS": "RELEASED_TO_METS_R"}]]

        def step(client, world, traffic, **options):
            client.tick()
            world.tick()
            return {"vehicles": results[world.frame - 501]}
        source = Path(metsr.maps.get_map("Town05").network).with_name("Town05.xodr")
        with fake_carla(World(opendrive=source.read_text(encoding="utf-8"))) as carla:
            from metsr.utils import carla_util
            self.simulators()
            with mock.patch.multiple(carla_util, configure_metsr_cosim_roads=mock.Mock(return_value=[]), step_carla_metsr_cosim=step, guide_carla_autopilot=mock.Mock()):
                adapter = Carla(cameras=(), roads=["E00_01"])
                session = self.launch("town05", cosimulator=adapter, record=1)
                for frame in (501, 502, 503, 503):
                    adapter._collisions.put((frame, "static.pole"))  # One contact that lasts.
                adapter._collisions.put((503, "vehicle.audi.tt"))
                session.tick()
                self.assertEqual(adapter._lost, {1: None}, "it has left its METS-R route")
                session.tick(3)
                self.assertEqual(adapter._lost, {})
                traffic = adapter._traffic
                traffic.shut_down.assert_not_called()
                session.close()
                traffic.shut_down.assert_called_once_with()  # One that runs on ends the process at the next map change.
        found = self.manifest(session)["cosimulation"]
        self.assertEqual([found[name] for name in ("steps", "arrived_vehicles", "returned_vehicles", "failed_vehicles", "ego_collisions")], [4, 1, 1, 1, 2])
        events = [json.loads(line) for line in (session.run_dir / "events.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual([(event["kind"], event.get("reason"), event.get("other")) for event in events],
                         [("collision", None, "static.pole"), ("collision", None, "vehicle.audi.tt"), ("vehicle problem", "no space", None)])
        self.assertEqual(carla.world.settings.synchronous_mode, False)


class TurnTest(unittest.TestCase):
    """CARLA's traffic manager keeps to its lane, also where the METS-R route goes elsewhere."""

    ROUTES = {("-12", "-20"): ["-12", "cont/-12/30", "30", "-20"], ("40#1", "-20"): ["40#1", "-20"], ("5", "-20"): []}

    def setUp(self):
        fake = fake_carla()
        fake.__enter__()
        self.addCleanup(fake.__exit__, None, None, None)
        from metsr.utils import carla_util
        self.client, self.events = mock.Mock(), []
        self.client.query_road.return_value = {"roadIds": ["7", "8", "-12", "30", "-20", "5", "40#0", "40#1"]}
        self.client.query_route_between_roads.side_effect = lambda start, end: {"data": [{"segmentIds": self.ROUTES[start, end]}]}
        self.client.query_centerline.return_value = {"data": [{"segmentId": "40#0", "centerline": [[0, 0, 0], [50, 0, 0]]}, {"segmentId": "40#1", "centerline": [[50, 0, 0], [99, 0, 0]]}]}
        self.client.update_vehicle_route.return_value = {"data": [{"vehicleId": 3, "status": "ok"}]}
        self.adapter = Carla(cameras=())
        self.adapter._tools, self.adapter._session = carla_util, types.SimpleNamespace(client=self.client, log=lambda kind, **facts: self.events.append((kind, facts)))
        with mock.patch.object(carla_util, "configure_metsr_cosim_roads", return_value=[]):
            self.adapter._claim_roads()
        self.adapter._state.active_vehicles[3], self.adapter._state.dest_roads[3] = Car(lambda: (90, 0)), "-20"

    def drive(self, road_id, lane_id, *, metsr="7", junction=False, ticks=1):
        """Let METS-R report the vehicle on one road for some ticks while CARLA has it on another."""
        self.adapter._map = types.SimpleNamespace(get_waypoint=lambda place: types.SimpleNamespace(is_junction=junction, road_id=road_id, lane_id=lane_id))
        tried = None
        for _ in range(ticks):
            tried = self.adapter._replan(self.client, {"vehID": 3, "STATUS": "UNMATCHED", "segmentId": metsr}, tried)
        calls = [call.args for call in self.client.update_vehicle_route.call_args_list]
        self.client.update_vehicle_route.reset_mock()
        return calls

    def test_the_trip_goes_on_from_the_road_that_carla_took(self):
        self.assertEqual(self.drive(12, -1, junction=True), [], "the next road is not known inside a junction")
        self.assertEqual(self.drive(12, -1, ticks=3), [(3, ["7", "-12", "30", "-20"], True)], "once, although the answer takes a tick")
        self.assertEqual(self.drive(7, 2), [], "METS-R has it on the same road")
        self.assertEqual(self.drive(20, -1), [(3, ["7", "-20"], True)], "it is on its last road")
        self.assertEqual((self.adapter._counts["replanned"], self.adapter._counts["failed"], self.events), (2, 0, []))

    def test_long_roads_that_metsr_has_in_parts(self):
        self.assertEqual(self.drive(40, 1), [(3, ["7", "40#1", "-20"], True)])

    def test_a_vehicle_on_a_connector_is_placed_first(self):
        """METS-R accepts no other route for a vehicle that has already left its road."""
        with mock.patch.object(self.adapter._tools, "teleport_metsr_vehicle_from_carla") as place:
            self.assertEqual(self.drive(12, -1, metsr="cont/7/8"), [(3, ["-12", "30", "-20"], True)])
        self.assertEqual((place.call_args.args[1:3], place.call_args.kwargs), ((3, True), {"segment_id": "-12"}))

    def test_a_vehicle_that_cannot_reach_its_destination_is_reported_once(self):
        self.assertEqual(self.drive(5, 1, ticks=3), [])
        self.assertEqual(self.drive(12, 1), [], "the map has no road 12 in this direction")
        self.assertEqual(self.events, [("vehicle problem", {"vehicle": 3, "status": "UNMATCHED", "reason": "CARLA drove to road 5, and METS-R has no route from there to -20"})])
        self.assertEqual((self.adapter._counts["replanned"], self.adapter._counts["failed"]), (0, 1))


class PictureTest(FakeCase):
    def test_camera_pictures_are_red_green_blue(self):
        raw = np.zeros((2, 3, 4), np.uint8)
        raw[0, 0] = (10, 20, 30, 255)  # CARLA sends blue first.
        pixels = _camera_pixels(types.SimpleNamespace(raw_data=raw.tobytes(), width=3, height=2))
        self.assertEqual((pixels.shape, tuple(pixels[0, 0])), ((2, 3, 3), (30, 20, 10)))

    def test_the_laser_scanner_seen_from_above(self):
        points = np.array([[25, 0, -1, 1], [0, 25, 2, 1], [80, 0, 0, 1]], np.float32)  # Ahead, to the right and too far away.
        pixels = _lidar_pixels(types.SimpleNamespace(raw_data=points.tobytes()))
        middle, quarter = 240, 120
        self.assertGreater(int(pixels[middle - quarter, middle].sum()), 200, "ahead is up")
        self.assertGreater(int(pixels[middle, middle + quarter].sum()), int(pixels[middle - quarter, middle].sum()), "higher points are brighter")
        self.assertEqual(int((pixels.sum(axis=2) > 60).sum()), 2 + 9 * 5)


class ReadingTest(FakeCase):
    """Scenic steps CARLA, and METS-R only looks."""

    def test_a_program_with_its_own_carla_world(self):
        server = FakeSimulator()
        self.addCleanup(server.close)
        client = METSRClient("127.0.0.1", server.port, max_connection_wait=10)
        self.addCleanup(client.close)
        server.place(100, 7)
        server.shared.add((7, True))
        world = World("Grid4x4", opendrive=ROADS)
        world.settings = types.SimpleNamespace(synchronous_mode=True, fixed_delta_seconds=0.2)
        source = self.folder / "Grid4x4.xodr"
        source.write_text(ROADS, encoding="utf-8")
        car = Car(lambda: (100 + METERS_PER_TICK * server.tick, 0.0))
        with fake_carla(world):
            session = follow(client, "Scenic", config="four-zone", output_dir=self.folder, record=1, ego=7, adapter=CarlaWorld(world, lambda: {(7, True): car}, opendrive=source))
            self.assertEqual({item["name"]: item["ok"] for item in session.cosimulator.checks},
                             {"time step": True, "one clock": True, "map": True, "coordinates": True, "no leftover vehicles": True, "ego vehicle": True})
            for _ in range(10):
                world.tick()
                client.tick()
            session.close()
        self.assertEqual((world.settings.synchronous_mode, car.is_alive), (True, True), "the other program's world stays as it is")
        with open(session.run_dir / "cosimulation" / "ego.csv", newline="", encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual([(row["tick"], row["x_m"], row["gap_m"], row["carla_speed_mps"], row["steer"]) for row in rows],
                         [(str(tick), str(100.0 + 2 * tick), "0.0", "10.0", "-0.1") for tick in (2, 4, 6, 8, 10)])
        found = self.manifest(session)["cosimulation"]
        self.assertEqual((found["name"], found["clock_owner"], found["largest_distance_m"], found["town"]), ("CARLA", "Scenic", 0.0, "Grid4x4"))
        with self.assertRaisesRegex(CoSimulationError, "only reads CARLA"):
            CarlaWorld(world, dict).step(None)
