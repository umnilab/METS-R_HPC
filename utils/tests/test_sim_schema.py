"""Behavior affected by the current simulator's canonical response schema."""
import importlib
from pathlib import Path
import sys
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from utils.simulation_setup import modify_property_file
from utils.visualization.trajectories import _trajectory_manifest_summary


class SimulatorSchemaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # These contracts do not start CARLA or require its optional Python wheel.
        with patch.dict(sys.modules, {"carla": ModuleType("carla")}):
            cls.cosim = importlib.import_module("utils.carla_util")

    def test_queue_release_uses_effective_departure_tick(self):
        client = Mock()
        client.query_cosim_entering_vehicle_queue.return_value = {
            "tick": 20, "data": [{"segmentId": "a", "queue": [
                {"vehicleId": 1, "isPrivate": True, "departureTick": 20},
                {"vehicleId": 2, "isPrivate": True, "departureTick": 21},
                {"vehicleId": 3, "isPrivate": True, "departureTick": None},
            ]}],
        }
        client.enter_road_from_queue.return_value = {"data": []}
        self.cosim.release_ready_cosim_vehicles_from_queue(client)
        self.assertEqual(client.enter_road_from_queue.call_args.kwargs["requests"],
                         [{"vehicleId": 1, "isPrivate": True, "roadId": "a"}])

    def test_cosim_reads_routes_separately_and_matches_response_identities(self):
        client, world = Mock(), Mock()
        client.query_cosim_vehicle.return_value = {"data": [
            {"vehicleId": 1, "isPrivate": True}, {"vehicleId": 2, "isPrivate": False},
        ]}
        client.query_vehicle.return_value = {"data": [{"state": 1}, {"state": 1}]}
        client.query_vehicle_route.return_value = {"data": [
            {"vehicleId": 2, "isPrivate": False, "segmentIds": ["b", "b_c", "c"]},
            {"vehicleId": 1, "isPrivate": True, "segmentIds": ["a", "a_b", "b"]},
        ]}
        state = self.cosim.CarlaCosimState(active_vehicles={1: object(), 2: object()})
        with patch.object(self.cosim, "sync_carla_boundary_vehicles", return_value={}), \
                patch.object(self.cosim, "_sync_active_carla_vehicle", return_value={}):
            result = self.cosim.step_carla_metsr_cosim(
                client, world, Mock(), state, display_all=False, release_ready_queue=False)
        client.query_vehicle_route.assert_called_once_with(id=[1, 2], private_veh=[True, False])
        self.assertEqual(state.routes[1], ["a", "a_b", "b"])
        self.assertEqual(state.routes[2], ["b", "b_c", "c"])
        self.assertEqual(result["cosim_vehicles"][0]["segmentIds"], state.routes[1])

    def test_new_properties_work_with_older_templates_and_readonly_input_mount(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target = root / "inputs", root / "run"
            source.mkdir()
            target.mkdir()
            (source / "Data.properties.Template").write_text("SIMULATION_STEP_SIZE = 0.1\n")
            options = SimpleNamespace(lane_access_file="data/lanes.json", roundabout_lateral_acceleration=3)
            modify_property_file(options, str(source), str(target), 4000, 0, "Template",
                                 data_path_prefix="/opt/metsr-inputs")
            output = (target / "Data.properties").read_text()
        self.assertIn("LANE_ACCESS_FILE = /opt/metsr-inputs/lanes.json", output)
        self.assertIn("ROUNDABOUT_LATERAL_ACCELERATION = 3", output)

    def test_v9_trajectory_summary_preserves_road_id_meaning(self):
        summary = _trajectory_manifest_summary("run", {
            "version": 9, "vehicleRoadIdEncoding": "simulationSegmentId",
        })
        self.assertEqual(summary["vehicle_road_id_encoding"], "simulationSegmentId")
        self.assertEqual(summary["version"], 9)


if __name__ == "__main__":
    unittest.main()
