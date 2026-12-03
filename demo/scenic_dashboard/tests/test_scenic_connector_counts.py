"""Connector segment counters must not interrupt native ownership updates."""
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from demo.scenic_dashboard.support.experiment_runner import _install_native_hooks


class ConnectorCounterTests(unittest.TestCase):
    def test_segment_counts_reset_each_step_and_hook_restores(self):
        class Simulation:
            def step(self):
                self.road_pop_density = {"660": 0, "737": 0}
                self.update_bubble_objects(vehicle_data=["660", "cont/660/737", "cont/660/737"])

            def update_bubble_objects(self, *, vehicle_data):
                for segment in vehicle_data:
                    self.road_pop_density[segment] += 1

        original = Simulation.update_bubble_objects
        restore = _install_native_hooks(Simulation, SimpleNamespace(create_scenic_pcla=Mock()),
                                        SimpleNamespace(current=None), SimpleNamespace(), SimpleNamespace())
        try:
            simulation = Simulation()
            for _ in range(2):
                simulation.step()
                self.assertEqual(simulation.road_pop_density, {"660": 1, "737": 0, "cont/660/737": 2})
        finally:
            restore()
        self.assertIs(Simulation.update_bubble_objects, original)

    def test_installed_scenic_promotes_connector_vehicle_after_counting(self):
        try:
            from scenic.simulators.cosim.simulator import CosimSimulation
        except ModuleNotFoundError as error:
            self.skipTest(f"Native Scenic/CARLA environment unavailable: {error}")

        class Actor:
            carla_actor_flag = False

        actor = Actor()
        record = dict(segmentId="cont/660/737", segmentType="connector", vehicleId=7)
        simulation = object.__new__(CosimSimulation)
        simulation.ego = Actor()
        simulation.completed_route = {}
        simulation.road_pop_density = {"660": 0, "737": 0}
        simulation.metsr_state = SimpleNamespace(valid_roads=["660", "737"],
                                                connector_records={"cont/660/737": {}})
        simulation.createObjectInCarla = Mock(return_value=True)
        simulation._initialize_promoted_carla_autopilot = Mock()
        simulation._commit_promotion = Mock()
        restore = _install_native_hooks(CosimSimulation, SimpleNamespace(create_scenic_pcla=Mock()),
                                        SimpleNamespace(current=None), SimpleNamespace(), SimpleNamespace())
        try:
            simulation.update_bubble_objects(vehicle_data={actor: record})
            self.assertEqual(simulation.road_pop_density["cont/660/737"], 1)
            self.assertEqual(simulation.metsr_state.valid_roads, ["660", "737"])
            simulation.createObjectInCarla.assert_called_once_with(actor, update_velocity=True, native_state=record)
            simulation._initialize_promoted_carla_autopilot.assert_called_once_with(actor, record)
            simulation._commit_promotion.assert_called_once_with(actor, record)
        finally:
            restore()


if __name__ == "__main__":
    unittest.main()
