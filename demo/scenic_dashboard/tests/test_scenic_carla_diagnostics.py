"""CARLA rendering diagnostics without a server or CARLA Python dependency."""
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from utils.dashboard.carla_diagnostics import carla_runtime_snapshot


class CarlaDiagnosticsTests(unittest.TestCase):
    def test_inventory_distinguishes_panel_and_other_sensors_without_mutation(self):
        hero = SimpleNamespace(id=1, type_id="vehicle.test")
        overhead = SimpleNamespace(
            id=2, type_id="sensor.camera.rgb", parent=None, is_listening=True,
            attributes={"sensor_tick": "0.5", "image_size_x": "960", "image_size_y": "540"})
        agent = SimpleNamespace(
            id=3, type_id="sensor.camera.rgb", parent=hero, is_listening=True,
            attributes={"sensor_tick": "0.0", "role_name": "front"})
        settings = SimpleNamespace(synchronous_mode=True, fixed_delta_seconds=.05,
                                   no_rendering_mode=False, tile_stream_distance=3000.,
                                   actor_active_distance=2000., max_substeps=10)
        world = SimpleNamespace(get_actors=Mock(return_value=[hero, overhead, agent]),
                                get_settings=Mock(return_value=settings),
                                tick=Mock(), apply_settings=Mock())
        client = SimpleNamespace(get_client_version=Mock(return_value="0.9.15"),
                                 get_server_version=Mock(return_value="0.9.15"))
        result = carla_runtime_snapshot(
            SimpleNamespace(carla_world=world, carla_client=client, render=False),
            SimpleNamespace(camera_actor=overhead))
        self.assertFalse(result["native_render_enabled"])
        self.assertFalse(result["world_settings"]["no_rendering_mode"])
        self.assertEqual(result["actor_counts"]["vehicles"], 1)
        self.assertEqual(result["actor_counts"]["sensors"], 2)
        self.assertEqual(result["actor_counts"]["observer_sensors"], 1)
        self.assertEqual(result["sensors"][0]["ownership"], "observer_panel")
        self.assertEqual(result["sensors"][0]["attributes"]["sensor_tick"], "0.5")
        self.assertEqual(result["sensors"][1]["ownership"], "other_or_unclassified")
        self.assertEqual(result["sensors"][1]["parent_id"], 1)
        self.assertIsNone(result["world_settings"]["spectator_as_ego"])
        self.assertEqual(result["errors"], [])
        json.dumps(result, allow_nan=False)
        world.get_actors.assert_called_once_with()
        world.get_settings.assert_called_once_with()
        world.tick.assert_not_called()
        world.apply_settings.assert_not_called()

    def test_failed_reads_are_null_and_reported_without_failing_the_trial(self):
        world = SimpleNamespace(get_actors=Mock(side_effect=RuntimeError("disconnected")),
                                get_settings=Mock(side_effect=RuntimeError("no episode")))
        result = carla_runtime_snapshot(SimpleNamespace(carla_world=world))
        self.assertIsNone(result["actor_counts"])
        self.assertIsNone(result["sensors"])
        self.assertIsNone(result["world_settings"]["no_rendering_mode"])
        self.assertEqual({row["field"] for row in result["errors"]}, {"actors", "world_settings"})
        json.dumps(result, allow_nan=False)

    def test_partial_actor_read_does_not_claim_zero_vehicles_or_sensors(self):
        class ExpiredActor:
            id = 1

            @property
            def type_id(self):
                raise RuntimeError("expired")

        world = SimpleNamespace(get_actors=lambda: [ExpiredActor()],
                                get_settings=lambda: SimpleNamespace(fixed_delta_seconds=float("nan")))
        result = carla_runtime_snapshot(SimpleNamespace(carla_world=world))
        self.assertEqual(result["actor_counts"]["total"], 1)
        self.assertEqual(result["actor_counts"]["unknown_type"], 1)
        self.assertIsNone(result["actor_counts"]["vehicles"])
        self.assertIsNone(result["actor_counts"]["sensors"])
        self.assertIsNone(result["world_settings"]["fixed_delta_seconds"])
        self.assertEqual(result["errors"][0]["field"], "actors[1].type_id")
        json.dumps(result, allow_nan=False)


if __name__ == "__main__":
    unittest.main()
