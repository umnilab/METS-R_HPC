"""No-server checks for safe CARLA connection and clean-world reuse."""
from __future__ import annotations

import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from scenic_integration.carla_connection import reuse_carla_connection, unwrap_carla_client


TOWN = "/Game/Carla/Maps/Town12/Town12"


class CarlaConnectionTests(unittest.TestCase):
    def setUp(self):
        self.settings = SimpleNamespace(synchronous_mode=False,
                                        no_rendering_mode=False,
                                        fixed_delta_seconds=0.0)
        self.world = SimpleNamespace(
            id=17,
            get_actors=Mock(return_value=[SimpleNamespace(type_id=kind) for kind in (
                "spectator", "traffic.traffic_light", "traffic.stop", "traffic.yield",
                "traffic.speed_limit.30",
            )]),
            apply_settings=Mock(), reset_all_traffic_lights=Mock(),
            freeze_all_traffic_lights=Mock(),
        )
        self.loaded_world = object()
        self.native = SimpleNamespace(
            get_world=Mock(return_value=self.world),
            load_world=Mock(return_value=self.loaded_world),
            set_timeout=Mock(), get_trafficmanager=Mock(return_value="TM"),
        )
        self.carla = SimpleNamespace(
            Client=Mock(return_value="other-client"),
            WorldSettings=Mock(return_value=self.settings), Vehicle=object(),
        )
        self.metsr = Mock(return_value="metsr-client")
        self.module = SimpleNamespace(carla=self.carla, METSRClient=self.metsr)
        self.connection = dict(client=self.native, world=self.world,
                               world_map=SimpleNamespace(name=TOWN),
                               host="127.0.0.1", port=2000)
        self.log = Mock()
        self.stage = Mock()

    def context(self):
        return reuse_carla_connection(self.module, self.connection,
                                     log=self.log, stage=self.stage)

    def load(self, name=TOWN, *args, **kwargs):
        with self.context():
            proxy = self.module.carla.Client("127.0.0.1", 2000)
            result = proxy.load_world(name, *args, **kwargs)
        return result

    def test_same_clean_episode_reuses_native_world_and_client(self):
        result = self.load()
        self.assertIs(result, self.world)
        self.native.load_world.assert_not_called()
        self.carla.Client.assert_not_called()
        self.native.get_world.assert_called_once_with()
        self.world.apply_settings.assert_called_once_with(self.settings)
        self.world.reset_all_traffic_lights.assert_called_once_with()
        self.world.freeze_all_traffic_lights.assert_called_once_with(False)
        startup = self.connection["startup"]
        self.assertTrue(startup["carla_client_reused"])
        self.assertTrue(startup["carla_world_reused"])
        self.assertEqual(startup["carla_world_action"], "reused")
        self.assertGreaterEqual(startup["carla_world_s"], startup["carla_reset_s"])
        json.dumps(startup, allow_nan=False)

    def test_different_full_asset_path_reloads_even_with_same_town_basename(self):
        self.assertIs(self.load("/Game/AnotherPackage/Town12"), self.loaded_world)
        self.world.get_actors.assert_not_called()
        self.world.apply_settings.assert_not_called()
        self.assertEqual(self.connection["startup"]["carla_world_action"], "loaded")

    def test_native_map_name_without_game_prefix_matches_installed_map_path(self):
        self.connection["world_map"].name = "Carla/Maps/Town12/Town12"
        self.assertIs(self.load(), self.world)
        self.native.load_world.assert_not_called()

    def test_unverified_short_map_name_cannot_reuse_full_asset_path(self):
        self.assertIs(self.load("Town12"), self.loaded_world)

    def test_unique_installed_alias_reuses_clean_world(self):
        self.connection["world_map"].name = "Carla/Maps/Town12/Town12"
        for installed in (["Town01", "Town12"], [TOWN]):
            with self.subTest(installed=installed):
                self.connection["available_maps"] = installed
                self.assertIs(self.load("Town12"), self.world)
                self.native.load_world.assert_not_called()
                self.assertTrue(self.connection["startup"]["carla_world_reused"])

    def test_short_alias_does_not_match_other_towns_or_variants(self):
        self.connection["available_maps"] = ["Town12"]
        for name in ("Carla/Maps/Town10HD_Opt", "Carla/Maps/Town120/Town120",
                     "Carla/Maps/Town12/Town12_Opt"):
            with self.subTest(current_map=name):
                self.connection["world_map"].name = name
                self.assertIs(self.load("Town12"), self.loaded_world)
                self.world.get_actors.assert_not_called()
                self.world.apply_settings.assert_not_called()

    def test_ambiguous_or_different_installed_asset_reloads(self):
        other = "/Game/AnotherPackage/Town12"
        for installed in ([TOWN, other], ["Town12", other], [other], []):
            with self.subTest(installed=installed):
                self.connection["available_maps"] = installed
                self.assertIs(self.load("Town12"), self.loaded_world)
                self.world.apply_settings.assert_not_called()

    def test_short_alias_with_changed_episode_reloads(self):
        self.connection["available_maps"] = ["Town12"]
        self.native.get_world.return_value = SimpleNamespace(id=18)
        self.assertIs(self.load("Town12"), self.loaded_world)
        self.world.apply_settings.assert_not_called()
        self.assertIn("changed", self.connection["startup"]["carla_reload_reason"])

    def test_short_alias_with_leftover_actor_reloads(self):
        self.connection["available_maps"] = ["Town12"]
        self.world.get_actors.return_value = [SimpleNamespace(type_id="sensor.camera.rgb")]
        self.assertIs(self.load("Town12"), self.loaded_world)
        self.world.apply_settings.assert_not_called()
        self.assertIn("actor to clear", self.connection["startup"]["carla_reload_reason"])

    def test_unknown_or_dynamic_actor_triggers_reload(self):
        for kind in ("vehicle.lincoln.mkz_2020", "walker.pedestrian.0001",
                     "controller.ai.walker", "sensor.camera.rgb", "static.prop.box01",
                     "traffic.custom", "traffic.speed_limit.fake", ""):
            with self.subTest(actor=kind):
                self.world.get_actors.return_value = [SimpleNamespace(type_id=kind)]
                self.assertIs(self.load(), self.loaded_world)
                self.world.apply_settings.assert_not_called()
                self.assertIn("actor to clear", self.connection["startup"]["carla_reload_reason"])

    def test_changed_episode_reloads(self):
        self.native.get_world.return_value = SimpleNamespace(id=18)
        self.assertIs(self.load(), self.loaded_world)
        self.world.apply_settings.assert_not_called()
        self.assertIn("changed", self.connection["startup"]["carla_reload_reason"])

    def test_missing_episode_or_preflight_handle_reloads(self):
        self.connection["world"] = SimpleNamespace()
        self.assertIs(self.load(), self.loaded_world)
        self.assertIn("episode ID", self.connection["startup"]["carla_reload_reason"])

    def test_unsupported_reset_api_reloads_without_mutating_settings(self):
        self.world.freeze_all_traffic_lights = None
        self.assertIs(self.load(), self.loaded_world)
        self.world.apply_settings.assert_not_called()
        self.world.reset_all_traffic_lights.assert_not_called()

    def test_missing_settings_factory_reloads_without_mutation(self):
        del self.carla.WorldSettings
        self.assertIs(self.load(), self.loaded_world)
        self.world.apply_settings.assert_not_called()

    def test_inspection_failure_reloads(self):
        self.world.get_actors.side_effect = RuntimeError("RPC timed out")
        self.assertIs(self.load(), self.loaded_world)
        self.world.apply_settings.assert_not_called()
        self.assertIn("RPC timed out", self.connection["startup"]["carla_reload_reason"])

    def test_reset_failure_falls_back_to_native_reload(self):
        self.world.reset_all_traffic_lights.side_effect = RuntimeError("reset failed")
        self.assertIs(self.load(), self.loaded_world)
        self.native.load_world.assert_called_once_with(TOWN)
        self.assertFalse(self.connection["startup"]["carla_world_reused"])
        self.assertIn("reset failed", self.connection["startup"]["carla_reload_reason"])

    def test_extended_load_arguments_are_forwarded_without_reuse(self):
        self.assertIs(self.load(TOWN, False, map_layers="All"), self.loaded_world)
        self.native.load_world.assert_called_once_with(TOWN, False, map_layers="All")
        self.world.get_actors.assert_not_called()

    def test_unrelated_endpoint_and_extended_constructor_use_native_client(self):
        with self.context():
            for args, kwargs in ((('remote', 2000), {}),
                                 (('127.0.0.1', 2001), {}),
                                 (('127.0.0.1', 2000, 4), {}),
                                 ((), dict(host="127.0.0.1", port=2000, worker_threads=4))):
                self.assertEqual(self.module.carla.Client(*args, **kwargs), "other-client")
                self.carla.Client.assert_called_with(*args, **kwargs)
        self.assertFalse(self.connection["startup"]["carla_client_reused"])

    def test_missing_retained_client_preserves_native_constructor(self):
        del self.connection["client"]
        with self.context():
            self.assertEqual(self.module.carla.Client("127.0.0.1", 2000), "other-client")
        self.carla.Client.assert_called_once_with("127.0.0.1", 2000)

    def test_proxy_forwards_calls_and_native_module_types(self):
        with self.context():
            self.assertIs(self.module.carla.Vehicle, self.carla.Vehicle)
            proxy = self.module.carla.Client(host="127.0.0.1", port=2000)
            proxy.set_timeout(60)
            self.assertEqual(proxy.get_trafficmanager(8000), "TM")
            self.assertIs(proxy.get_world(), self.world)
            self.assertIs(unwrap_carla_client(proxy), self.native)
            self.assertIs(unwrap_carla_client(self.native), self.native)
        self.native.set_timeout.assert_called_once_with(60)
        self.native.get_trafficmanager.assert_called_once_with(8000)

    def test_load_interception_happens_only_once_and_never_after_context(self):
        with self.context():
            proxy = self.module.carla.Client("127.0.0.1", 2000)
            self.assertIs(proxy.load_world(TOWN), self.world)
            self.assertIs(proxy.load_world(TOWN), self.loaded_world)
        self.assertIs(proxy.load_world(TOWN), self.loaded_world)
        self.assertEqual(self.native.load_world.call_count, 2)
        self.world.reset_all_traffic_lights.assert_called_once()

    def test_context_restores_module_and_client_factory_after_constructor_failure(self):
        with self.assertRaisesRegex(RuntimeError, "constructor failed"):
            with self.context():
                raise RuntimeError("constructor failed")
        self.assertIs(self.module.carla, self.carla)
        self.assertIs(self.module.METSRClient, self.metsr)
        self.assertIn("total_connect_s", self.connection["startup"])

    def test_failed_reload_keeps_exception_and_records_timing(self):
        self.native.load_world.side_effect = RuntimeError("load failed")
        with self.assertRaisesRegex(RuntimeError, "load failed"):
            self.load("Town10")
        self.assertEqual(self.connection["startup"]["carla_world_action"], "load_failed")
        self.assertIn("carla_load_s", self.connection["startup"])
        self.assertIs(self.module.carla, self.carla)

    def test_metsr_constructor_is_timed_and_unchanged(self):
        with self.context():
            self.assertEqual(self.module.METSRClient(host="localhost", port=4000), "metsr-client")
        self.metsr.assert_called_once_with(host="localhost", port=4000)
        self.stage.assert_called_once_with("Connecting to METS-R")
        self.assertGreaterEqual(self.connection["startup"]["metsr_connect_s"], 0)

    def test_metsr_constructor_failure_records_time_and_restores_bindings(self):
        self.metsr.side_effect = RuntimeError("socket closed")
        with self.assertRaisesRegex(RuntimeError, "socket closed"):
            with self.context():
                self.module.METSRClient(host="localhost", port=4000)
        self.assertIn("metsr_connect_s", self.connection["startup"])
        self.assertIs(self.module.METSRClient, self.metsr)

    def test_stage_cancellation_propagates_without_world_reload(self):
        self.stage.side_effect = RuntimeError("cancelled")
        with self.assertRaisesRegex(RuntimeError, "cancelled"):
            self.load()
        self.native.load_world.assert_not_called()
        self.world.apply_settings.assert_not_called()
        self.assertIs(self.module.carla, self.carla)
        self.assertIs(self.module.METSRClient, self.metsr)

    def test_missing_carla_binding_keeps_unsupported_adapter_unchanged(self):
        del self.module.carla
        with self.context():
            self.assertFalse(hasattr(self.module, "carla"))
            self.assertEqual(self.module.METSRClient(port=4000), "metsr-client")
        self.assertFalse(hasattr(self.module, "carla"))
        self.assertIs(self.module.METSRClient, self.metsr)
        self.assertIn("total_connect_s", self.connection["startup"])


if __name__ == "__main__":
    unittest.main()
