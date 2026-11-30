"""Clock, geometry and cached-observation failures without CARLA or GPU models."""
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scenic_integration import agent_contracts, controllers


class WorldContractTests(unittest.TestCase):
    def host(self, dt=.05, sync=True, blueprint="vehicle.lincoln.mkz_2017"):
        settings = SimpleNamespace(fixed_delta_seconds=dt, synchronous_mode=sync)
        world = SimpleNamespace(get_settings=lambda: settings)
        return SimpleNamespace(get_world=lambda: world), SimpleNamespace(type_id=blueprint)

    def test_all_verified_policy_families_reject_incorrect_clocks_before_construction(self):
        for family, profile in agent_contracts._CONTROL_PROFILES.items():
            for dt, sync in ((.1, True), (.025, True), (.05, False), (None, True), (float("nan"), True)):
                with self.subTest(family=family, dt=dt, sync=sync):
                    client, actor = self.host(dt, sync, profile.ego_blueprint or "custom.vehicle")
                    construct = Mock()
                    with self.assertRaisesRegex(RuntimeError, "requires synchronous CARLA"):
                        controllers._construct_pcla(construct, family, actor, "route.xml", client)
                    construct.assert_not_called()

    def test_verified_vehicle_geometry_and_native_clock_are_preserved(self):
        client, actor = self.host()
        contract = agent_contracts.validate_world_contract("tfv4_aim_1", client, actor)
        self.assertEqual(contract["fixed_delta_seconds"], .05)
        self.assertEqual(contract["vehicle_contract"], "verified")
        actor.type_id = "vehicle.tesla.model3"
        with self.assertRaisesRegex(RuntimeError, "requires ego_blueprint"):
            agent_contracts.validate_world_contract("tfv4_aim_1", client, actor)

    def test_unknown_agents_do_not_inherit_a_guessed_vehicle_or_frequency(self):
        self.assertEqual(agent_contracts.validate_world_contract("custom_new", object(), object()),
                         {"selector": "custom_new", "status": "unverified"})
        self.assertIsNone(agent_contracts.control_profile("lmdrivecustom"))

    def test_minddrive_variants_use_bench2drive_vehicle_before_model_construction(self):
        for selector in ("minddrive_05b", "minddrive_3b", "minddrive_3b_7"):
            with self.subTest(selector=selector):
                profile = agent_contracts.control_profile(selector)
                self.assertEqual(profile.ego_blueprint, "vehicle.lincoln.mkz_2020")
                client, actor = self.host(blueprint=profile.ego_blueprint)
                contract = agent_contracts.validate_world_contract(selector, client, actor)
                self.assertEqual(contract["vehicle_contract"], "verified")
                self.assertEqual(contract["expected_ego_blueprint"], actor.type_id)
                actor.type_id = "vehicle.lincoln.mkz_2017"
                construct = Mock()
                with self.assertRaisesRegex(RuntimeError, "requires ego_blueprint"):
                    controllers._construct_pcla(construct, selector, actor, "route.xml", client)
                construct.assert_not_called()

    def test_scenic_timestep_mismatch_fails_before_any_import_or_route_construction(self):
        for dt in (.025, .1, None, False, float("inf")):
            with self.subTest(dt=dt), self.assertRaisesRegex(RuntimeError, "requires Scenic timestep=0.05"):
                controllers.create_scenic_pcla(SimpleNamespace(timestep=dt), object(),
                                               "tfv6_visiononly", "route.xml", "output.xml")
        agent_contracts.validate_simulation_timestep("tfv6_visiononly", .05)
        agent_contracts.validate_simulation_timestep("custom_agent", None)

    def test_missing_blueprint_evidence_is_explicit(self):
        client, actor = self.host(blueprint="custom.vehicle")
        contract = agent_contracts.validate_world_contract("neat_neat", client, actor)
        self.assertEqual(contract["vehicle_contract"], "unverified")
        self.assertIsNone(contract["expected_ego_blueprint"])


class ProviderTickTests(unittest.TestCase):
    def test_native_cache_refreshes_before_policy_once_per_frame_without_stepping(self):
        events = []
        provider = SimpleNamespace(on_carla_tick=lambda: events.append("refresh"))
        namespace = {"CarlaDataProvider": provider, "events": events}
        exec("class Host:\n    def get_action(self):\n        events.append('action')\n        return 7\n", namespace)
        pcla = namespace["Host"]()
        snapshot = SimpleNamespace(frame=10)
        pcla.world = SimpleNamespace(get_snapshot=lambda: snapshot, tick=Mock())
        contract = {}
        agent_contracts.install_provider_tick(pcla, contract)
        self.assertEqual(pcla.get_action(), 7)
        pcla.get_action()
        snapshot.frame = 11
        pcla.get_action()
        self.assertEqual(events, ["refresh", "action", "action", "refresh", "action"])
        pcla.world.tick.assert_not_called()
        self.assertEqual(contract["provider_tick"], "refreshed_before_action")

    def test_failed_refresh_prevents_inference_and_can_retry_same_frame(self):
        provider = SimpleNamespace(on_carla_tick=Mock(side_effect=[RuntimeError("read failed"), None]))
        namespace = {"CarlaDataProvider": provider}
        exec("class Host:\n    def get_action(self):\n        self.actions += 1\n", namespace)
        pcla = namespace["Host"]()
        pcla.actions = 0
        pcla.world = SimpleNamespace(get_snapshot=lambda: SimpleNamespace(frame=1))
        agent_contracts.install_provider_tick(pcla, {})
        with self.assertRaisesRegex(RuntimeError, "read failed"):
            pcla.get_action()
        self.assertEqual(pcla.actions, 0)
        pcla.get_action()
        self.assertEqual(pcla.actions, 1)

    def test_custom_provider_is_reported_without_replacing_custom_host(self):
        original = Mock(return_value=3)
        pcla = SimpleNamespace(get_action=original)
        contract = {}
        agent_contracts.install_provider_tick(pcla, contract)
        self.assertIs(pcla.get_action, original)
        self.assertEqual(contract["provider_tick"], "not_exposed_by_host")


if __name__ == "__main__":
    unittest.main()
