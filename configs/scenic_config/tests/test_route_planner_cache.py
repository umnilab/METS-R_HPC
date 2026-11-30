"""No-server checks for the batch-scoped CARLA route-graph cache."""
from __future__ import annotations

import importlib.util
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scenic_integration.route_planner_cache import install_route_planner_cache


class RoutePlannerCacheTests(unittest.TestCase):
    def setUp(self):
        class Planner:
            builds = 0
            constructors = 0

            def __init__(self, wmap, sampling_resolution):
                Planner.constructors += 1
                self._wmap = wmap
                self._sampling_resolution = sampling_resolution
                self._topology = self._graph = None
                self._id_map = self._road_id_to_edge = None
                self._intersection_end_node = -1
                self._previous_decision = "VOID"
                self._build_topology()
                self._build_graph()
                self._find_loose_ends()
                self._lane_change_link()

            def _build_topology(self):
                Planner.builds += 1
                self._topology = [self._wmap.name]

            def _build_graph(self):
                self._graph = {"main": self._topology[0]}
                self._id_map = {"start": 0}
                self._road_id_to_edge = {0: (0, 1)}

            def _find_loose_ends(self):
                self._graph["loose"] = True

            def _lane_change_link(self):
                self._graph["lane_change"] = True

            def trace_route(self, origin, destination):
                answer = (self._graph["main"], origin, destination,
                          self._previous_decision, self._intersection_end_node)
                self._previous_decision = "LEFT"
                self._intersection_end_node = 42
                return answer

        module = SimpleNamespace(GlobalRoutePlanner=Planner)

        class Simulation:
            def setup(self):
                self.grp = module.GlobalRoutePlanner(
                    getattr(self, "planner_map", self.map), self.resolution)
                if getattr(self, "fail", False):
                    raise RuntimeError("setup failed")
                return "ready"

        module.CosimSimulation = Simulation
        self.module = module
        self.Planner = Planner
        self.client = object()
        self.original_setup = Simulation.setup
        self.restore = install_route_planner_cache(module)
        self.addCleanup(self.restore)

    def simulation(self, *, client=None, episode=1, resolution=2.0, name="Town12"):
        sim = self.module.CosimSimulation()
        sim.carla_client = self.client if client is None else client
        sim.carla_world = SimpleNamespace(id=episode)
        # CARLA get_map() can produce a new Python wrapper every trial.
        sim.map = SimpleNamespace(name=name)
        sim.resolution = resolution
        return sim

    def test_reuses_graph_but_constructs_fresh_route_decisions_and_map(self):
        first = self.simulation()
        self.assertEqual(first.setup(), "ready")
        first_answer = first.grp.trace_route("A", "B")
        second = self.simulation()
        second.setup()
        self.assertEqual(self.Planner.builds, 1)
        self.assertEqual(self.Planner.constructors, 2)
        self.assertIsNot(first.grp, second.grp)
        self.assertIs(first.grp._graph, second.grp._graph)
        self.assertIs(second.grp._wmap, second.map)
        self.assertIsNot(first.map, second.map)
        self.assertEqual(second.grp.trace_route("A", "B"), first_answer)
        self.assertEqual(second.grp._graph, {"main": "Town12", "loose": True,
                                            "lane_change": True})

    def test_same_town_reload_invalidates_episode_even_after_switch_back(self):
        for episode in (1, 2, 1):
            self.simulation(episode=episode).setup()
        self.assertEqual(self.Planner.builds, 3)

    def test_client_and_resolution_are_not_shared(self):
        for kwargs in ({}, {"client": object()}, {"resolution": 1.0}):
            self.simulation(**kwargs).setup()
        self.assertEqual(self.Planner.builds, 3)

    def test_missing_or_invalid_episode_bypasses_cache(self):
        for episode in (None, True, 1.0, "1", -1):
            with self.subTest(episode=episode):
                for _ in range(2):
                    self.simulation(episode=episode).setup()
        self.assertEqual(self.Planner.builds, 10)

    def test_calls_outside_setup_and_other_maps_bypass_cache(self):
        sim = self.simulation()
        sim.setup()
        for _ in range(2):
            self.module.GlobalRoutePlanner(sim.map, 2.0)
        for _ in range(2):
            sim.planner_map = SimpleNamespace(name="DifferentMap")
            sim.setup()
        self.assertEqual(self.Planner.builds, 5)

    def test_failed_setup_restores_context_and_can_reuse_completed_graph(self):
        sim = self.simulation()
        sim.fail = True
        with self.assertRaisesRegex(RuntimeError, "setup failed"):
            sim.setup()
        self.module.GlobalRoutePlanner(sim.map, 2.0)
        self.simulation().setup()
        self.assertEqual(self.Planner.builds, 2)

    def test_unknown_planner_state_is_not_cached(self):
        original_init = self.Planner.__init__

        def extended_init(planner, *args):
            original_init(planner, *args)
            planner.future_mutable_state = []

        self.Planner.__init__ = extended_init
        self.simulation().setup()
        self.simulation().setup()
        self.assertEqual(self.Planner.builds, 2)

    def test_restore_restores_both_bindings_and_is_idempotent(self):
        self.simulation().setup()
        self.restore()
        self.restore()
        self.assertIs(self.module.GlobalRoutePlanner, self.Planner)
        self.assertIs(self.module.CosimSimulation.setup, self.original_setup)
        self.simulation().setup()
        self.assertEqual(self.Planner.builds, 2)

    def test_restore_preserves_later_patches(self):
        replacement_planner = object()
        replacement_setup = lambda self: None
        self.module.GlobalRoutePlanner = replacement_planner
        self.module.CosimSimulation.setup = replacement_setup
        self.restore()
        self.assertIs(self.module.GlobalRoutePlanner, replacement_planner)
        self.assertIs(self.module.CosimSimulation.setup, replacement_setup)

    def test_bounded_cache_rebuilds_evicted_entry(self):
        clients = [object() for _ in range(3)]
        for client in (*clients, clients[0]):
            self.simulation(client=client).setup()
        self.assertEqual(self.Planner.builds, 4)

    def test_invalid_capacity_rejected_before_mutation(self):
        for limit in (True, 0, -1, 1.5):
            with self.subTest(limit=limit), self.assertRaises(ValueError):
                install_route_planner_cache(self.module, max_entries=limit)

    def test_inherited_setup_is_removed_when_restored(self):
        self.restore()
        parent = self.module.CosimSimulation
        child = type("Child", (parent,), {})
        self.module.CosimSimulation = child
        restore = install_route_planner_cache(self.module)
        self.assertIn("setup", vars(child))
        restore()
        self.assertNotIn("setup", vars(child))
        self.assertIs(child.setup, parent.setup)

    def test_failed_graph_is_never_cached(self):
        original = self.Planner._build_graph
        with patch.object(self.Planner, "_build_graph", side_effect=RuntimeError("bad graph")):
            with self.assertRaisesRegex(RuntimeError, "bad graph"):
                self.simulation().setup()
        self.assertIs(self.Planner._build_graph, original)
        self.simulation().setup()
        self.simulation().setup()
        self.assertEqual(self.Planner.builds, 2)

    def test_incompatible_adapter_is_an_unchanged_noop(self):
        for module in (SimpleNamespace(),
                       SimpleNamespace(GlobalRoutePlanner=object, CosimSimulation=object),
                       SimpleNamespace(GlobalRoutePlanner=lambda: None,
                                       CosimSimulation=self.module.CosimSimulation)):
            before = vars(module).copy()
            install_route_planner_cache(module)()
            self.assertEqual(vars(module), before)


def _native_dependencies_available():
    try:
        return all(importlib.util.find_spec(name) is not None for name in
                   ("carla", "scenic.simulators.carla.global_route_planner"))
    except (ImportError, ValueError):
        return False


@unittest.skipUnless(_native_dependencies_available(),
                     "Requires installed CARLA/Scenic Python packages; no servers")
class NativeRoutePlannerCacheTests(unittest.TestCase):
    def test_real_planner_builds_once_and_returns_same_native_waypoint_route(self):
        import carla
        from scenic.simulators.carla.global_route_planner import GlobalRoutePlanner, RoadOption

        self.assertTrue(hasattr(carla.World, "id"), "Native World must expose its episode ID")
        # carla.Map parses this OpenDRIVE locally: no Client, World or RPC.
        opendrive = """<?xml version="1.0" standalone="yes"?>
<OpenDRIVE>
 <header revMajor="1" revMinor="4" name="offline_cache_test" version="1.0"
         date="2026-10-23" north="0" south="0" east="120" west="0">
  <geoReference><![CDATA[+proj=tmerc +lat_0=42 +lon_0=2 +k=1 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs]]></geoReference>
 </header>
 <road name="Straight" length="100" id="1" junction="-1">
  <link><successor elementType="road" elementId="2" contactPoint="start"/></link>
  <planView><geometry s="0" x="0" y="0" hdg="0" length="100"><line/></geometry></planView>
  <elevationProfile><elevation s="0" a="0" b="0" c="0" d="0"/></elevationProfile>
  <lateralProfile/>
  <lanes><laneSection s="0">
   <center><lane id="0" type="none" level="false"><link/>
    <roadMark sOffset="0" type="solid" weight="standard" color="standard" width="0.15"/>
   </lane></center>
   <right><lane id="-1" type="driving" level="false"><link><successor id="-1"/></link>
    <width sOffset="0" a="3.5" b="0" c="0" d="0"/>
    <roadMark sOffset="0" type="solid" weight="standard" color="standard" width="0.15"/>
   </lane></right>
  </laneSection></lanes>
 </road>
 <road name="Continuation" length="20" id="2" junction="-1">
  <link><predecessor elementType="road" elementId="1" contactPoint="end"/></link>
  <planView><geometry s="0" x="100" y="0" hdg="0" length="20"><line/></geometry></planView>
  <elevationProfile><elevation s="0" a="0" b="0" c="0" d="0"/></elevationProfile>
  <lateralProfile/>
  <lanes><laneSection s="0">
   <center><lane id="0" type="none" level="false"><link/>
    <roadMark sOffset="0" type="solid" weight="standard" color="standard" width="0.15"/>
   </lane></center>
   <right><lane id="-1" type="driving" level="false"><link><predecessor id="-1"/></link>
    <width sOffset="0" a="3.5" b="0" c="0" d="0"/>
    <roadMark sOffset="0" type="solid" weight="standard" color="standard" width="0.15"/>
   </lane></right>
  </laneSection></lanes>
 </road>
</OpenDRIVE>"""
        module = SimpleNamespace(GlobalRoutePlanner=GlobalRoutePlanner)

        class Simulation:
            def setup(self):
                self.grp = module.GlobalRoutePlanner(self.map, sampling_resolution=2.0)

        module.CosimSimulation = Simulation
        client = object()

        def simulation(episode=10):
            sim = Simulation()
            sim.carla_client = client
            sim.carla_world = SimpleNamespace(id=episode)
            sim.map = carla.Map("offline_cache_test", opendrive)
            sim.setup()
            return sim

        original_build = GlobalRoutePlanner._build_topology
        builds = []

        def build(planner):
            builds.append(planner)
            return original_build(planner)

        with patch.object(GlobalRoutePlanner, "_build_topology", build):
            restore = install_route_planner_cache(module)
            self.addCleanup(restore)
            first = simulation()
            start, end = carla.Location(x=5, y=1.75), carla.Location(x=95, y=1.75)
            original = GlobalRoutePlanner(first.map, 2.0)
            # Do not count the independent uncached reference in cache totals.
            builds.clear()
            expected = original.trace_route(start, end)
            self.assertGreater(len(expected), 10)
            first.grp._previous_decision = RoadOption.LEFT
            first.grp._intersection_end_node = 999
            second = simulation()
            self.assertEqual(len(builds), 0)
            self.assertIs(first.grp._graph, second.grp._graph)
            self.assertEqual(second.grp._previous_decision, RoadOption.VOID)
            self.assertEqual(second.grp._intersection_end_node, -1)

            def signature(route):
                return [(round(wp.s, 6), wp.road_id, wp.lane_id, option)
                        for wp, option in route]

            self.assertEqual(signature(second.grp.trace_route(start, end)), signature(expected))
            # Repeated use must match an independently constructed planner,
            # including any state its own trace_route intentionally retains.
            for origin_x in (10, 20, 5):
                origin = carla.Location(x=origin_x, y=1.75)
                self.assertEqual(signature(second.grp.trace_route(origin, end)),
                                 signature(original.trace_route(origin, end)))
            reloaded = simulation(episode=11)
            self.assertEqual(len(builds), 1)
            self.assertIsNot(reloaded.grp._graph, second.grp._graph)
            self.assertEqual(signature(reloaded.grp.trace_route(start, end)), signature(expected))


if __name__ == "__main__":
    unittest.main()
