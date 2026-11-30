"""Offline PCLA startup cache checks: episode scope, route state and cleanup."""
from types import ModuleType, SimpleNamespace
import sys
import unittest
from unittest.mock import patch

from scenic_integration.agent_startup import install_agent_startup


class AgentStartupTests(unittest.TestCase):
    def setUp(self):
        self.route = ModuleType("_test_pcla_route")
        exec('''
builds = 0
references = 0
constructors = 0
class DAO:
    def __init__(self, world_map, resolution):
        self._wmap = world_map
        self._sampling_resolution = resolution
class GlobalRoutePlanner:
    def __init__(self, dao):
        global constructors
        constructors += 1
        self._dao = dao
        self._topology = self._graph = None
        self._id_map = self._road_id_to_edge = None
        self._intersection_end_node = -1
        self._previous_decision = "VOID"
    def setup(self):
        global builds
        builds += 1
        self._topology = [self._dao._wmap.name]
        self._graph = {"map": self._dao._wmap.name}
        self._id_map = {"A": 1}
        self._road_id_to_edge = {1: (1, 2)}
    def trace_route(self, origin, destination):
        previous = self._previous_decision
        self._previous_decision = "LEFT"
        self._intersection_end_node = 12
        return (origin, destination, previous, self._dao._sampling_resolution)
def _get_latlon_ref(world):
    global references
    references += 1
    return (42.0, 2.0)
def interpolate_trajectory(world, points, hop_resolution=1.0):
    planner = GlobalRoutePlanner(DAO(world.get_map(), hop_resolution))
    planner.setup()
    result = [planner.trace_route(a, b) for a, b in zip(points, points[1:])]
    return _get_latlon_ref(world), result, planner
''', vars(self.route))
        self.provider = ModuleType("_test_pcla_provider")
        exec('''
builds = 0
class GlobalRoutePlanner:
    def __init__(self, world_map, resolution):
        global builds
        builds += 1
        self.world_map = world_map
        self.resolution = resolution
    def trace_route(self, origin, destination):
        return (origin, destination, self.resolution)
class CarlaDataProvider:
    @staticmethod
    def set_world(world):
        CarlaDataProvider._grp = GlobalRoutePlanner(world.get_map(), 2.0)
''', vars(self.provider))
        self.pcla = ModuleType("_test_pcla")
        self.pcla.interpolate_trajectory = self.route.interpolate_trajectory
        self.pcla.CarlaDataProvider = self.provider.CarlaDataProvider

        class PCLA:
            def setup_agent(self, selector):
                self.selector = selector
                return selector
            def setup_route(self):
                return "route"
            def setup_sensors(self):
                raise RuntimeError("sensor timeout")

        self.pcla.PCLA = PCLA
        self.world_map = SimpleNamespace(name="Town12")
        self.world = SimpleNamespace(id=1, get_map=lambda: self.world_map)
        self.client = object()
        self.progress = []
        self.original_interpolate = self.route.interpolate_trajectory
        self.original_planner = self.route.GlobalRoutePlanner
        self.original_provider_planner = self.provider.GlobalRoutePlanner
        self.original_method = PCLA.setup_agent
        self.module_patch = patch.dict(sys.modules, {
            self.route.__name__: self.route, self.provider.__name__: self.provider})
        self.module_patch.start()
        self.addCleanup(self.module_patch.stop)
        self.restore = install_agent_startup(self.pcla, self.client, progress=self.progress.append)
        self.addCleanup(self.restore)

    def trace(self, *, world=None, resolution=1.0):
        return self.pcla.interpolate_trajectory(world or self.world, ["A", "B", "C"], resolution)

    def test_repeated_routes_reuse_only_static_graph_and_reference(self):
        first = self.trace()
        second = self.trace()
        self.assertEqual(first[:2], second[:2])
        self.assertEqual(first[1], [("A", "B", "VOID", 1.0), ("B", "C", "LEFT", 1.0)])
        self.assertEqual(self.route.builds, 1)
        self.assertEqual(self.route.references, 1)
        self.assertEqual(self.route.constructors, 2)
        self.assertIsNot(first[2], second[2])
        self.assertIs(first[2]._graph, second[2]._graph)

    def test_episode_changes_invalidate_even_if_old_episode_returns(self):
        for episode in (1, 2, 1):
            self.world.id = episode
            self.trace()
        self.assertEqual(self.route.builds, 3)
        self.assertEqual(self.route.references, 3)

    def test_map_identity_and_resolution_are_part_of_graph_key(self):
        self.trace()
        self.trace(resolution=2.0)
        self.world_map = SimpleNamespace(name="Town12")
        self.trace()
        self.assertEqual(self.route.builds, 3)
        self.assertEqual(self.route.references, 2)

    def test_other_world_with_same_episode_has_its_own_gps_reference(self):
        other_map = SimpleNamespace(name="Town11")
        other_world = SimpleNamespace(id=1, get_map=lambda: other_map)
        self.trace()
        self.trace(world=other_world)
        self.trace()
        self.assertEqual(self.route.builds, 2)
        self.assertEqual(self.route.references, 2)

    def test_cache_is_bounded(self):
        for resolution in (1.0, 2.0, 3.0, 1.0):
            self.trace(resolution=resolution)
        self.assertEqual(self.route.builds, 4)

    def test_invalid_episode_or_resolution_does_not_cache(self):
        for episode in (None, True, -1, "1"):
            self.world.id = episode
            self.trace()
            self.trace()
        self.world.id = 1
        for resolution in (0, -1, float("nan"), True):
            self.trace(resolution=resolution)
            self.trace(resolution=resolution)
        self.assertEqual(self.route.builds, 16)

    def test_unknown_planner_fields_fall_back_to_full_setup(self):
        original = self.original_planner.__init__
        def changed(planner, dao):
            original(planner, dao)
            planner.future_mutable_state = []
        with patch.object(self.original_planner, "__init__", changed):
            self.trace()
            self.trace()
        self.assertEqual(self.route.builds, 2)

    def test_failed_route_does_not_leak_context(self):
        with patch.object(self.original_planner, "trace_route", side_effect=RuntimeError("bad route")):
            with self.assertRaisesRegex(RuntimeError, "bad route"):
                self.trace()
        # A direct unscoped helper call must not reuse the active batch entry.
        direct = self.route.GlobalRoutePlanner(self.route.DAO(self.world_map, 1.0))
        direct.setup()
        self.trace()
        self.assertEqual(self.route.builds, 2)

    def test_provider_does_no_work_until_read_and_supports_attribute_writes(self):
        provider = self.pcla.CarlaDataProvider
        provider.set_world(self.world)
        self.assertIsInstance(provider._grp, self.original_provider_planner)
        self.assertEqual(self.provider.builds, 0)
        self.assertEqual(provider._grp.trace_route("A", "B"), ("A", "B", 2.0))
        provider._grp.resolution = 3.0
        self.assertEqual(provider._grp.trace_route("A", "B"), ("A", "B", 3.0))
        self.assertEqual(self.provider.builds, 1)
        provider.set_world(self.world)
        self.assertEqual(self.provider.builds, 1)
        # The deferred planner owns its original constructor beyond unpatching.
        self.restore()
        self.assertEqual(provider._grp.trace_route("A", "B"), ("A", "B", 2.0))
        self.assertEqual(self.provider.builds, 2)

    def test_phase_timings_and_failures_preserve_method_behavior(self):
        instance = self.pcla.PCLA()
        self.assertEqual(instance.setup_agent("tfv6_visiononly"), "tfv6_visiononly")
        self.assertEqual(instance.setup_route(), "route")
        with self.assertRaisesRegex(RuntimeError, "sensor timeout"):
            instance.setup_sensors()
        self.assertEqual(set(instance._demo5_startup_timings),
                         {"setup_agent", "setup_route", "setup_sensors"})
        self.assertTrue(all(value >= 0 for value in instance._demo5_startup_timings.values()))
        self.assertEqual(len(self.progress), 3)
        self.assertIn("model", self.progress[0])
        self.assertIn("route", self.progress[1])
        self.assertIn("sensors", self.progress[2])

    def test_restore_is_idempotent_and_restores_all_bindings(self):
        self.trace()
        self.restore()
        self.restore()
        self.assertIs(self.route.interpolate_trajectory, self.original_interpolate)
        self.assertIs(self.pcla.interpolate_trajectory, self.original_interpolate)
        self.assertIs(self.route.GlobalRoutePlanner, self.original_planner)
        self.assertIs(self.provider.GlobalRoutePlanner, self.original_provider_planner)
        self.assertIs(self.pcla.PCLA.setup_agent, self.original_method)
        self.trace()
        self.assertEqual(self.route.builds, 2)

    def test_unsupported_hosts_keep_working(self):
        restore = install_agent_startup(SimpleNamespace(), object())
        restore()

    def test_inherited_methods_are_removed_on_restore(self):
        class Child(self.pcla.PCLA):
            pass
        module = SimpleNamespace(PCLA=Child)
        restore = install_agent_startup(module, object())
        self.assertIn("setup_agent", vars(Child))
        restore()
        self.assertNotIn("setup_agent", vars(Child))

    def test_immutable_custom_class_is_left_unchanged(self):
        class ReadOnly(type):
            def __setattr__(cls, name, value):
                raise TypeError("read-only host")
        class Custom(metaclass=ReadOnly):
            def setup_agent(self, selector):
                return selector
        original = Custom.setup_agent
        restore = install_agent_startup(SimpleNamespace(PCLA=Custom), object())
        self.assertIs(Custom.setup_agent, original)
        restore()

    def test_invalid_cache_size_rejected(self):
        for size in (True, 0, -1, 1.5):
            with self.assertRaises(ValueError):
                install_agent_startup(SimpleNamespace(), object(), max_entries=size)


if __name__ == "__main__":
    unittest.main()
