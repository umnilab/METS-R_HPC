"""Prepared road spawns retain mapped area, origins, orientation and demand settings."""

from pathlib import Path
import random
import textwrap
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from shapely.geometry import MultiPolygon, Point, Polygon, box

try:
    from scenic.core.distributions import RejectionException, Samplable
    from scenic.core.regions import PolygonalRegion, PolylineRegion, nowhere
    from scenic.core.vectors import VectorField
    from scenic.domains.driving.road_sampling import RoadSampler
    from scenic.domains.driving.roads import Road
except ImportError:
    RoadSampler = None

from scenic_integration import demand
from scenic_integration.demand import (
    prepare_spawn_roads, sampled_spawn_road, spawn_region_outside_bubble,
)
from scenic_integration.polygon_sampling import install_polygon_sampling


def road(road_id, polygon, heading=0, uid=None):
    bounds_polygon = polygon.geoms[0] if isinstance(polygon, MultiPolygon) else polygon
    minx, miny, maxx, maxy = bounds_polygon.bounds
    middle = (miny + maxy) / 2
    return Road(
        uid=uid or f"road:{road_id}", id=road_id, polygon=polygon,
        centerline=PolylineRegion(points=[(minx, middle), (maxx, middle)]),
        leftEdge=PolylineRegion(points=[(minx, maxy), (maxx, maxy)]),
        rightEdge=PolylineRegion(points=[(minx, miny), (maxx, miny)]),
        orientation=VectorField(f"heading:{road_id}", lambda point: heading),
        lanes=(), forwardLanes=None, backwardLanes=None, sections=(), signals=(),
    )


needs_scenic = unittest.skipUnless(RoadSampler, "Requires the METSR2 branch of the Scenic fork")


class CountedRoads:
    def __init__(self, roads):
        self.roads = tuple(roads)
        self.scans = 0

    def __iter__(self):
        self.scans += 1
        return iter(self.roads)


class ForbiddenTree:
    def query(self, *args, **kwargs):
        raise AssertionError("Spawn preparation and selection must not query an R-tree")


def network(*roads, intersections=()):
    return SimpleNamespace(allRoads=CountedRoads(roads), intersections=intersections,
                           _rtree=ForbiddenTree())


def bubble(*uids):
    return SimpleNamespace(_bubble_element_uids=uids)


def resolved(simulation, road_network, prepared, road_ids=()):
    return sampled_spawn_road(simulation, road_network, prepared, road_ids).sample()


@needs_scenic
class RoadSpawnSamplingTests(unittest.TestCase):
    def setUp(self):
        self.simulation = SimpleNamespace()
        self.first = road("first", box(0, 0, 10, 4), heading=0.4)
        self.connector = road("connector", box(10, 0, 14, 4), heading=-0.8)
        self.network = network(self.first, self.connector)
        self.allowed = PolygonalRegion(polygon=box(0, 0, 14, 4))

    def test_preparation_includes_connectors_without_index_or_random_draws(self):
        self.network.roads = (self.first,)
        self.network.connectingRoads = (self.connector,)
        with patch("shapely.STRtree", side_effect=AssertionError("No spawn index")), \
             patch("random.choices", side_effect=AssertionError("Initialization RNG")):
            plan = prepare_spawn_roads(self.network, self.allowed)
        self.assertEqual(plan.roads, (self.first, self.connector))
        self.assertEqual(plan.sampler.roads, (self.first, self.connector))
        self.assertEqual(plan.sampler.cumulative_areas, (40, 56))

    def test_prepared_regions_and_triangulation_reused_for_every_draw(self):
        plan = prepare_spawn_roads(self.network, self.allowed, ("first",))
        triangulation = plan.sampler.roads[0]._samplingData
        scans = self.network.allRoads.scans
        with patch("scenic.core.regions.triangulatePolygon", side_effect=AssertionError("Retrangulation")):
            for _ in range(10):
                selected = resolved(self.simulation, self.network, plan, ("first",))
                self.assertIs(selected, self.first)
                self.assertIs(selected._samplingData, triangulation)
                selected.uniformPointInner()
        self.assertEqual(self.network.allRoads.scans, scans)

    def test_mapped_fragments_preserve_orientation_and_mapped_elevation(self):
        allowed = PolygonalRegion(polygon=box(2, 1, 7, 3), z=3)
        plan = prepare_spawn_roads(self.network, allowed)
        fragment = resolved(self.simulation, self.network, plan)
        self.assertEqual(plan.roads, (self.first,))
        self.assertIsNot(fragment, self.first)
        self.assertIs(fragment.orientation, self.first.orientation)
        self.assertEqual(fragment.z, 3)
        self.assertTrue(fragment.polygons.equals(allowed.polygons))
        for _ in range(20):
            point = fragment.uniformPointInner()
            self.assertTrue(allowed.polygons.covers(Point(point.x, point.y)))
            self.assertEqual(point.z, 3)
            self.assertAlmostEqual(point.heading.yaw, 0.4)

    def test_selected_ids_exclude_overpasses_and_preserve_duplicate_id_order(self):
        first = road(7, box(0, 0, 2, 4), uid="road:first")
        connector = road("7", box(2, 0, 5, 4), uid="road:connector")
        last = road(8, box(5, 0, 9, 4))
        overpass = road("overpass", box(0, 0, 9, 4))
        road_network = network(first, overpass, connector, first, last)
        plan = prepare_spawn_roads(road_network, self.allowed, (8, 7, "missing", 7))
        self.assertEqual(plan.roads, (first, connector, first, last))
        self.assertEqual(plan.sampler.cumulative_areas, (8, 20, 28, 44))
        self.assertEqual(plan.road_ids, frozenset(("8", "7", "missing")))
        reversed_plan = prepare_spawn_roads(road_network, self.allowed, ("missing", "7", 8))
        self.assertEqual(reversed_plan.roads, plan.roads)

    def test_prepared_plan_rejects_wrong_network_collection_or_origin_ids(self):
        plan = prepare_spawn_roads(self.network, self.allowed, ("first",))
        other_network = network(self.first, self.connector)
        with self.assertRaises(ValueError):
            sampled_spawn_road(self.simulation, other_network, plan, ("first",))
        with self.assertRaises(ValueError):
            sampled_spawn_road(self.simulation, self.network, plan, ("connector",))
        self.network.allRoads = CountedRoads((self.first,))
        with self.assertRaises(ValueError):
            sampled_spawn_road(self.simulation, self.network, plan, ("first",))
        replacement = prepare_spawn_roads(self.network, self.allowed, ("first",))
        self.assertIs(resolved(self.simulation, self.network, replacement, ("first",)), self.first)

    def test_unprepared_polygon_requires_explicit_preparation(self):
        with self.assertRaises(TypeError):
            sampled_spawn_road(self.simulation, self.network, self.allowed)

    def test_clipped_areas_weight_independent_draws_reproducibly(self):
        allowed = PolygonalRegion(polygon=box(8, 0, 14, 4))
        plan = prepare_spawn_roads(self.network, allowed)
        self.assertEqual(plan.sampler.cumulative_areas, (8, 24))
        def draw(seed):
            random.seed(seed)
            distributions = [sampled_spawn_road(self.simulation, self.network, plan)
                             for _ in range(1000)]
            with patch("random.choices", wraps=random.choices) as choices:
                values = Samplable.sampleAll(distributions)
            self.assertEqual(choices.call_count, 1000)
            self.assertTrue(all(call.kwargs.get("k", 1) == 1 for call in choices.call_args_list))
            return [values[item] is self.connector for item in distributions]
        first = draw(31)
        self.assertEqual(first, draw(31))
        self.assertGreater(sum(first), 610)
        self.assertLess(sum(first), 720)

    def test_polygon_and_line_intersection_keeps_only_polygon_area(self):
        split = road("split", MultiPolygon([box(0, 0, 2, 2), box(4, 0, 6, 2)]))
        allowed = PolygonalRegion(polygon=box(1, 0, 4, 2))
        road_network = network(split)
        plan = prepare_spawn_roads(road_network, allowed)
        fragment = resolved(self.simulation, road_network, plan)
        self.assertTrue(fragment.polygons.equals(box(1, 0, 2, 2)))
        self.assertEqual(fragment.size, 2)

    def test_empty_or_touch_only_mapped_area_rejects_at_sampling(self):
        for allowed, origins in (
            (nowhere, ()),
            (PolygonalRegion(polygon=box(30, 0, 31, 1)), ()),
            (PolygonalRegion(polygon=box(14, 0, 15, 4)), ()),
            (self.allowed, ("missing-origin",)),
        ):
            with self.subTest(region=allowed, origins=origins):
                plan = prepare_spawn_roads(self.network, allowed, origins)
                with self.assertRaisesRegex(RejectionException, "No eligible road area"):
                    sampled_spawn_road(self.simulation, self.network, plan, origins)

    def test_zero_triangle_sliver_is_excluded_before_road_indices_are_assigned(self):
        # Actual Town12 clipping result: positive area, but no Earcut triangles.
        polygon = Polygon([
            (467.21602248824865, -4504.694583040183),
            (464.46605326482444, -4504.7075934290815),
            (464.4660532648244, -4504.7075934290815),
        ])
        self.assertGreater(polygon.area, 0)
        for optimized in (False, True):
            with self.subTest(optimized=optimized):
                restore = install_polygon_sampling() if optimized else lambda: None
                try:
                    sliver = road("sliver", polygon)
                    valid = road("valid", box(470, -4505, 474, -4501))
                    road_network = network(sliver, valid)
                    allowed = PolygonalRegion(polygon=box(460, -4506, 475, -4500))
                    with patch("random.choices", side_effect=AssertionError("Initialization RNG")):
                        plan = prepare_spawn_roads(road_network, allowed)
                    self.assertEqual(plan.roads, (valid,))
                    self.assertEqual(plan.sampler.roads, (valid,))
                    self.assertEqual(plan.sampler.areas, (16,))
                    self.assertEqual(plan.outside((sliver.uid,)).sampler.roads, (valid,))
                    self.assertEqual(plan.outside((valid.uid,)).sampler.roads, ())
                    sliver_only = prepare_spawn_roads(road_network, allowed, ("sliver",))
                    self.assertEqual(sliver_only.roads, ())
                    with self.assertRaisesRegex(RejectionException, "No eligible road area"):
                        sampled_spawn_road(self.simulation, road_network, sliver_only, ("sliver",))
                finally:
                    restore()

    def test_sampleable_small_polygon_remains_eligible_without_area_cutoff(self):
        tiny = road("tiny", box(0, 0, 1e-12, 1e-12))
        road_network = network(tiny)
        plan = prepare_spawn_roads(road_network, self.allowed)
        self.assertEqual(plan.roads, (tiny,))
        self.assertEqual(plan.sampler.areas, (1e-24,))
        point = resolved(self.simulation, road_network, plan).uniformPointInner()
        self.assertTrue(tiny.polygons.covers(Point(point.x, point.y)))


class RoadSpawnTemplateTests(unittest.TestCase):
    def test_preparation_outside_branch_explicit_poses_and_destinations(self):
        root = Path(__file__).resolve().parents[3]
        template = (root / "configs/scenic_config/scenarios/traffic_template.scenic").read_text(encoding="utf-8")
        spawn = template.split("    scenario SpawnCar(", 1)[1].split("    def background_observation_times", 1)[0]
        self.assertIn("prepare_spawn_roads(network, metsrMappedRoad, globalParameters.traffic_origin_roads)", template)
        self.assertIn('globalParameters.get("allow_bubble_spawns", False)', template)
        self.assertIn("at pose[0] @ pose[1], facing pose[3]", spawn)
        self.assertIn("elif not globalParameters.allow_bubble_spawns:", spawn)
        self.assertIn("spawn_region_outside_bubble(simulation(), flow_origin_region, target.bubble)", spawn)
        for region in ("spawn_region", "flow_origin_region"):
            self.assertIn(f"in sampled_spawn_road(simulation(), network, {region}, "
                          "globalParameters.traffic_origin_roads)", spawn)
        self.assertNotIn("prepare_spawn_roads(", spawn)
        self.assertEqual(spawn.count("with demand_destination_roads globalParameters.traffic_destination_roads"), 3)
        explicit = spawn.split("elif not globalParameters.allow_bubble_spawns:", 1)[0]
        self.assertNotIn("sampled_spawn_road(", explicit)

    @needs_scenic
    def test_real_spawn_scenario_keeps_explicit_poses_and_excludes_partial_roads(self):
        import scenic
        from scenic.core.simulators import DummySimulator
        from scenic.core.utils import setSeed
        root = Path(__file__).resolve().parents[3]
        template = (root / "configs/scenic_config/scenarios/traffic_template.scenic").read_text(encoding="utf-8")
        spawn = "    scenario SpawnCar(" + template.split("    scenario SpawnCar(", 1)[1].split(
            "    def background_observation_times", 1)[0]
        source = textwrap.dedent('''
            from scenic_integration.demand import prepare_spawn_roads, sampled_spawn_road, spawn_region_outside_bubble
            network = globalParameters.network
            flow_origin_region = prepare_spawn_roads(network, globalParameters.allowed, globalParameters.traffic_origin_roads)
            param allow_bubble_spawns = globalParameters.get("allow_bubble_spawns", False)
            class NPCCar(Object):
                cosim_background: False
                demand_destination_roads: ()
                bubble: None
            behavior TrafficDriver():
                wait
        ''') + textwrap.dedent(spawn) + textwrap.dedent('''
            scenario Main():
                setup:
                    ego = new NPCCar at 100 @ 100, with name "ego", with bubble globalParameters.bubble
                compose:
                    do SpawnCar(0, 2)
        ''')
        covered = road("covered", box(0, 0, 10, 4))
        outside = road("outside", box(20, 0, 30, 4))
        component = road("bubble", box(0, 0, 2, 4))
        road_network = network(covered, outside, component)
        allowed = PolygonalRegion(polygon=MultiPolygon([covered.polygons.geoms[0], outside.polygons.geoms[0]]))
        params = dict(network=road_network, allowed=allowed, bubble=bubble(component.uid),
                      local_commuter_poses=((100, 110, 0, .2),), attack_target="ego",
                      traffic_origin_roads=("covered", "outside"), traffic_destination_roads=("destination",))
        original_filter = demand.spawn_region_outside_bubble
        for flag in (None, False, True):
            with self.subTest(allow_bubble_spawns=flag):
                calls = []
                def filtered(*args):
                    calls.append(args)
                    return original_filter(*args)
                setSeed(33)
                overrides = {} if flag is None else {"allow_bubble_spawns": flag}
                with patch.object(demand, "spawn_region_outside_bubble", filtered):
                    scenario = scenic.scenarioFromString(source, params={**params, **overrides})
                    scene, _ = scenario.generate(maxIterations=1)
                    run = DummySimulator().simulate(scene, maxSteps=3)
                self.assertIsNotNone(run)
                cars = {obj.name: obj for obj in run.objects if obj.name.startswith("car_")}
                self.assertEqual(set(cars), {"car_0", "car_1"})
                self.assertEqual(tuple(cars["car_0"].position)[:2], (100, 110))
                self.assertAlmostEqual(cars["car_0"].heading, .2)
                self.assertFalse(cars["car_0"].cosim_background)
                self.assertTrue(cars["car_1"].cosim_background)
                point = Point(tuple(cars["car_1"].position)[:2])
                self.assertTrue(allowed.polygons.covers(point))
                if flag is not True:
                    self.assertTrue(outside.polygons.covers(point))
                    self.assertEqual(len(calls), 1)
                else:
                    self.assertEqual(calls, [])
                for car in cars.values():
                    self.assertEqual(tuple(car.demand_destination_roads), ("destination",))

    @unittest.skipUnless(
        (Path(__file__).resolve().parents[3] / "demo/scenic_dashboard/support/experiment_runner.py").is_file(),
        "Scenic dashboard is unavailable",
    )
    def test_runner_retains_other_scoped_hooks(self):
        root = Path(__file__).resolve().parents[3]
        runner = (root / "demo/scenic_dashboard/support/experiment_runner.py").read_text(encoding="utf-8")
        self.assertNotIn("spawn_lookup", runner)
        for name in ("bubble_index", "bubble_mapping", "network_cache", "geometry_cache",
                     "carla_map_cache", "agent_startup", "route_planner_cache",
                     "polygon_sampling", "destination_routing"):
            self.assertIn(f"install_{name}", runner)
            self.assertIn(f"restore_{name}()", runner)


if __name__ == "__main__":
    unittest.main()
