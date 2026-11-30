"""Scalable stop-actor/sign matching, exercised without CARLA or Scenic.

Run with: python -m unittest discover -s configs/scenic_config/tests -p test_stop_sign_matching.py
"""
import itertools
import math
from pathlib import Path
import random
import subprocess
import sys
from types import SimpleNamespace
import unittest


ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from scenic_integration.stop_sign.targets import _match_stop_actors_to_signs, discover_stop_signs


def location(x, y=0.0, z=0.0):
    return SimpleNamespace(x=x, y=y, z=z)


def sign(identifier, x, y=0.0, z=2.0):
    return SimpleNamespace(id=identifier, name="BP_Stop", bounding_box=SimpleNamespace(
        location=location(x, y, z), extent=location(.65, .05, .65)))


def assignment(matches):
    return tuple(sorted((actor_id, record[1]) for actor_id, record in matches.items()))


def exhaustive_optimum(routes, visuals, cutoff):
    """Independent tiny-instance oracle; enumerate unmatched and unused-sign choices."""
    actor_ids = sorted(routes)
    best = None

    def visit(index, used, pairs, costs):
        nonlocal best
        if index == len(actor_ids):
            candidate = (-len(pairs), math.fsum(costs), tuple(pairs))
            if best is None or candidate < best:
                best = candidate
            return
        visit(index + 1, used, pairs, costs)
        actor_id = actor_ids[index]
        route = routes[actor_id]
        for visual_index, visual in enumerate(visuals):
            if visual_index in used:
                continue
            point = visual.bounding_box.location
            distance = math.hypot(route.x - point.x, route.y - point.y)
            if distance <= cutoff:
                visit(index + 1, used | {visual_index}, pairs + [(actor_id, str(visual.id))],
                      costs + [distance])

    visit(0, set(), [], [])
    return best


class StopSignMatchingTests(unittest.TestCase):
    def test_maximum_cardinality_requires_reassigning_the_first_actor(self):
        routes = {"actor_a": location(0), "actor_b": location(2)}
        visuals = [sign("visual_a", 1), sign("visual_b", -1)]
        matches = _match_stop_actors_to_signs(routes, visuals, maximum_distance_m=1.5)
        self.assertEqual(assignment(matches), (("actor_a", "visual_b"), ("actor_b", "visual_a")))

    def test_minimum_total_cost_can_require_a_longer_first_match(self):
        routes = {"actor_a": location(0), "actor_b": location(4)}
        visuals = [sign("visual_a", 1), sign("visual_b", -2)]
        matches = _match_stop_actors_to_signs(routes, visuals, maximum_distance_m=6)
        self.assertEqual(assignment(matches), (("actor_a", "visual_b"), ("actor_b", "visual_a")))
        self.assertEqual(sum(record[0] for record in matches.values()), 5)
        self.assertIs(matches["actor_a"][2], visuals[1])
        self.assertIs(matches["actor_a"][3], visuals[1].bounding_box.location)

    def test_ties_are_lexicographic_and_independent_of_input_order(self):
        for actor_ids, visual_ids, expected in (
            (["actor_2", "actor_10", "actor_1"], ["visual_b", "visual_a"],
             (("actor_1", "visual_a"), ("actor_10", "visual_b"))),
            (["actor_b", "actor_a"], ["visual_c", "visual_b", "visual_a"],
             (("actor_a", "visual_a"), ("actor_b", "visual_b"))),
        ):
            for actors in itertools.permutations(actor_ids):
                for visuals in itertools.permutations(visual_ids):
                    with self.subTest(actors=actors, visuals=visuals):
                        result = _match_stop_actors_to_signs(
                            {identifier: location(0) for identifier in actors},
                            [sign(identifier, 0) for identifier in visuals])
                        self.assertEqual(assignment(result), expected)

    def test_cutoff_is_inclusive_and_uses_horizontal_distance(self):
        routes = {"actor": location(0, 0, 100)}
        boundary = sign("boundary", 9, 12, -100)
        matches = _match_stop_actors_to_signs(routes, [boundary], maximum_distance_m=15)
        self.assertEqual(assignment(matches), (("actor", "boundary"),))
        self.assertEqual(matches["actor"][0], 15)
        self.assertEqual(_match_stop_actors_to_signs(routes, [boundary], maximum_distance_m=14.99), {})

    def test_empty_unpositioned_and_distant_inputs_have_no_matches(self):
        for routes, visuals in (
            ({}, []), ({"actor": location(0)}, []), ({}, [sign("visual", 0)]),
            ({"actor": location(0)}, [sign("distant", 100)]),
            ({"actor": location(0)}, [SimpleNamespace(id="missing-position")]),
        ):
            with self.subTest(routes=routes, visuals=visuals):
                self.assertEqual(_match_stop_actors_to_signs(routes, visuals), {})

    def test_small_random_fixtures_match_exhaustive_cardinality_and_cost(self):
        generator = random.Random(411)
        for fixture in range(80):
            routes = {f"actor_{index}": location(generator.randrange(12), generator.randrange(12))
                      for index in range(generator.randrange(1, 6))}
            visuals = [sign(f"visual_{index}", generator.randrange(12), generator.randrange(12))
                       for index in range(generator.randrange(0, 6))]
            cutoff = generator.choice((2.0, 5.0, 20.0))
            expected = exhaustive_optimum(routes, visuals, cutoff)
            with self.subTest(fixture=fixture, cutoff=cutoff):
                actual = _match_stop_actors_to_signs(routes, visuals, maximum_distance_m=cutoff)
                self.assertEqual(len(actual), -expected[0])
                self.assertAlmostEqual(math.fsum(record[0] for record in actual.values()), expected[1], places=10)
                self.assertEqual(len({record[1] for record in actual.values()}), len(actual))

    def test_one_thousand_independent_signs_complete_in_a_bounded_child_process(self):
        # A child timeout bounds a regression to the old exponential state table.
        script = """
from types import SimpleNamespace as NS
from scenic_integration.stop_sign.targets import _match_stop_actors_to_signs
routes = {f'actor_{i:04d}': NS(x=i * 100., y=0., z=0.) for i in range(1000)}
visuals = [NS(id=f'visual_{i:04d}', bounding_box=NS(location=NS(x=i * 100. + 1., y=0., z=2.)))
           for i in range(1000)]
updates = []
matches = _match_stop_actors_to_signs(routes, visuals, progress=updates.append)
assert len(matches) == 1000, len(matches)
assert all(matches[f'actor_{i:04d}'][1] == f'visual_{i:04d}' for i in range(1000))
assert updates, 'Matching must report progress for cancellation and startup status'
print('1000 correct matches')
"""
        completed = subprocess.run([sys.executable, "-c", script], cwd=ROOT, capture_output=True,
                                   text=True, timeout=10, check=True)
        self.assertEqual(completed.stdout.strip(), "1000 correct matches")

    def test_matcher_and_discovery_propagate_progress_cancellation(self):
        class Cancelled(Exception):
            pass

        updates = []

        def cancel(message):
            self.assertIsInstance(message, str)
            updates.append(message)
            if message.startswith("Matching stop-sign group"):
                raise Cancelled("User cancelled stop-sign discovery")

        with self.assertRaisesRegex(Cancelled, "User cancelled"):
            _match_stop_actors_to_signs({"actor": location(0)}, [sign("visual", 1)], progress=cancel)
        world = SimpleNamespace(
            get_actors=lambda: SimpleNamespace(filter=lambda pattern: [
                SimpleNamespace(id="actor", get_location=lambda: location(0))]),
            get_environment_objects=lambda label: [sign("visual", 1)],
            get_map=lambda: SimpleNamespace(get_waypoint=lambda *args, **kwargs: None),
        )
        carla = SimpleNamespace(CityObjectLabel=SimpleNamespace(TrafficSigns=1))
        with self.assertRaisesRegex(Cancelled, "User cancelled"):
            discover_stop_signs(world, carla, progress=cancel)
        self.assertGreater(len(updates), 2)


if __name__ == "__main__":
    unittest.main()
