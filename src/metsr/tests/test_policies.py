"""Baselines against solutions that are worked out by hand. Needs no simulator."""

import itertools
from types import SimpleNamespace
import unittest

import numpy as np

import metsr
from metsr.envs.charging import DC_FAST, charger_choice
from metsr.envs.rebalancing import action_for, cheapest_moves, integer_targets, plan_moves
from metsr.envs.signals import GROUPS, PHASES
from metsr.errors import ConfigurationError
from metsr.policies import ModelPolicy, get_policy, list_policies, require_fit

# Four zones on the corners of a square with sides of 1 km: A B over C D.
SQUARE = np.array([[0, 1, 1, 2], [1, 0, 2, 1], [1, 2, 0, 1], [2, 1, 1, 0]], float)
FLEET = 12


def city(distance=SQUARE):
    return SimpleNamespace(zones=SimpleNamespace(distance_km=distance), fleet=SimpleNamespace(ids=range(FLEET)))


def seen(idle, waiting=(0, 0, 0, 0), expected=(0, 0, 0, 0), arriving=(0, 0, 0, 0)):
    """An observation of TaxiRebalancing-v0 in whole taxis and requests."""
    return {"idle": np.float32(np.array(idle) / FLEET), "arriving": np.float32(np.array(arriving) / FLEET),
            "waiting": np.float32(np.array(waiting) / 10), "expected_requests": np.float32(np.array(expected) / 10),
            "time": np.zeros(1, np.float32)}


class RebalancingRulesTest(unittest.TestCase):
    # Six idle taxis sit in A. C and D will need most of them, and one taxi is already on its way to D.
    STOCK = [6, 2, 1, 0]
    STATE = {"waiting": [0, 0, 3, 2], "expected": [1, 1, 2, 2], "arriving": [0, 0, 0, 1]}

    def plan(self, name, idle, distance=SQUARE, **state):
        """Return the target split and the moves, exactly as the task derives them from an action."""
        policy = get_policy(name).bind(city(distance))
        action, _ = policy.predict(seen(idle, **state))
        self.assertEqual((action.dtype, action.shape), (np.float32, (4,)))
        self.assertTrue(((action >= -1) & (action <= 1)).all())
        self.assertTrue(np.array_equal(action, policy.predict(seen(idle, **state))[0]), "the same state gives the same action")
        targets = integer_targets((np.asarray(action, float) + 1) / 2, sum(idle))
        moves = plan_moves(idle, targets, distance)
        self.assertEqual(sum(targets), sum(idle), "no taxi appears or disappears")
        for zone in range(4):
            sent, received = (sum(count for *pair, count in moves if pair[side] == zone) for side in (0, 1))
            self.assertLessEqual(sent, idle[zone])
            self.assertFalse(sent and received, "no zone sends and receives")
        return targets.tolist(), moves

    def length(self, moves, distance=SQUARE):
        return sum(distance[origin, destination] * count for origin, destination, count in moves)

    def test_the_known_solution(self):
        self.assertEqual(self.plan("no-op", self.STOCK, **self.STATE), (self.STOCK, []))
        # Demand A 1, B 1, C 5, D 3 after the arriving taxi. A spares 5 and B spares 1. C lacks 4 and D lacks 3.
        targets, moves = self.plan("min-cost-flow", self.STOCK, **self.STATE)
        self.assertEqual((targets, moves, self.length(moves)), ([1, 1, 5, 2], [(0, 2, 4), (0, 3, 1), (1, 3, 1)], 7))
        # Shares 1:1:5:4 of 9 taxis are 0.8, 0.8, 4.1 and 3.3, so A and B get the two that rounding leaves over.
        targets, moves = self.plan("greedy-rebalancing", self.STOCK, **self.STATE)
        self.assertEqual((targets, moves, self.length(moves)), ([1, 1, 4, 3], [(0, 2, 3), (0, 3, 2), (1, 3, 1)], 8))

    def test_too_little_and_too_much(self):
        for name in ("no-op", "greedy-rebalancing", "min-cost-flow"):
            with self.subTest(name):
                self.assertEqual(self.plan(name, [0, 0, 0, 0], waiting=[9, 0, 0, 0]), ([0, 0, 0, 0], []), "nobody can move")
                self.assertEqual(self.plan(name, [3, 4, 2, 3]), ([3, 4, 2, 3], []), "nothing to do")
        self.assertEqual(self.plan("min-cost-flow", [2, 0, 0, 0], waiting=[0, 9, 9, 9]), ([0, 2, 0, 0], [(0, 1, 2)]),
                         "B and C are equally close, so the earlier zone gets both")
        self.assertEqual(self.plan("greedy-rebalancing", [2, 0, 0, 0], waiting=[0, 9, 9, 9]), ([0, 1, 1, 0], [(0, 1, 1), (0, 2, 1)]))
        self.assertEqual(self.plan("min-cost-flow", [4, 0, 0, 0], waiting=[9, 9, 0, 0]), ([4, 0, 0, 0], []), "a zone keeps what it needs")

    def test_a_zone_without_roads_gets_nothing(self):
        island = SQUARE.copy()
        island[:3, 3] = island[3, :3] = np.inf
        self.assertEqual(self.plan("min-cost-flow", [4, 0, 0, 0], island, waiting=[0, 1, 0, 9]), ([3, 1, 0, 0], [(0, 1, 1)]))
        self.assertEqual(plan_moves([4, 0, 0, 0], [0, 1, 0, 3], island), [(0, 1, 1)])
        self.assertEqual(plan_moves([0, 0, 0, 4], [1, 1, 1, 1], island), [])

    def test_moves_have_the_least_total_distance(self):
        # Taking the closest pair first would strand B with a trip of 100 km.
        trap = np.array([[0, 9, 1, 100, 3], [9, 0, 2, 100, 101], [1, 2, 0, 9, 9], [100, 100, 9, 0, 9], [3, 101, 9, 9, 0]], float)
        self.assertEqual(cheapest_moves([1, 1, 0, 0, 0], [0, 0, 1, 1, 1], trap), [(0, 4, 1), (1, 2, 1)])
        rng = np.random.default_rng(5)
        for _ in range(150):
            distance = rng.integers(1, 9, (4, 4)).astype(float)
            distance[rng.random((4, 4)) < 0.2] = np.inf
            supply, demand = rng.multinomial(rng.integers(0, 5), [0.5, 0.5, 0, 0]), rng.multinomial(rng.integers(0, 5), [0, 0, 0.5, 0.5])
            moves = cheapest_moves(supply, demand, distance)
            taxis, needs = np.repeat(range(4), supply), np.repeat(range(4), demand)
            # Every way to give each taxi one need or none.
            plans = (tuple((distance[taxi, needs[slot]] if slot < len(needs) else 0, slot < len(needs)) for taxi, slot in zip(taxis, order))
                     for order in itertools.permutations(range(len(needs) + len(taxis)), len(taxis)))
            best = min((-sum(used for _, used in plan), sum(cost for cost, _ in plan)) for plan in plans if all(np.isfinite(cost) for cost, _ in plan))
            self.assertEqual((-sum(count for *_, count in moves), self.length(moves, distance)), best)

    def test_whole_taxis(self):
        for shares, total, expected in (([1, 1, 1, 1], 10, [3, 3, 2, 2]), ([0, 0, 0, 0], 5, [2, 1, 1, 1]), ([0.5, 0.25, 0.25, 0], 3, [1, 1, 1, 0]),
                                        ([1, 0, 0, 0], 4, [4, 0, 0, 0]), ([1, 2, 3, 4], 0, [0, 0, 0, 0]), ([np.nan, 1, -3, 0], 2, [0, 2, 0, 0])):
            with self.subTest(shares=shares, total=total):
                self.assertEqual(integer_targets(shares, total).tolist(), expected)
        for split in itertools.product(range(4), repeat=4):  # Every split survives the trip through a float32 action.
            total = sum(split)
            self.assertEqual(integer_targets((np.asarray(action_for(np.array(split) / max(1, total)), float) + 1) / 2, total).tolist(), list(split) if total else [0] * 4)


class DispatchRulesTest(unittest.TestCase):
    def choose(self, name, times, slots=3):
        """Return {taxi: request} for a table of pickup minutes, where None means no route."""
        times = np.array([[np.inf if value is None else value for value in row] for row in times], float)
        order = np.argsort(times, axis=1, kind="stable")
        known = np.isfinite(np.take_along_axis(times, order, axis=1))
        table = {key: np.zeros((len(times), slots), np.float32) for key in ("choice_mask", "pickup_time", "queue_position")}
        table["choice_mask"][:, :times.shape[1]] = known
        table["pickup_time"][:, :times.shape[1]] = np.where(known, np.take_along_axis(times, order, axis=1) / 10, 1)
        table["queue_position"][:, :times.shape[1]] = np.where(known, order / slots, 1)
        action, _ = get_policy(name).predict(table)
        return {taxi: int(order[taxi, choice - 1]) for taxi, choice in enumerate(action) if choice}

    def test_the_known_solution(self):
        times = [[1, 2], [2, 9]]
        self.assertEqual(self.choose("nearest-taxi", times), {0: 0, 1: 1}, "the first request takes the closest taxi, 10 minutes in total")
        self.assertEqual(self.choose("matching", times), {0: 1, 1: 0}, "4 minutes in total")

    def test_more_requests_than_taxis_and_the_reverse(self):
        self.assertEqual(self.choose("nearest-taxi", [[5, 1, 1]]), {0: 0}, "the longest waiting request comes first")
        self.assertEqual(self.choose("matching", [[5, 1, 1]]), {0: 1}, "ties go to the older request")
        for name in ("nearest-taxi", "matching"):
            self.assertEqual(self.choose(name, [[4], [4], [3]]), {2: 0})
            self.assertEqual(self.choose(name, [[4], [4]]), {0: 0}, "ties go to the first taxi")
            self.assertEqual(self.choose(name, [[None, None], [None, 7]]), {1: 1}, "no order without a route")
            self.assertEqual(self.choose(name, np.zeros((2, 0))), {})


class ChargingRulesTest(unittest.TestCase):
    def choose(self, name, soc, idle=None, price=0.4, free=(1, 1, 1, 1), queue=(0, 0, 0, 0), time=((0.1, 0.3),), **options):
        observation = {"soc": np.float32(soc), "idle": np.float32(idle or [1] * len(soc)), "price": np.float32([price / 2, price]),
                       "station_time": np.float32(np.broadcast_to(time, (len(soc), 2))), "free_chargers": np.float32(free), "queue": np.float32(queue)}
        action, _ = get_policy(name, **options).predict(observation)
        return action.tolist()

    def test_who_charges_and_where(self):
        near, far = charger_choice(0, DC_FAST), charger_choice(1, DC_FAST)
        self.assertEqual(self.choose("charge-below", [0.34, 0.36, 0.1, 0.2], idle=[1, 1, 1, 0]), [near, 0, near, 0])
        self.assertEqual(self.choose("charge-below", [0.5], threshold=0.6), [near])
        self.assertEqual(self.choose("charge-spread", [0.3, 0.1, 0.2]), [near, near, far], "the emptiest taxi chooses first")
        self.assertEqual(self.choose("charge-spread", [0.1], free=(1, 0, 1, 1)), [far], "a taken charger")
        self.assertEqual(self.choose("price-aware", [0.55, 0.25, 0.2]), [0, far, near], "0.55 waits: both chargers are planned")
        self.assertEqual(self.choose("price-aware", [0.55, 0.65]), [near, 0], "power is cheap")
        self.assertEqual(self.choose("price-aware", [0.55, 0.26, 0.24], price=1.0), [0, 0, near], "power is expensive")


    def test_doing_nothing(self):
        import gymnasium
        policy = get_policy("no-op").bind(SimpleNamespace(action_space=gymnasium.spaces.MultiDiscrete([5, 5, 5])))
        action, _ = policy.predict({"soc": np.zeros(3)})
        self.assertEqual((action.tolist(), policy.env.action_space.contains(action)), ([0, 0, 0], True))


class SignalRulesTest(unittest.TestCase):
    def bind(self, name, **options):
        policy = get_policy(name, **options).bind(SimpleNamespace(encode_phase=int))
        policy.reset(0)
        return policy

    def state(self, phase=0, exits=(0, 0, 0, 0), approaching=None, **queue):
        rows = {name: np.zeros(8, np.float32) for name in ("queue", "approaching")}
        for name, values in (("queue", queue), ("approaching", approaching or {})):
            for lane, count in values.items():
                rows[name][GROUPS.index((lane[0], lane.endswith("left")))] = count / 60
        return {**rows, "exits": np.float32(exits) / 60, "phase": np.eye(4, dtype=np.float32)[phase]}

    def test_fixed_times(self):
        policy = self.bind("fixed-time", decisions=(2, 1, 1, 1))
        self.assertEqual([policy.predict({})[0] for _ in range(7)], [0, 0, 1, 2, 3, 0, 0])
        policy.reset(1)
        self.assertEqual(policy.predict({})[0], 0, "every episode starts the cycle again")

    def test_queues_and_pressure(self):
        names = [name for name, _ in PHASES]
        longest, pressure = self.bind("longest-queue"), self.bind("max-pressure")
        self.assertEqual(names[longest.predict(self.state(N=3, E=2, W_left=4))[0]], "east-west left")
        self.assertEqual(names[longest.predict(self.state(N=2, S=2, W_left=3))[0]], "north-south through and right", "both directions count")
        self.assertEqual(longest.predict(self.state(phase=2, N=3, E=3))[0], 2, "ties keep the green")
        self.assertEqual(longest.predict(self.state(phase=3))[0], 3)
        # Left turns from the east leave to the south, which is full: 5 - (6 + 6) / 2. Those from the north leave to the east: 4 - 0.
        state = self.state(N_left=4, E_left=5, exits=(6, 0, 6, 0))
        self.assertEqual([names[policy.predict(state)[0]] for policy in (longest, pressure)], ["east-west left", "north-south left"])
        self.assertEqual(names[pressure.predict(self.state(E=1, approaching={"N": 5}))[0]], "north-south through and right")


class CatalogTest(unittest.TestCase):
    def test_a_policy_must_fit_the_task(self):
        require_fit("matching", "TaxiDispatch-v0")
        with self.assertRaisesRegex(ConfigurationError, "'matching' does not fit TrafficSignal-v0. Use one of random, fixed-time"):
            require_fit("matching", "TrafficSignal-v0")
        for task in metsr.list_tasks():
            self.assertLessEqual(set(task.policies), {item.name for item in list_policies(task)})

    def test_names_and_objects(self):
        for wanted, message in (("matchin", "Did you mean matching"), ("zzz", "Available: random"), (5, "not a policy name"), ("gone.zip", "gone.zip")):
            with self.subTest(wanted), self.assertRaisesRegex((ConfigurationError, FileNotFoundError), message):
                get_policy(wanted)
        with self.assertRaisesRegex(ConfigurationError, "already exists"):
            metsr.register_policy("matching", object)

    def test_random_actions_follow_the_seed(self):
        import gymnasium
        policy = get_policy("random").bind(SimpleNamespace(action_space=gymnasium.spaces.MultiDiscrete([50] * 4)))
        runs = []
        for seed in (1, 2, 1):
            policy.reset(seed)
            runs.append([policy.predict({})[0].tolist() for _ in range(3)])
        self.assertEqual(runs[0], runs[2])
        self.assertNotEqual(runs[0], runs[1])

    def test_recurrent_models_keep_and_forget_their_state(self):
        calls = []

        class Model:
            def predict(self, observation, state=None, episode_start=None, deterministic=True):
                calls.append((observation, state, episode_start.tolist(), deterministic))
                return 0, (state or 0) + 1

        policy = ModelPolicy(Model())
        for _ in range(2):
            policy.reset(7)
            state = None
            for step in "ab":
                _, state = policy.predict(step, state=state)
        self.assertEqual(calls, [("a", None, [True], True), ("b", 1, [False], True)] * 2)
        self.assertEqual(policy.name, "Model")


if __name__ == "__main__":
    unittest.main()
