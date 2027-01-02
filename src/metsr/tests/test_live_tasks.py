"""Checks of the learning tasks against a real simulator."""

import unittest
from unittest import mock
import warnings

from metsr.errors import ConfigurationError, SessionClosedError, SimulationError
from metsr.tests.live import LiveCase, running

try:
    import gymnasium
    import numpy as np
except ImportError:
    raise unittest.SkipTest('needs python -m pip install "metsr[rl]"')


def same(first, second):
    """Compare two observations exactly."""
    return first.keys() == second.keys() and all(np.array_equal(first[key], second[key]) for key in first)


def trace(env, seed, actions, options=None):
    """Return everything that a policy sees in an episode, or its first steps."""
    observation, info = env.reset(seed=seed, options=options)
    steps = [(observation, 0.0, info["inputs"])]
    for action in actions:
        observation, reward, terminated, truncated, info = env.step(action)
        steps.append((observation, reward, info["metrics"]))
        if terminated or truncated:
            break
    return steps


class SetupTest(LiveCase):
    def test_failed_setup_stops_the_simulator_and_allows_a_retry(self):
        env = self.make("TrafficSignal-v0")
        failed = []

        def fail(session):
            failed.append(session.handles[0].identifier)
            raise SimulationError("setup failed")

        with mock.patch.object(env, "setup", fail), self.assertRaisesRegex(SimulationError, "setup failed"):
            env.reset(seed=4)
        self.assertFalse(running(failed[0]))
        env.reset(seed=4)
        self.assertEqual(env.step(0)[-1]["time_s"], env.decision_seconds)


class TaskChecks:
    """What every task has to satisfy. Subclasses name the task."""

    task = None
    options = {}

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.env = cls.make(cls.task, **cls.options)

    def actions(self, count, seed=5):
        self.env.action_space.seed(seed)
        return [self.env.action_space.sample() for _ in range(count)]

    def equal_traces(self, first, second):
        self.assertEqual(len(first), len(second))
        for number, (a, b) in enumerate(zip(first, second)):
            self.assertTrue(same(a[0], b[0]), f"observation {number} differs")
            self.assertEqual(a[1:], b[1:], f"step {number}")

    def test_gymnasium_checker(self):
        from gymnasium.utils.env_checker import check_env
        with warnings.catch_warnings(record=True) as found:
            warnings.simplefilter("always")
            check_env(self.env, skip_render_check=True)
        self.assertEqual([str(item.message) for item in found if "gymnasium" in str(item.filename)], [])

    def test_stable_baselines3_checker(self):
        try:
            from stable_baselines3.common.env_checker import check_env
        except ImportError:
            self.skipTest('needs python -m pip install "metsr[sb3]"')
        with warnings.catch_warnings(record=True) as found:
            warnings.simplefilter("always")
            check_env(self.env)
        # MultiInputPolicy flattens a table with one row per taxi by itself.
        self.assertEqual([str(item.message) for item in found if "stable_baselines3" in str(item.filename)
                          and "unconventional shape" not in str(item.message)], [])

    def test_same_seed_and_actions_give_the_same_episode(self):
        actions = self.actions(12)
        first = trace(self.env, 11, actions)
        self.equal_traces(first, trace(self.env, 11, actions))
        other = trace(self.env, 12, actions)
        self.assertNotEqual(first[0][2], other[0][2], "another seed has to change the demand")
        self.env.close()
        type(self).env = fresh = self.make(self.task, **self.options)
        self.equal_traces(first, trace(fresh, 11, actions))

    def test_an_episode_ends_at_the_time_limit(self):
        env = self.env
        _, initial = env.reset(seed=1)  # Fleet setup advances the clock before the first decision.
        ticks = round(env.decision_seconds / env.config.step_size)
        for number, action in enumerate(self.actions(env.max_decisions), 1):
            before = env.session.current_tick
            _, reward, terminated, truncated, info = env.step(action)
            self.assertEqual(env.session.current_tick - before, ticks)
            self.assertEqual(info["ticks"], (before, before + ticks))
            self.assertFalse(terminated)
            self.assertEqual(truncated, number == env.max_decisions)
            self.assertAlmostEqual(reward, sum(env.reward_weights[name] * value for name, value in info["reward_terms"].items()))
        self.assertAlmostEqual(info["time_s"] - initial["time_s"], env.horizon_seconds)
        with self.assertRaises(gymnasium.error.ResetNeeded):
            env.step(action)

    def test_invalid_actions_change_nothing(self):
        env = self.env
        env.reset(seed=1)
        tick = env.session.current_tick
        for action in self.invalid:
            with self.subTest(action=action), self.assertRaises(ConfigurationError):
                env.step(action)
        self.assertEqual(env.session.current_tick, tick)

    def test_a_custom_reward_leaves_the_episode_alone(self):
        actions = self.actions(6)
        plain = trace(self.env, 3, actions)
        self.env.reward_fn = lambda terms, info: 1000.0 + info["decision"]
        try:
            custom = trace(self.env, 3, actions)
        finally:
            self.env.reward_fn = None
        for number, (a, b) in enumerate(zip(plain, custom)):
            self.assertTrue(same(a[0], b[0]))
            self.assertEqual(a[2], b[2])
            self.assertEqual(b[1], 1000.0 + number if number else 0.0)

    def test_closed_environments_refuse_work(self):
        import metsr
        env = metsr.make(self.task, **self.options)
        with self.assertRaises(gymnasium.error.ResetNeeded):
            env.step(self.env.action_space.sample())
        env.close()
        env.close()
        with self.assertRaises(SessionClosedError):
            env.reset()


class DispatchTest(TaskChecks, LiveCase):
    task = "TaxiDispatch-v0"
    options = {"horizon_seconds": 1800}
    invalid = [np.full(6, 7), np.zeros(5, np.int64), np.full(6, -1), np.zeros(6), "go", None]

    def start(self, requests, **options):
        """Begin an episode with known requests: (decision, origin, destination, passengers)."""
        return self.env.reset(seed=0, options={"requests": requests, **options})

    def choose(self, **choices):
        action = np.zeros(6, np.int64)
        for name, choice in choices.items():
            action[int(name[1:])] = choice
        return action

    def test_one_request_from_order_to_arrival(self):
        """A scripted episode whose waiting time, distance and reward are known in advance."""
        env = self.env
        self.start([(0, 0, 3, 2)])
        nearest = int(np.argmin(env.pickup_seconds[:, 0]))
        seconds, meters = env.pickup_seconds[nearest, 0], env.pickup_meters[nearest, 0]
        released, request = env.session.current_tick, env.visible()[0]
        _, _, _, _, info = env.step(self.choose(**{f"t{nearest}": 1}))
        self.assertEqual(info["action"], {"dispatched": [(env.fleet.ids[nearest], request)], "refused": [], "rejected": []})
        self.assertAlmostEqual(info["reward_terms"]["empty_km"], meters / 1000)
        rewards, waited, pickups = [], info["reward_terms"]["waiting_min"], info["reward_terms"]["pickups"]
        while env.ledger.requests[request]["finished"] is None and env.decision < env.max_decisions:
            _, reward, _, _, info = env.step(self.choose())
            rewards.append(reward)
            waited += info["reward_terms"]["waiting_min"]
            pickups += info["reward_terms"]["pickups"]
        item = env.ledger.requests[request]
        wait = (item["picked_up"] - released) * 0.2
        self.assertAlmostEqual(wait, seconds, delta=4)  # The network forecast for an empty street.
        self.assertAlmostEqual(waited, wait / 60)
        self.assertEqual((pickups, item["state"], item["taxi"]), (1, "completed", env.fleet.ids[nearest]))
        # Two blocks between opposite corners of the zones, in both directions.
        driven = (item["finished"] - item["picked_up"]) * 0.2
        self.assertGreater(driven, 900 / 13.89)
        self.assertLess(driven, 200)
        self.assertEqual(rewards[-1], 0.0)  # Nothing is waiting any more.

    def test_a_request_goes_to_one_taxi_only(self):
        env = self.env
        self.start([(0, 0, 3, 1)])
        request, seconds = env.visible()[0], env.pickup_seconds[:, 0]
        _, _, _, _, info = env.step(np.ones(6, np.int64))
        fastest = min(range(6), key=lambda taxi: (seconds[taxi], taxi))
        self.assertEqual(info["action"]["dispatched"], [(env.fleet.ids[fastest], request)])
        self.assertEqual([item["reason"] for item in info["action"]["refused"]], ["another taxi is faster"] * 5)
        self.assertEqual(info["metrics"]["refused_choices"], 5)
        # The simulator refuses a second taxi as well, when the environment is bypassed.
        from metsr.envs.ride_hailing import dispatch
        idle = int(np.flatnonzero(env.fleet.idle())[0])
        accepted, rejected = dispatch(env.session, env.fleet, env.ledger, [(idle, request)])
        self.assertEqual((accepted, len(rejected)), ([], 1))
        self.assertIn("not pending", rejected[0]["reason"])

    def test_expired_requests_leave_and_partial_failures_are_reported(self):
        from metsr.envs.ride_hailing import dispatch
        env = self.env
        env.patience_seconds, before = 60.0, env.patience_seconds
        try:
            self.start([(0, 0, 3, 3), (4, 1, 2, 2)])
            expired = env.visible()[0]
            total = 0
            for _ in range(4):
                _, _, _, _, info = env.step(self.choose())
                total += info["reward_terms"]["abandoned"]
            self.assertEqual(total, 1)
            self.assertEqual(env.ledger.requests[expired]["state"], "abandoned")
            self.assertAlmostEqual((env.ledger.requests[expired]["finished"] - env.ledger.requests[expired]["released"]) * 0.2, 60, delta=5)
            valid = env.visible()
            self.assertEqual(len(valid), 1)
            accepted, rejected = dispatch(env.session, env.fleet, env.ledger, [(0, expired), (1, valid[0]), (1, valid[0])])
            self.assertEqual(accepted, [(1, valid[0])])
            self.assertEqual([item["request"] for item in rejected], [expired, valid[0]])
            env.session.advance(5, env.events)
        finally:
            env.patience_seconds = before

    def test_choices_that_cannot_work_are_refused(self):
        env = self.env
        self.start([(0, 0, 3, 1), (1, 1, 2, 1)])
        _, _, _, _, info = env.step(self.choose(t0=2))
        self.assertEqual([item["reason"] for item in info["action"]["refused"]], ["no such request"])
        env.step(self.choose(t0=1))
        self.assertFalse(env.fleet.idle()[0])
        _, _, _, _, info = env.step(self.choose(t0=1))
        self.assertEqual([item["reason"] for item in info["action"]["refused"]], ["taxi is busy"])

    def test_every_passenger_is_accounted_for(self):
        """The ledger agrees with the simulator's own counters after every decision."""
        env = self.env
        policy = __import__("metsr").get_policy("matching").bind(env)
        observation, _ = env.reset(seed=21)
        for number in range(env.max_decisions):
            action, _ = policy.predict(observation)
            observation, _, _, _, info = env.step(action if number % 5 else self.env.action_space.sample())
            totals, native = env.ledger.totals(), env.session.totals()
            states = ("waiting", "matched", "on_board", "completed", "abandoned", "not_servable")
            self.assertEqual(totals["requests"], sum(totals[name] for name in states))
            self.assertEqual(totals["passengers"], sum(value for name, value in totals.items() if name.endswith("_passengers")))
            self.assertEqual(totals["on_board"] + totals["completed"], native["picked_up"])
            self.assertEqual((totals["completed"], totals["abandoned"]), (native["dropped_off"], native["abandoned"]))
        self.assertGreater(totals["completed"], 20)

    def test_observations_rank_requests_by_pickup_time(self):
        env = self.env
        self.start([(0, 0, 3, 1), (0, 3, 0, 1), (0, 1, 2, 1)])
        observation = env.observe()
        times = observation["pickup_time"]
        self.assertTrue((np.diff(times[:, :3], axis=1) >= 0).all())
        self.assertTrue((times[:, 3:] == 1).all() and (observation["choice_mask"][:, 3:] == 0).all())
        for taxi in range(6):
            for choice in range(3):
                slot = env.choices[taxi, choice]
                self.assertAlmostEqual(times[taxi, choice], min(1, env.pickup_seconds[taxi, slot] / 300), places=5)
                self.assertAlmostEqual(observation["queue_position"][taxi, choice], slot / 6, places=5)
                faster = sum((env.pickup_seconds[other, slot], other) < (env.pickup_seconds[taxi, slot], taxi) for other in range(6))
                self.assertAlmostEqual(observation["faster_taxis"][taxi, choice], faster / 6, places=5)


class RebalancingTest(TaskChecks, LiveCase):
    task = "TaxiRebalancing-v0"
    invalid = [np.full(4, 1.5, np.float32), np.full(4, -1.1, np.float32), np.full(4, np.nan, np.float32),
               np.ones(3, np.float32), None]

    def test_one_hour_has_twelve_decisions_of_1500_ticks(self):
        self.assertEqual((self.env.decision_ticks, self.env.max_decisions, self.env.rounds), (1500, 12, 10))

    def test_hand_calculated_transition(self):
        """One move, one pickup and one abandoned request in five minutes, with every reward term."""
        from metsr.envs.rebalancing import action_for
        env = self.make(self.task, taxis_per_zone=(2, 1, 0, 1), patience_seconds=120)
        # Zones: 0 southwest, 1 southeast, 2 northwest, 3 northeast, 450 m apart along each side.
        observation, _ = env.reset(seed=0, options={"requests": [(0, 1, 0, 2), (0, 2, 1, 1)]})
        self.assertEqual((observation["idle"] * 4).tolist(), [2, 0, 0, 1])  # The taxi in zone 1 got the first request.
        self.assertEqual((observation["waiting"] * 10).round().tolist(), [0, 0, 1, 0])  # Zone 2 has no taxi.
        released = env.session.current_tick
        assigned = next(record for record in env.fleet.records if record["toBoardRequestIds"])
        self.assertEqual(assigned["queuedRoadId"], assigned["destinationRoadId"])
        # Three idle taxis at weights 1:0:0:2 become 1 and 2, so one taxi drives from zone 0 to zone 3.
        observation, reward, _, _, info = env.step(action_for([0.5, 0, 0, 1]))
        self.assertEqual([(item["from"], item["to"]) for item in info["action"]["moved"]], [("southwest", "northeast")])
        self.assertEqual(info["ticks"], (released, released + 1500))
        served, expired = sorted(env.ledger.requests.values(), key=lambda item: item["origin"])
        pickup = (served["picked_up"] - released) * 0.2
        self.assertEqual(served["picked_up"], released + 1)  # Boards on the first admission tick.
        self.assertAlmostEqual((expired["finished"] - released) * 0.2, 120, delta=5)
        terms = {"pickups": 1, "abandoned": 1, "empty_km": 0.9,
                 "waiting_min": (pickup + (expired["finished"] - released) * 0.2) / 60}
        for name, value in terms.items():
            self.assertAlmostEqual(info["reward_terms"][name], value, places=4)
        self.assertAlmostEqual(reward, 1 - 1 - 0.1 * 0.9 - 0.1 * terms["waiting_min"], places=4)
        # The two parked taxis, the one that drove to zone 3, and the one that arrived in zone 0.
        self.assertEqual((observation["idle"] * 4).tolist(), [2, 0, 0, 2])
        self.assertEqual(info["metrics"]["service_rate"], 0.5)

    def test_the_current_split_moves_nothing(self):
        env = self.env
        policy = __import__("metsr").get_policy("no-op").bind(env)
        observation, _ = env.reset(seed=4)
        for _ in range(3):
            observation, _, _, _, info = env.step(policy.predict(observation)[0])
            self.assertEqual((info["action"]["moved"], info["reward_terms"]["empty_km"]), ([], 0))

    def test_a_partly_rejected_move_is_reported(self):
        from metsr.envs.rebalancing import action_for
        env = self.env
        env.reset(seed=0, options={"requests": []})
        taken = env.fleet.ids[0]
        env.session.reposition_taxi([taken], [env.zones.ids[1]])  # Behind the environment's back.
        _, _, _, _, info = env.step(action_for([0, 0, 0, 1]))
        self.assertEqual(info["action"]["targets"], [0, 0, 0, 12])
        self.assertEqual([item["taxi"] for item in info["action"]["rejected"]], [taken])
        self.assertIn("not idle", info["action"]["rejected"][0]["reason"])
        self.assertEqual(len(info["action"]["moved"]), 8)
        # Two taxis from zone 0 drive 0.9 km. Zones 1 and 2 are 0.45 km away and send three each.
        self.assertAlmostEqual(info["reward_terms"]["empty_km"], 2 * 0.9 + 6 * 0.45, places=4)

    def test_zone_ids_need_not_be_consecutive(self):
        """Two of four zones, in reverse order: the ID is never used as a position."""
        from metsr.envs.rebalancing import action_for
        env = self.make(self.task, zones=["northeast", "southeast"], taxis_per_zone=(3, 1))
        observation, _ = env.reset(seed=0, options={"requests": [(0, 1, 0, 1)]})
        self.assertEqual(env.order()["zones"], ["northeast", "southeast"])
        self.assertEqual(env.zones.ids, tuple(env.session.zones[name] for name in ("northeast", "southeast")))
        self.assertGreater(env.zones.ids[0], env.zones.ids[1])
        self.assertEqual((observation["idle"] * 4).tolist(), [3, 0])
        _, _, _, _, info = env.step(action_for([0.5, 1]))
        self.assertEqual({(item["from"], item["to"]) for item in info["action"]["moved"]}, {("northeast", "southeast")})
        self.assertEqual(len(info["action"]["moved"]), 2)
        self.assertEqual(info["metrics"]["served"], 1)


class NewYorkCase(LiveCase):
    """Four neighboring zones in Midtown. The scenario itself has no taxis and no demand."""

    zones = [99, 225, 159, 156]

    def setUp(self):
        import metsr
        super().setUp()
        if not metsr.get_scenario("nyc-rl").available():
            self.skipTest("needs metsr.datasets.download('nyc')")

    def play(self, env, policy, decisions):
        import metsr
        policy = metsr.get_policy(policy).bind(env)
        observation, info = env.reset(seed=1)
        for _ in range(decisions):
            observation, _, _, _, info = env.step(policy.predict(observation)[0])
        return info["metrics"]


class NewYorkDispatchTest(NewYorkCase):
    def test_short_run(self):
        env = self.make("TaxiDispatch-v0", scenario="nyc-rl", zones=self.zones)
        metrics = self.play(env, "matching", 30)
        self.assertGreater(metrics["served"], 5)
        self.assertGreater(metrics["empty_km"], 1)


class NewYorkChargingTest(NewYorkCase):
    """Midtown's stations have Level 2 chargers only."""

    def test_short_run(self):
        from metsr.envs.charging import DC_FAST, LEVEL_2, charger_choice
        env = self.make("EVCharging-v0", scenario="nyc-rl", zones=self.zones, stations=[-225, -98, -159])
        self.assertEqual(env.action_space.nvec.tolist(), [7] * 8)
        env.reset(seed=1, options={"requests": []})
        self.assertEqual(env.capacity[:, DC_FAST].tolist(), [0, 0, 0])
        action = np.zeros(8, np.int64)
        action[0], action[1] = charger_choice(0, LEVEL_2), charger_choice(0, DC_FAST)
        _, _, _, _, info = env.step(action)
        self.assertEqual([item["charger"] for item in info["action"]["sent"]], ["level 2"])
        self.assertEqual([item["reason"] for item in info["action"]["refused"]], ["the station has no such charger"])
        for _ in range(6):
            _, _, _, _, info = env.step(np.zeros(8, np.int64))
        self.assertGreater(info["metrics"]["charged_kwh"], 0.5)
        self.assertGreater(self.play(env, "price-aware", 5)["served"], 3)


class NewYorkRebalancingTest(NewYorkCase):
    def test_short_run_with_a_custom_reward(self):
        import metsr
        env = self.make("TaxiRebalancing-v0", scenario="nyc-rl", zones=self.zones, horizon_seconds=1200,
                        requests_per_hour=120)
        policy = metsr.get_policy("greedy-rebalancing").bind(env)

        def run():
            observation, info = env.reset(seed=1)
            steps = [(observation, 0.0, info["inputs"])]
            for _ in range(env.max_decisions):
                observation, reward, _, _, info = env.step(policy.predict(observation)[0])
                steps.append((observation, reward, info["metrics"]))
            return steps

        plain = run()
        metrics = plain[-1][2]
        self.assertGreater(metrics["served"], 10)
        self.assertEqual(len(env.fleet.ids), 12)
        env.reward_fn = lambda terms, info: -terms["waiting_min"]
        custom = run()
        for a, b in zip(plain, custom):
            self.assertTrue(same(a[0], b[0]))
            self.assertEqual(a[2], b[2])
        self.assertNotEqual([step[1] for step in plain], [step[1] for step in custom])


class ChargingTest(TaskChecks, LiveCase):
    task = "EVCharging-v0"
    options = {"horizon_seconds": 3600}
    invalid = [np.full(8, 5), np.zeros(7, np.int64), np.full(8, -1), np.zeros(8), None]

    def quiet(self, **options):
        """Begin an episode without requests."""
        return self.env.reset(seed=0, options={"requests": [], **options})

    def test_stations_fill_up_and_queue(self):
        """Three taxis share one DC fast charger, one after the other."""
        from metsr.envs.charging import DC_FAST, charger_choice
        env = self.env
        self.quiet()
        station = env.stations[0]
        action = np.zeros(8, np.int64)
        action[:3] = charger_choice(0, DC_FAST)
        _, _, _, _, info = env.step(action)
        self.assertEqual([item["charger"] for item in info["action"]["sent"]], ["DC fast"] * 3)
        most, order, finished = 0, [], {}
        for _ in range(3000):
            env.session.advance(5, env.events)
            record = env.session.query_chargingStation([station])["data"][0]
            self.assertLessEqual(record["chargingLevel3Count"], 1)
            self.assertEqual(record["availableLevel3ChargerCount"], 1 - record["chargingLevel3Count"])
            self.assertEqual(record["chargingLevel2Count"], 0)
            most = max(most, record["level3QueueCount"])
            env.fleet.refresh()
            for taxi in range(3):
                if env.fleet.battery[taxi] >= 0.9 * 12 - 0.2 and taxi not in finished:
                    finished[taxi] = env.session.time
            if len(finished) == 3:
                break
        self.assertEqual(len(finished), 3)
        self.assertGreaterEqual(most, 1)
        gaps = np.diff(sorted(finished.values()))
        # At least the constant part from 60 % to 80 % at 100 kW: 2.4 kWh in 86 s.
        self.assertTrue((gaps >= 80).all(), gaps)

    def test_charging_tapers_and_stops_at_the_target(self):
        from metsr.envs.charging import DC_FAST, LEVEL_2, charger_choice
        env = self.env
        for kind, power in ((DC_FAST, 100.0), (LEVEL_2, 10.0)):
            with self.subTest(power=power):
                self.quiet()
                action = np.zeros(8, np.int64)
                action[0] = charger_choice(0, kind)
                env.apply_action(action)
                levels = []
                for _ in range(5000):
                    env.session.advance(25, env.events)  # Stations work in steps of five seconds.
                    env.fleet.refresh()
                    if env._plugged()[0]:
                        levels.append(env.fleet.battery[0] / 12)
                    elif levels:
                        break
                levels = np.array(levels)
                rates = np.diff(levels) * 12 * 3600 / 5  # kW
                steady = rates[(levels[1:] < 0.8) & (levels[:-1] > levels[0] + 1e-6)]
                self.assertGreater(len(steady), 3)
                taper = rates[(levels[:-1] > 0.82) & (rates > 0)]
                self.assertTrue(np.allclose(steady, power, rtol=0.02), steady[:5])
                self.assertLess(taper.max(), power)
                self.assertTrue((np.diff(taper) <= 1e-6).all(), "the power has to fall above 80 %")
                self.assertAlmostEqual(levels[-1], 0.9, delta=0.01)

    def test_full_batteries_and_busy_taxis_are_refused(self):
        env = self.env
        self.quiet()
        env.fleet.battery[0] = 11.5
        _, _, _, _, info = env.step(np.array([1, 2, 0, 0, 0, 0, 0, 0]))
        self.assertEqual([item["reason"] for item in info["action"]["refused"]], ["battery is at the target level"])
        _, _, _, _, info = env.step(np.array([0, 2, 0, 0, 0, 0, 0, 0]))
        self.assertEqual([item["reason"] for item in info["action"]["refused"]], ["taxi is busy"])

    def test_a_charged_taxi_serves_requests_again(self):
        from metsr.envs.charging import DC_FAST, charger_choice
        env = self.env
        # One request late in the hour, when the only charging taxi is back.
        env.reset(seed=0, options={"requests": [(80, 0, 3, 1)]})
        _, _, _, _, info = env.step(np.full(8, 0) + np.array([charger_choice(0, DC_FAST)] + [0] * 7))
        cost, energy = info["reward_terms"]["charging_cost"], None
        while not env.fleet.idle()[0]:
            _, _, _, _, info = env.step(np.zeros(8, np.int64))
            cost += info["reward_terms"]["charging_cost"]
        energy = info["metrics"]["charged_kwh"]
        self.assertGreater(energy, 3)  # From below 60 % to 90 % of 12 kWh.
        self.assertAlmostEqual(cost, info["metrics"]["charging_cost"])
        self.assertAlmostEqual(cost, energy * 0.5, delta=1e-6)  # Outside the peak, which starts after 20 minutes.
        env.fleet.minimum = None
        env.minimum_soc, before = 0.7, env.minimum_soc  # Only the charged taxi may serve.
        try:
            while env.decision < env.max_decisions:
                _, _, _, _, info = env.step(np.zeros(8, np.int64))
        finally:
            env.minimum_soc = before
        request = next(iter(env.ledger.requests.values()))
        self.assertEqual((request["taxi"], request["state"]), (env.fleet.ids[0], "completed"))

    def test_missing_energy_is_paid_at_the_end_only(self):
        env = self.env
        env.reset(seed=6)
        first = env.fleet.battery.sum()
        for number in range(env.max_decisions):
            _, _, _, _, info = env.step(np.zeros(8, np.int64))
            if number < env.max_decisions - 1:
                self.assertEqual(info["reward_terms"]["missing_kwh"], 0)
        self.assertGreater(first - env.fleet.battery.sum(), 5)
        self.assertAlmostEqual(info["reward_terms"]["missing_kwh"], first - env.fleet.battery.sum())

    def test_other_electric_vehicles_get_charged(self):
        """A private EV and a bus with a low battery are sent to chargers and then continue."""
        env = self.env
        self.quiet()
        session = env.session
        session.generate_trip_between_roads([1, 2], ["E00_01", "E02_01"], ["E33_32", "E33_32"], battery_capacity=50.0,
                                            initial_soc=[0.15, 0.9])
        zones = list(session.zones.values())
        roads = [session.query_zone([zone])["data"][0] for zone in zones[:2]]
        stops = [session.query_route(record["x"], record["y"], record["x"], record["y"])["data"][0]["segmentIds"][0] for record in roads]
        reply = session.add_bus_route("line", zones[:2], stops)
        self.assertEqual(reply["data"][0]["status"], "ok", reply)
        reply = session.add_bus("line", 1, battery_capacity=250.0, initial_soc=0.4)
        self.assertEqual(reply["data"][0]["status"], "ok", reply)
        session.add_bus_run("line", [session.current_tick + 10] * 2)
        sent = {}
        for _ in range(env.max_decisions):
            _, _, _, _, info = env.step(np.zeros(8, np.int64))
            for name, count in info["action"]["others_sent"].items():
                sent[name] = sent.get(name, 0) + count
        self.assertEqual(sent, {"private EVs": 1, "buses": 1})  # Each goes once, and the full EV never.
        # The private EV sits at a 10 kW charger, so it needs a few hours more.
        for _ in range(200):
            env.session.advance(500, env.events)
            private = session.query_vehicle([1], private_veh=True)["data"][0]
            if private["state"] == -1:
                break
        self.assertEqual(private["state"], -1, "the private EV has to finish its trip")
        self.assertGreater(private["battery"], 0.8 * 50)
        self.assertGreater(session.query_bus(session.query_bus()["busIds"])["data"][0]["battery"], 0.8 * 250)


class SignalTest(TaskChecks, LiveCase):
    task = "TrafficSignal-v0"
    options = {"horizon_seconds": 600}
    invalid = [4, -1, 1.5, "north", None]

    def states(self):
        """Return the light of every movement: 0 green, 1 yellow, 2 red."""
        env = self.env
        records = env.session.query_signal(list(env.signals.values()))["data"]
        return {movement: record["state"] for movement, record in zip(env.signals, records)}

    def test_changes_show_yellow_then_all_red(self):
        from metsr.envs.signals import PHASES
        env = self.env
        env.reset(seed=0, options={"arrivals": []})
        env.step(0), env.step(0)
        start = env.session.current_tick
        self.assertEqual(env.controller.request(1), "switched")
        seen = []
        for _ in range(30):
            env.session.tick(1)
            seen.append(self.states())
        old, new = PHASES[0][1], PHASES[1][1]
        # 3 s yellow and 2 s all red are 15 and 10 ticks.
        for number, states in enumerate(seen, 1):
            expected = 1 if number < 15 else 2
            self.assertEqual({states[item] for item in old}, {expected}, f"old phase, tick {number}")
            self.assertEqual({states[item] for item in new}, {2 if number < 25 else 0}, f"new phase, tick {number}")
            self.assertEqual({states[item] for item in states if item not in (*old, *new)}, {2})
        self.assertEqual(env.controller.green_since, start + 25)

    def test_the_minimum_green_is_kept(self):
        env = self.env
        env.reset(seed=0, options={"arrivals": []})
        outcomes = [env.step(action)[4]["action"]["outcome"] for action in (1, 1, 1, 1, 2, 2, 2, 2)]
        # Five-second decisions. The first green has to last 10 s, later ones start 5 s after the switch.
        self.assertEqual(outcomes, ["minimum green", "minimum green", "switched", "held", "minimum green", "switched", "held", "held"])

    def test_one_vehicle_waits_for_its_green(self):
        """The delay of a single vehicle follows from the time of the green light."""
        env = self.env
        arrival = [(0, "N", "through")]
        env.reset(seed=0, options={"arrivals": arrival})
        while env.completed == 0:
            env.step(0)
        self.assertLess(env.delays[0], 1.5)
        env.reset(seed=0, options={"arrivals": arrival, "phase": 2})
        queues = []
        while env.completed == 0:
            _, reward, _, _, info = env.step(2 if env.session.time < 60 else 0)
            queues.append(info["reward_terms"]["queue_veh"])
            self.assertAlmostEqual(reward, -0.1 * queues[-1])
        # At free flow it would pass the stop line after 30 s. The green starts at 65 s.
        self.assertAlmostEqual(env.delays[0], 65 - 30, delta=5)
        # It brakes gently, is slower than 5 km/h from 42 s on and passes the line at 65 s.
        self.assertEqual(max(queues), 1)
        self.assertIn(sum(queues), (4, 5))

    def test_a_queue_leaves_at_the_saturation_rate(self):
        env = self.env
        env.reset(seed=0, options={"arrivals": [(0, "E", "left")] * 10, "phase": 0})
        while env.session.time < 100:
            env.step(0)
        self.assertEqual(env.queue.tolist(), [0, 0, 0, 10, 0, 0, 0, 0])
        env.step(3)
        counts = []
        for _ in range(8):
            env.step(3)
            counts.append(env.queue[3])
        self.assertEqual(counts[-1], 0)
        self.assertTrue((np.diff(counts) <= 0).all())
        while env.decision < env.max_decisions:
            _, _, _, _, info = env.step(3)
        self.assertEqual((info["metrics"]["released"], info["metrics"]["completed"]), (10, 10))

    def test_delay_matches_an_independent_count(self):
        """Vehicle seconds beyond free flow, counted by a second method."""
        env = self.env
        env.reset(seed=8)
        spent = 0.0
        policy = __import__("metsr").get_policy("fixed-time").bind(env)
        policy.reset()
        while env.decision < env.max_decisions:
            _, _, _, _, info = env.step(policy.predict(env.observe())[0])
            spent += len(env.vehicles)
        # Every vehicle in the system at the end of an interval has spent about five seconds in it.
        from metsr.envs.signals import FREE_FLOW_SECONDS
        delays = env.delays + [max(0.0, env.session.time - released - FREE_FLOW_SECONDS[movement[1]])
                               for movement, released in env.vehicles.values()]
        self.assertAlmostEqual(np.mean(delays), info["metrics"]["mean_delay_s"])
        self.assertGreater(spent * 5, sum(delays))


del TaskChecks  # unittest would run the shared checks on their own.

if __name__ == "__main__":
    unittest.main()
