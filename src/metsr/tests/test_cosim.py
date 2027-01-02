"""Lock-step with another simulator, on a fake METS-R and a second simulator in miniature."""

import csv
import json
from unittest import mock

import numpy as np

import metsr
from metsr.clients.METSRClient import METSRClient
from metsr.cosim import CoSimulator, follow
from metsr.errors import CommandRejectedError, ConfigurationError, CoSimulationError
from metsr.panels import Choice, Picture
from metsr.tests.fake_server import METERS_PER_DEGREE, METERS_PER_TICK, FakeSimulator
from metsr.tests.test_dashboard import DashboardCase
from metsr.tests.test_simulation import FakeCase


class Shadow(CoSimulator):
    """Repeats the shared vehicles, ``shift`` meters away. The other options are faults."""

    name = "Shadow"
    telemetry_columns = ("steer",)

    def __init__(self, step_s=0.2, waits=True, shift=(0.0, 0.0), unit=1.0, leftovers=(), same_map=True, moves=1, breaks_at=None):
        self.step_s, self.waits, self.shift, self.unit, self.existing, self.same_map = step_s, waits, shift, unit, list(leftovers), same_map
        self.moves, self.breaks_at = moves, breaks_at
        self.calls, self.time_s, self.missing, self.extra, self.watched = [], 100.0, set(), {}, []
        self.pictures = [Picture("front", "Front camera")]
        self.choices = [Choice("weather", "Weather", ["sun", "rain"], lambda value: self.calls.append(("weather", value)))]

    def start(self, link):
        self.session = link.session
        self.calls.append("start")

    def step(self, move):
        if self.session.current_tick == self.breaks_at:
            raise RuntimeError("time-out of 2000ms while waiting for the simulator")
        self.calls.append(self.session.current_tick)
        self.time_s += self.step_s
        for _ in range(self.moves):
            move()
        self.pictures[0].show(np.full((9, 16, 3), self.session.current_tick % 256, np.uint8))

    def clock(self):
        return {"step_s": self.step_s, "time_s": self.time_s, "waits": self.waits}

    def compare_map(self, network):
        return self.same_map, f"checked {network.name}"

    def locate(self, points):
        return [((x + self.shift[0]) / self.unit, (y + self.shift[1]) / self.unit) for x, y in points]

    def leftovers(self):
        return self.existing

    def actors(self):
        server = self.server
        found = {key: ((server.tick - (server.vehicles if key[1] else server.taxis)[key[0]]["start"]) * METERS_PER_TICK + self.shift[0], self.shift[1])
                 for key in server.shared if key not in self.missing}
        return {**found, **self.extra}

    def watch(self, vehicle):
        self.watched.append(vehicle)

    def telemetry(self, vehicle):
        return {"steer": 0.25}

    def facts(self):
        return [("Shadow steps", len(self.calls))]

    def outcome(self):
        return {"weather": "sun"}

    def restart(self):
        self.calls.append("restart")

    def close(self):
        self.calls.append("close")


class LockStepTest(FakeCase):
    def start(self, shadow=None, vehicles=(1, 2), options={}, **launch):
        shadow = shadow or Shadow()
        servers = self.simulators()
        session = self.launch("four-zone", **launch)
        self.addCleanup(session.close)
        shadow.server = self.server = servers[0]
        for number in vehicles:
            self.server.place(100 * number, number)
            self.server.shared.add((number, True))
        session.attach_cosimulator(shadow, **options)
        return session, shadow

    def test_one_step_per_tick_whoever_advances(self):
        session, shadow = self.start()
        session.tick(3)
        session.advance_seconds(0.4)
        self.assertEqual(shadow.calls, ["start", 0, 1, 2, 3, 4])
        self.assertEqual((session.current_tick, session.cosimulator.steps), (5, 5))
        session.close()
        self.assertEqual(shadow.calls[-1], "close")

    def test_differences_stop_the_run_before_the_first_step(self):
        cases = {"time step: METS-R takes 0.2 s per tick and Shadow 0.05 s": Shadow(step_s=0.05), "has to wait for each step": Shadow(waits=False),
                 "map: checked Grid4x4": Shadow(same_map=False), "coordinates: 2 road points lie 20.00 m apart": Shadow(shift=(0.0, 20.0)),
                 "seems to answer in degrees": Shadow(unit=METERS_PER_DEGREE), r"no leftover vehicles: 2 already in Shadow: bus, van": Shadow(leftovers=["bus", "van"])}
        for message, shadow in cases.items():
            with self.subTest(message), self.assertRaisesRegex(CoSimulationError, message):
                self.start(shadow)
            self.assertEqual(shadow.calls, ["start", "close"])
        _, shadow = self.start(Shadow(same_map=None))
        self.assertEqual({item["name"]: item["ok"] for item in shadow.session.cosimulator.checks},
                         {"time step": True, "one clock": True, "map": None, "coordinates": True, "no leftover vehicles": True})

    def test_a_failed_comparison_also_ends_the_launch(self):
        servers = self.simulators()
        with self.assertRaisesRegex(CoSimulationError, "time step"):
            self.launch("four-zone", cosimulator=Shadow(step_s=0.05))
        self.assertTrue(servers[0].ended or servers[0].handles.stopped)

    def test_a_step_advances_metsr_exactly_once(self):
        for moves, message in ((0, "without advancing METS-R"), (2, "advance METS-R twice")):
            session, _ = self.start(Shadow(moves=moves))
            with self.subTest(moves=moves), self.assertRaisesRegex(CoSimulationError, message):
                session.tick()

    def test_a_simulator_that_stops_answering(self):
        session, shadow = self.start(Shadow(breaks_at=4), record=1)
        with self.assertRaisesRegex(CoSimulationError, "Shadow failed at tick 4: time-out of 2000ms"):
            with session:
                session.tick(10)
        self.assertEqual(shadow.calls[-1], "close")
        manifest = self.manifest(session)
        self.assertEqual((manifest["status"], manifest["ticks"]["last"], manifest["cosimulation"]["steps"]), ("failed", 4, 4))

    def test_positions_and_the_ego_vehicle_are_recorded(self):
        session, shadow = self.start(Shadow(shift=(0.6, 0.8)), record=1, options={"ego": 2})
        session.tick(10)
        session.close()
        with open(session.run_dir / "cosimulation" / "ego.csv", newline="", encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual([int(row["tick"]) for row in rows], [2, 4, 6, 8, 10], "every 0.5 s, in whole ticks")
        for row in rows:
            self.assertEqual((row["vehicle"], float(row["x_m"]), float(row["other_x_m"]), float(row["gap_m"]), row["steer"]),
                             ("private 2", 200 + 2 * int(row["tick"]), 200.6 + 2 * int(row["tick"]), 1.0, "0.25"))
        manifest = self.manifest(session)
        self.assertEqual(manifest["clocks"], {"owner": "METS-R session", "cosimulator_offset_s": 100.0})
        found = manifest["cosimulation"]
        self.assertEqual((found["most_shared_vehicles"], found["unmatched_vehicles"], found["weather"]), (2, 0, "sun"))
        self.assertAlmostEqual(found["largest_distance_m"], 1.0)
        self.assertEqual(shadow.watched, [(2, True)])

    def test_the_ego_vehicle_is_identified_by_number_and_kind(self):
        servers = self.simulators()
        with self.launch("four-zone") as session:
            shadow = Shadow()
            shadow.server = servers[0]
            servers[0].place(100, 7, private=False)
            with self.assertRaisesRegex(CoSimulationError, r"7 is a taxi or bus, not a private vehicle. Use ego=\(7, False\)"):
                session.attach_cosimulator(shadow, ego=7)
            link = session.attach_cosimulator(shadow, ego=(8, True))
            self.assertIn({"name": "ego vehicle", "ok": None, "detail": "private vehicle 8 has not been generated yet"}, link.checks)
            servers[0].place(100, 8), servers[0].place(200, 9)
            servers[0].shared = {(9, True)}
            session.tick(5)
            self.assertIsNone(link.ego, "another vehicle never takes the place of the chosen one")
            servers[0].shared |= {(8, True), (7, False)}
            session.tick(5)
            self.assertEqual((link.ego, set(link.shared)), ((8, True), {(8, True), (9, True), (7, False)}))
            with self.assertRaisesRegex(ConfigurationError, "Shadow already shares the clock"):
                session.attach_cosimulator(Shadow())

    def test_vehicles_that_exist_only_once_are_reported(self):
        session, shadow = self.start(record=1)
        session.tick(4)
        shadow.missing.add((1, True))
        shadow.extra[(9, True)] = (5.0, 5.0)
        session.tick(2)  # A handoff can take one sample.
        self.assertEqual(session.cosimulator.summary()["unmatched_vehicles"], 0)
        session.tick(20)
        session.close()
        events = [json.loads(line) for line in (session.run_dir / "events.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual([(event["vehicle"], event["where"]) for event in events if event["kind"] == "unmatched vehicle"],
                         [("private 1", "only METS-R"), ("private 9", "only Shadow")])

    def test_a_reset_starts_the_other_simulator_again(self):
        session, shadow = self.start(record=1)
        session.tick(4)
        session.reset()
        session.tick(2)
        self.assertEqual(shadow.calls, ["start", 0, 1, 2, 3, "restart", 0, 1])
        self.assertEqual(session.cosimulator.shared, {})
        self.assertAlmostEqual(self.manifest(session)["clocks"]["cosimulator_offset_s"], 100.8)

    def test_a_task_runs_on_the_shared_clock(self):
        """Environments only see the session, so they need no change."""
        shadow, servers = Shadow(), self.simulators()

        class Env(metsr.envs.MetsrEnv):
            reward_weights = {"zero": 1.0}

            def define_spaces(self):
                import gymnasium
                self.observation_space = gymnasium.spaces.Box(0, 1, (1,), np.float32)
                self.action_space = gymnasium.spaces.Discrete(2)

            def apply_action(self, action):
                return None

            def observe(self):
                return np.zeros(1, np.float32)

            def reward_terms(self):
                return {"zero": 0.0}
        shadow.server = mock.Mock(tick=0, shared=set())
        env = Env("four-zone", decision_seconds=2.0, horizon_seconds=6.0, output_dir=self.folder, launch_options={"cosimulator": shadow})
        self.addCleanup(env.close)
        env.reset(seed=0)
        env.step(0)
        self.assertEqual(shadow.calls[-10:], list(range(servers[0].tick - 10, servers[0].tick)))


class FollowTest(FakeCase):
    """Another program, like Scenic, keeps the clock."""

    def client(self):
        server = FakeSimulator()
        self.addCleanup(server.close)
        client = METSRClient("127.0.0.1", server.port, max_connection_wait=10)
        self.addCleanup(client.close)
        return server, client

    def test_the_program_keeps_the_clock_and_the_session_records(self):
        server, client = self.client()
        server.place(100, 1)
        server.shared.add((1, True))
        shadow = Shadow()
        shadow.server = server
        original = client.tick
        session = follow(client, "Loop", config="four-zone", output_dir=self.folder, record=1, adapter=shadow)
        seen = []
        session.schedule.every(seen.append, ticks=3)
        for _ in range(12):
            client.tick()
        self.assertEqual((session.current_tick, seen, [row["tick"] for row in session.recorder.rows]), (12, [3, 6, 9, 12], [0, 5, 10]))
        with self.assertRaisesRegex(CoSimulationError, "Loop keeps the clock of this session"):
            session.tick()
        client.reset()
        client.tick(5)
        self.assertEqual((session.epoch, session.recorder.rows[-1]["epoch"], session.recorder.rows[-1]["tick"]), (1, 1, 5))
        session.close()
        self.assertEqual(client.tick, original)
        client.tick()
        self.assertEqual((server.tick, server.ended), (6, False))
        manifest = json.loads((session.run_dir / "run.json").read_text(encoding="utf-8"))
        self.assertEqual((manifest["status"], manifest["attached"], manifest["clocks"]["owner"], manifest["cosimulation"]["steps"]), ("completed", True, "Loop", 17))
        self.assertEqual((manifest["cosimulation"]["name"], manifest["cosimulation"]["clock_owner"]), ("Shadow", "Loop"))

    def test_the_session_ends_with_the_client_of_the_program(self):
        server, client = self.client()
        session = follow(client, step_size=0.2)
        client.tick(2)
        client.close()
        self.assertTrue(session.closed)
        self.assertFalse(server.ended)

    def test_what_follow_needs_to_know(self):
        _, client = self.client()
        with self.assertRaisesRegex(ConfigurationError, "config= or step_size="):
            follow(client)
        with self.assertRaisesRegex(ConfigurationError, "config= to record"):
            follow(client, step_size=0.2, record=1)


class PanelTest(DashboardCase):
    """The page shows an extension without knowing it."""

    def test_facts_pictures_and_choices(self):
        page, shadow, servers = self.page, Shadow(), self.simulators()
        session = self.launch("four-zone", dashboard=self.dashboard)
        self.addCleanup(session.close)
        shadow.server = servers[0]
        servers[0].place(100, 1), servers[0].place(200, 2)
        servers[0].shared = {(1, True), (2, True)}
        session.attach_cosimulator(shadow)
        key = next(iter(self.dashboard.monitors))
        page.poll(key, "cosimulation")
        session.tick(10)
        panel = page.wait(key, lambda run: ["Shadow steps", 11] in run["panels"][0]["facts"], "cosimulation")["panels"][0]
        facts = dict(map(tuple, panel["facts"]))
        self.assertEqual((panel["title"], facts["Shared vehicles"], facts["Ego vehicle"], facts["Shadow steps"], facts["Check of the time step"]),
                         ("Shadow", 2, "private 1", 11, "passed: METS-R takes 0.2 s per tick and Shadow 0.2 s per step"))
        self.assertEqual(panel["pictures"], [{"name": "front", "label": "Front camera", "version": 10}])
        status, picture, headers = page.request(f"/api/runs/{key}/panels/cosimulation/front.jpg?version=10")
        self.assertEqual((status, picture[:2], headers["Content-Type"]), (200, b"\xff\xd8", "image/jpeg"))
        self.assertEqual(page.request(f"/api/runs/{key}/panels/cosimulation/rear.jpg")[0], 404)
        choose = {"run_id": session.run_id, "choice": "ego", "value": "private 2"}
        page.json(f"/api/runs/{key}/panels/cosimulation", choose)
        page.json(f"/api/runs/{key}/panels/cosimulation", {**choose, "choice": "weather", "value": "rain"})
        session.tick(10)  # Applied at the page's next interval, and visible in the sample after it.
        self.assertEqual((session.cosimulator.ego, shadow.calls.count(("weather", "rain"))), ((2, True), 1))
        for change, message in (({"value": "private 5"}, "not available any more"), ({"choice": "color"}, "no control named"), ({"run_id": "old"}, "names another run")):
            with self.subTest(message), self.assertRaisesRegex(CommandRejectedError, message):
                self.dashboard.monitors[key].choose("cosimulation", **{**choose, **change})
        session.control.interactive = False
        with self.assertRaisesRegex(CommandRejectedError, "read-only"):
            self.dashboard.monitors[key].choose("cosimulation", **choose)
