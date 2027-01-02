"""Sessions, their clock and their failures, tested against a fake simulator."""

import _thread
import csv
import json
from pathlib import Path
import random
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

import metsr
from metsr import ports, simulation, state
from metsr.errors import (
    CommandRejectedError, ConfigurationError, IncompleteSnapshotError, LaunchError, ScheduleError, SessionClosedError,
    SimulationError, SimulationTimeout,
)
from metsr.scheduler import DECISION, RADIO, Schedule
from metsr.tests.fake_server import METERS_PER_DEGREE, FakeSimulator, fake_simulators, recorded


class FakeCase(unittest.TestCase):
    """Launches sessions on fake servers and checks that each one is stopped."""

    faults = {}

    def setUp(self):
        folder = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(folder.cleanup)
        # Windows may give us a short temp path while map and dataset inputs use full paths.
        self.folder = Path(folder.name).resolve()
        home = mock.patch.dict("os.environ", METSR_HOME=str(self.folder / "home"))  # Keeps maps and data of the user out of it.
        home.start()
        self.addCleanup(home.stop)

    def simulators(self, **faults):
        context = fake_simulators(**faults)
        started = context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)
        return started

    def launch(self, config="four-zone", **options):
        return metsr.launch(config, output_dir=self.folder, **{"seed": 1, **options})

    def manifest(self, session):
        return json.loads((session.run_dir / "run.json").read_text(encoding="utf-8"))


class ImageTest(unittest.TestCase):
    def test_recording_uses_the_launched_repository_or_the_local_id(self):
        from metsr.recording import image_digest

        handle = mock.Mock(image="localhost:5000/sim:local", docker_executable="docker", docker_cli_args=[])
        with mock.patch("metsr.recording.subprocess.run") as inspect:
            inspect.return_value.returncode = 0
            inspect.return_value.stdout = "other@sha256:abc\nlocalhost:5000/sim@sha256:abc\nsha256:def\n"
            self.assertEqual(image_digest(handle), "localhost:5000/sim@sha256:abc")
            inspect.return_value.stdout = "sha256:def\n"
            self.assertEqual(image_digest(handle), "sha256:def")


class OwnershipTest(FakeCase):
    def test_context_manager_stops_the_server_once(self):
        started = self.simulators()
        with self.launch() as session:
            self.assertEqual(session.tick(5), 5)
            self.assertTrue(session.owns_server)
            self.assertEqual({item["kind"] for item in session.resources()}, {"socket", "fake", "run directory"})
        session.close()
        self.assertEqual(started[0].handles.stopped, 1)
        self.assertTrue(started[0].ended, "the simulator was not asked to finish")
        record = self.manifest(session)
        self.assertEqual((record["status"], record["ticks"]["last"], record["seeds"]["simulator"]), ("completed", 5, 1))
        for call in (session.tick, session.snapshot, session.reset, session.query_zone):
            with self.subTest(call=getattr(call, "__name__", call)), self.assertRaises(SessionClosedError):
                call()

    def test_an_exception_is_recorded_and_passed_on(self):
        started = self.simulators()
        with self.assertRaisesRegex(ZeroDivisionError, "division"):
            with self.launch() as session:
                session.tick(3)
                1 / 0
        record = self.manifest(session)
        self.assertEqual((record["status"], record["ticks"]["last"]), ("failed", 3))
        self.assertIn("ZeroDivisionError", record["error"])
        self.assertEqual(started[0].handles.stopped, 1)

    def test_a_failure_after_the_start_rolls_back(self):
        started = self.simulators(unknown=("addZone",))
        with self.assertRaisesRegex(ConfigurationError, "at least two zones"):
            self.launch("intersection", traffic={"taxis": 2})
        self.assertEqual(started, [], "a mistake in the settings was found too late")
        with self.assertRaisesRegex(LaunchError, "refused addZone: Unknown message type"):
            self.launch("four-zone")
        self.assertEqual(started[0].handles.stopped, 1)
        record = json.loads(next(self.folder.glob("*/run.json")).read_text(encoding="utf-8"))
        self.assertEqual(record["status"], "failed")

    def test_two_sessions_never_share_a_run_directory_or_port(self):
        self.simulators()
        with self.launch() as first, self.launch() as second:
            self.assertNotEqual(first.run_dir, second.run_dir)
            self.assertNotEqual(first.client.port, second.client.port)
            first.tick(4)
            self.assertEqual((first.current_tick, second.current_tick), (4, 0))

    def test_a_used_port_is_refused_before_anything_starts(self):
        started = self.simulators()
        with socket.create_server(("127.0.0.1", 0)) as taken:
            with self.assertRaisesRegex(LaunchError, "already in use"):
                self.launch(port=taken.getsockname()[1])
        self.assertEqual((started, list(self.folder.iterdir())), ([], []))

    def test_an_attached_session_leaves_the_server_running(self):
        with FakeSimulator() as server:
            for tick, ticks in ((0, 3), (3, 2)):
                with metsr.connect(port=server.port, step_size=0.2) as session:
                    self.assertEqual((session.current_tick, session.owns_server), (tick, False))
                    session.tick(ticks)
                    with self.assertRaisesRegex(ConfigurationError, "metsr.launch"):
                        session.reset(seed=9)
                    with self.assertRaisesRegex(SimulationError, "metsr.launch"):
                        session.save()
            self.assertEqual((server.tick, server.ended), (5, False))
            with metsr.connect(port=server.port) as session:
                self.assertRaisesRegex(ConfigurationError, "length of a tick", lambda: session.time)
                session.terminate()
            self.assertTrue(server.ended)

    def test_a_server_accepts_one_client(self):
        with FakeSimulator() as server, metsr.connect(port=server.port, step_size=0.2):
            with self.assertRaisesRegex(SimulationError, "one connection"):
                metsr.connect(port=server.port, connect_timeout=2)

    def test_no_server(self):
        with socket.create_server(("127.0.0.1", 0)) as probe:
            port = probe.getsockname()[1]
        with self.assertRaisesRegex(SimulationError, f"No METS-R simulator answered at localhost:{port}"):
            metsr.connect(port=port, connect_timeout=0.5)


class PortTest(unittest.TestCase):
    def test_no_outgoing_connection_can_take_a_chosen_port(self):
        choices = []
        for _ in range(2):
            random.seed(1)  # Scripts with the same seed must not choose alike.
            choices.append(ports.free_ports(40))
        self.assertEqual([len(set(choice)) for choice in choices], [40, 40])
        self.assertNotEqual(*choices)
        self.assertLess(max(max(choice) for choice in choices), 32768)
        with socket.create_server(("0.0.0.0", ports.free_port())):
            pass

    def test_programs_that_start_together_never_choose_the_same_port(self):
        """Each asks before the server of the other one has opened its port."""
        code = "import sys\nfrom metsr import ports\nports._random.seed(5)\nprint(ports.free_port(), *ports.free_ports(3), flush=True)\nsys.stdin.read()"

        def start():
            program = subprocess.Popen([sys.executable, "-c", code], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            self.addCleanup(program.communicate)
            return program, set(program.stdout.readline().split())
        (first, chosen), (_, others) = start(), start()
        self.assertEqual((len(chosen), len(others), chosen & others), (4, 4, set()))
        first.kill()
        first.wait()
        self.assertEqual(start()[1] & chosen, chosen, "a program that ends gives its ports back")

    def test_reservations_do_not_pile_up(self):
        ports.free_ports(3)
        self.assertGreaterEqual(len(ports._reserved), 3)
        with mock.patch.object(ports, "_RESERVED_S", 0.0):
            chosen = ports.free_ports(2)
        self.assertEqual(sorted(ports._reserved), sorted(chosen))

    def test_ports_with_a_server_are_left_out(self):
        for address in ("127.0.0.1", "0.0.0.0"):
            with self.subTest(address), socket.create_server((address, 0)) as busy:
                port = busy.getsockname()[1]
                with mock.patch.object(ports, "_RANGE", range(port, port + 1)):
                    with self.assertRaisesRegex(LaunchError, f"Could not find 1 free ports from {port} to {port}"):
                        ports.free_ports(1)
                with self.assertRaisesRegex(LaunchError, f"Port {port} is already in use"):
                    ports.free_port(port)


class FaultTest(FakeCase):
    def test_a_late_simulator_is_awaited(self):
        self.simulators(ready_after_s=1.0)
        with self.launch() as session:
            self.assertEqual(session.tick(), 1)

    def test_a_simulator_that_never_gets_ready_is_stopped(self):
        started = self.simulators(ready_after_s=4.0)
        with self.assertRaisesRegex(LaunchError, "did not start(.|\n)*Logs are in"):
            self.launch(startup_timeout=0.5)
        self.assertEqual(started[0].handles.stopped, 1)

    def test_a_folder_that_docker_cannot_read_is_explained(self):
        failure = RuntimeError("java.io.FileNotFoundException: data/Data.properties (Input/output error)")
        with mock.patch("metsr.simulation._start_server", side_effect=failure):
            with self.assertRaisesRegex(LaunchError, r"more than 16 levels below the drive, and this one is at level \d+. Choose a shorter output_dir"):
                metsr.launch("four-zone", output_dir=self.folder.joinpath(*"abcdefghijklmnop"))
            with self.assertRaisesRegex(LaunchError, "did not start: java.io.FileNotFoundException"):
                metsr.launch("four-zone", output_dir=self.folder)

    def test_a_malformed_reply_fails_the_request(self):
        started = self.simulators()
        with self.assertRaises(SimulationError), self.launch() as session:
            started[0].malformed = 1
            session.query_zone()
        self.assertEqual(self.manifest(session)["status"], "failed")

    def test_a_missing_reply_times_out(self):
        started = self.simulators()
        with self.launch(timeout=0.3) as session:
            started[0].lost = 99
            with self.assertRaisesRegex(SimulationTimeout, "zone"):
                session.query_zone()
            started[0].lost = 0

    def test_one_missing_reply_is_asked_for_again(self):
        started = self.simulators()
        with self.launch(timeout=0.5) as session:
            started[0].lost = 1
            self.assertEqual(session.query_zone()["zoneIds"], [1, 2, 3, 4])

    def test_a_stopped_clock_times_out(self):
        started = self.simulators(freeze_at_tick=7)
        with self.launch(timeout=0.5) as session:
            session.tick(5)
            with self.assertRaisesRegex(SimulationTimeout, "no tick progress"):
                session.tick(5)
        self.assertEqual(started[0].handles.stopped, 1)

    def test_a_lost_connection_ends_the_run(self):
        started = self.simulators(close_at_tick=8)
        with self.assertRaises(SimulationError), self.launch() as session:
            session.tick(10)
        record = self.manifest(session)
        self.assertEqual((record["status"], record["ticks"]["last"]), ("failed", 0))
        self.assertEqual(started[0].handles.stopped, 1)

    def test_a_second_client_that_moves_the_clock_is_noticed(self):
        started = self.simulators()
        with self.assertRaisesRegex(SimulationError, "Another client"), self.launch() as session:
            session.tick(2)
            started[0].tick = 50
            session.tick(2)


class ResetTest(FakeCase):
    def test_reset_starts_a_new_epoch_with_the_same_zones(self):
        started = self.simulators()
        with self.launch(record=1.0) as session:
            seen, zones = [], dict(session.zones)
            session.on_reset(lambda current: seen.append((current.epoch, current.current_tick)))
            session.tick(7)
            session.reset()
            session.tick(5)
            self.assertEqual((session.epoch, session.current_tick, session.zones, seen), (1, 5, zones, [(1, 0)]))
        self.assertEqual(len(started), 1, "the same seed needs no new process")
        rows = (session.run_dir / "metrics.csv").read_text(encoding="utf-8").splitlines()
        self.assertEqual([row.split(",")[:2] for row in rows[1:]], [["0", "0"], ["0", "5"], ["1", "0"], ["1", "5"]])

    def test_another_seed_relaunches(self):
        started = self.simulators()
        with self.launch() as session:
            session.tick(3)
            first = session.run_dir
            session.reset(seed=2)
            self.assertEqual((len(started), started[0].handles.stopped, session.config.seed), (2, 1, 2))
            self.assertNotEqual(first, session.run_dir)
            self.assertEqual(json.loads((first / "run.json").read_text(encoding="utf-8"))["status"], "completed")
            self.assertEqual(session.tick(), 1)

    def test_a_failed_relaunch_keeps_the_current_run(self):
        self.simulators()
        with self.launch(startup_timeout=0.5) as session:
            session.tick(3)
            run_dir = session.run_dir
            with fake_simulators(ready_after_s=4.0) as replacement:
                with self.assertRaisesRegex(LaunchError, "current run continues"):
                    session.reset(seed=2)
            self.assertEqual(replacement[0].handles.stopped, 1)
            self.assertEqual((session.run_dir, session.config.seed, session.tick()), (run_dir, 1, 4))

    def test_saved_states(self):
        self.simulators()
        with self.launch() as session:
            session.tick(4)
            self.assertEqual(session.save("morning"), "morning")
            session.tick(6)
            session.load("morning")
            self.assertEqual((session.current_tick, session.epoch), (4, 1))
            for name in ("evening", "../escape"):
                with self.subTest(name=name), self.assertRaises(ConfigurationError):
                    session.load(name)
            with self.assertRaisesRegex(ConfigurationError, "letters"):
                session.save("../escape")


class SnapshotTest(FakeCase):
    def test_coordinates_follow_the_requested_system(self):
        self.simulators()
        with self.launch() as session:
            session.generate_trip_between_roads([7], ["E00_01"], ["E33_32"])
            session.tick(10)
            degrees, meters = session.snapshot(), session.snapshot("network")
        self.assertEqual((degrees.coordinates, meters.coordinates), ("wgs84", "network"))
        self.assertAlmostEqual(meters.records[0]["x"], 20)
        self.assertAlmostEqual(degrees.records[0]["x"] * METERS_PER_DEGREE, 20)
        self.assertEqual((list(degrees.vehicles), degrees.tick, degrees.time), ([(True, 7)], 10, 2.0))
        with self.assertRaisesRegex(ValueError, "coordinates"):
            session._snapshots.get("utm")

    def test_consumers_of_one_tick_share_a_query(self):
        self.simulators()
        with self.launch() as session:
            self.assertIs(session.snapshot(), session.snapshot())
            self.assertEqual(session.stats["fleet_queries"], 1)
            session.snapshot("network")
            session.tick()
            session.snapshot()
            session.reset()
            session.snapshot()
            self.assertEqual(session.stats["fleet_queries"], 4)

    def test_no_vehicles_and_a_failed_query_differ(self):
        started = self.simulators()
        with self.launch(timeout=0.2) as session:
            self.assertEqual((session.snapshot().vehicles, session.snapshot().mean_speed), ({}, None))
            session.tick()
            started[0]._driving = lambda private=True: [99] * private  # On the road, but without a record.
            with self.assertRaisesRegex(IncompleteSnapshotError, "tick 1"):
                session.snapshot()
            started[0].lost = 99
            with self.assertRaises(SimulationTimeout):
                session.snapshot()
            started[0].lost = 0

    def test_private_and_public_vehicles_can_share_a_number(self):
        records = [{"private_veh": private, "vehicleId": 3, "speed": speed} for private, speed in ((True, 4.0), (False, 8.0))]
        frame = state.Snapshot(0, 1, 0.2, "wgs84", {(item["private_veh"], item["vehicleId"]): item for item in records})
        self.assertEqual((len(frame.records), frame.mean_speed), (2, 6.0))

    def test_waiting_requests_follow_the_queue_between_zone_refreshes(self):
        started = self.simulators()
        with self.launch(record=1) as session:
            session.tick()
            self.assertEqual(session.totals()["waiting_requests"], 0)
            # Five parties across two zones, including a bus request and parties
            # of more than one passenger. The zone aggregates still report zero.
            pending = started[0].pending_requests
            pending.extend({"requestId": i, "zoneId": 1 + i % 2, "passengerCount": 2,
                            "busRoute": 3 if i == 0 else -1, "status": "ok"} for i in range(5))
            self.assertEqual(session.totals()["waiting_requests"], 5)
            session.tick(4)
            pending.pop()
            self.assertEqual(session.totals()["waiting_requests"], 4)
            session.tick(5)
        run = metsr.load_run(session.run_dir)
        self.assertEqual(run.series("waiting_requests"), [[0, 0], [1, 5], [2, 4]])
        self.assertEqual(run.final["waiting_requests"], 4)
        report = metsr.save_report(run, self.folder / "waiting.csv")
        with report.open(newline="", encoding="utf-8") as file:
            self.assertEqual([int(row["waiting_requests"]) for row in csv.DictReader(file)], [0, 5, 4])

    def test_a_segment_that_is_listed_twice_counts_once(self):
        """Some ticks name an occupied junction connector twice, with the same vehicle on it."""
        def active(_, message):
            road, connector = ({"segmentId": name, "segmentType": kind, "vehicleCount": count, "queuedVehicleCount": 0, "status": "ok"}
                               for name, kind, count in (("E00_01", "road", 2), ("cont/E00_01/E01_02", "connector", 1)))
            yield {"messageType": "activeRoads", "status": "ok", "data": [road, connector, connector]}
        self.simulators()
        with mock.patch.object(FakeSimulator, "_on_activeRoads", active), self.launch() as session:
            self.assertEqual(session.totals()["vehicles"], 3)


class ClockTest(FakeCase):
    def test_every_consumer_keeps_its_own_cadence(self):
        """0.05 s ticks, a 0.1 s radio, 0.5 s metrics and a 5 s decision."""
        self.simulators()
        with self.launch(sim_step_size=0.05) as session:
            order = []
            events = {name: session.schedule.every(lambda tick, name=name: order.append((tick, name)), seconds=seconds,
                                                   name=name, priority=priority)
                      for name, seconds, priority in (("decision", 5, DECISION), ("metrics", 0.5, 20), ("radio", 0.1, RADIO))}
            session.advance_seconds(5)
            self.assertEqual(session.current_tick, 100)
            self.assertEqual({name: event.count for name, event in events.items()},
                             {"radio": 50, "metrics": 10, "decision": 1})
            self.assertEqual(order[-3:], [(100, "radio"), (100, "metrics"), (100, "decision")])
            session.advance_seconds(5)
            self.assertEqual(events["radio"].count, 100, "a second advance must not repeat or skip an exchange")

    def test_reset_in_the_middle_restarts_the_cadence(self):
        self.simulators()
        with self.launch() as session:
            seen = []
            session.schedule.every(seen.append, ticks=5, name="metrics")
            session.tick(7)
            session.reset()
            session.tick(6)
            self.assertEqual(seen, [5, 5])

    def test_a_shorter_final_interval(self):
        clock = Schedule(0.2)
        regular, partial = [], []
        clock.every(regular.append, ticks=5, name="regular")
        clock.every(partial.append, ticks=5, name="partial", at_start=True, at_end=True)
        clock.start(0)
        for tick in range(1, 13):
            clock.run_due(tick)
        clock.finish(12)
        clock.finish(12)
        self.assertEqual((regular, partial), ([5, 10], [0, 5, 10, 12]))

    def test_the_last_event_on_the_horizon_runs_once(self):
        clock, seen = Schedule(0.2), []
        clock.every(seen.append, ticks=5, name="metrics", at_end=True)
        clock.start(0)
        clock.run_due(5)
        clock.finish(5)
        self.assertEqual(seen, [5])

    def test_an_interval_between_ticks_names_usable_values(self):
        clock = Schedule(0.2)
        with self.assertRaisesRegex(ScheduleError, r"0\.4 or 0\.6"):
            clock.every(print, seconds=0.5)
        for value in (0, -1, float("nan"), float("inf"), "1", True):
            with self.subTest(value=value), self.assertRaises(ScheduleError):
                clock.every(print, seconds=value)
        self.simulators()
        with self.launch() as session:
            for value in (0, -1, 1.5, True):
                with self.subTest(ticks=value), self.assertRaises(ConfigurationError):
                    session.tick(value)
            with self.assertRaises(ScheduleError):
                session.advance_seconds(0.3)

    def test_long_runs_do_not_drift(self):
        clock = Schedule(0.05)
        event = clock.every(lambda tick: None, seconds=0.35, name="metrics")
        clock.start(0)
        due = [tick for tick in range(1, 72_001) if event.due(tick)]
        self.assertEqual((len(due), due[-1]), (72_000 // 7, 71_995))


class ControlTest(FakeCase):
    def run_in_background(self, session, ticks):
        failure = []

        def run():
            try:
                session.advance(ticks)
            except Exception as exc:
                failure.append(exc)
        thread = threading.Thread(target=run)
        thread.start()
        self.addCleanup(thread.join, 5)
        return thread, failure

    def wait(self, condition, seconds=5):
        deadline = time.monotonic() + seconds
        while not condition():
            self.assertLess(time.monotonic(), deadline, "waited too long")
            time.sleep(0.005)

    def start(self, **options):
        self.simulators(tick_s=0.001)
        session = self.launch(**options)
        self.addCleanup(session.close)
        session.control.interactive = True
        return session

    def test_pause_freezes_time_and_step_is_exact(self):
        session = self.start()
        session.schedule.every(lambda tick: None, ticks=5, name="metrics")
        control, run = session.control, session.run_id
        thread, failure = self.run_in_background(session, 400)
        pause = control.submit("pause", run_id=run)
        self.assertEqual(pause["status"], "queued")
        self.wait(lambda: control.status(pause["id"])["status"] == "applied")
        tick = session.current_tick
        self.assertEqual(tick % 5, 0, "a command must land between two advances")
        time.sleep(0.2)
        self.assertEqual((session.current_tick, control.state), (tick, "paused"))
        step = control.submit("step", run_id=run, ticks=13, command_id="click")
        self.assertEqual(control.submit("step", run_id=run, ticks=13, command_id="click")["id"], step["id"])
        self.wait(lambda: control.status("click")["status"] == "applied")
        time.sleep(0.1)
        self.assertEqual(session.current_tick, tick + 13, "a double click must advance once")
        control.submit("resume", run_id=run)
        thread.join(10)
        self.assertEqual((session.current_tick, failure), (400, []))

    def test_commands_that_do_not_apply_are_refused(self):
        session = self.start()
        control, run = session.control, session.run_id
        cases = [({"action": "jump"}, "Unknown command"), ({"action": "pause", "run_id": "other"}, "another run"),
                 ({"action": "pause", "epoch": 4}, "was reset"), ({"action": "step", "ticks": 5}, "Pause the run"),
                 ({"action": "step", "ticks": 0}, "positive number"), ({"action": "speed", "speed": -1}, "positive"),
                 ({"action": "reset"}, "script")]
        for command, message in cases:
            with self.subTest(command=command), self.assertRaisesRegex(CommandRejectedError, message):
                control.submit(**{"run_id": run, **command})
        control.interactive = False
        with self.assertRaisesRegex(CommandRejectedError, "read-only"):
            control.submit("pause", run_id=run)

    def test_stop_ends_the_run_cleanly(self):
        started = self.simulators(tick_s=0.001)
        with self.launch() as session:
            session.control.interactive = True
            session.schedule.every(lambda tick: tick == 20 and session.control.submit("stop", run_id=session.run_id), ticks=10,
                                   name="press stop")
            session.advance(100_000)
        self.assertEqual((session.current_tick, self.manifest(session)["status"]), (20, "stopped"))
        self.assertEqual(started[0].handles.stopped, 1)

    def test_a_speed_limit(self):
        session = self.start()
        session.control.submit("speed", run_id=session.run_id, speed=20.0)
        begin = time.monotonic()
        session.tick(50)  # 10 simulated seconds.
        self.assertAlmostEqual(time.monotonic() - begin, 0.5, delta=0.2)


class InterruptTest(FakeCase):
    """Ctrl+C, which ``interrupt_main`` imitates."""

    def test_a_notebook_can_go_on(self):
        """The request in flight is finished first, so the next reply belongs to the next request."""
        started = self.simulators(tick_s=0.002)
        with self.launch() as session:
            session.generate_trip_between_roads([7], ["E00_01"], ["E33_32"])
            timer = threading.Timer(0.2, _thread.interrupt_main)
            timer.start()
            with self.assertRaises(KeyboardInterrupt):
                session.tick(100_000)
            tick = session.current_tick
            self.assertEqual(tick, started[0].tick)
            self.assertLess(tick, 100_000)
            self.assertEqual(session.query_vehicle([7], private_veh=True)["messageType"], "vehicle")
            self.assertEqual(session.tick(5), tick + 5)
        self.assertEqual(self.manifest(session)["status"], "completed")
        self.assertIs(signal.getsignal(signal.SIGINT), signal.default_int_handler)

    def test_a_second_press_does_not_wait(self):
        self.simulators()
        session, reached = self.launch(), []

        def wait():
            for _ in range(3):
                reached.append(True)
                signal.raise_signal(signal.SIGINT)
        with mock.patch.object(session.client, "query_road", wait), self.assertRaises(KeyboardInterrupt):
            session.query_road()
        self.assertEqual(len(reached), 2)
        with self.assertRaisesRegex(SimulationError, "cut off by Ctrl.C.*start another"):
            session.tick(1)
        session.close()
        self.assertEqual(self.manifest(session)["status"], "completed")

    def test_the_run_is_labeled(self):
        def block(session):
            with session:
                raise KeyboardInterrupt

        def clause(session):
            try:
                raise KeyboardInterrupt
            finally:
                session.close()
        for end in (block, clause):
            with self.subTest(end.__name__), self.assertRaises(KeyboardInterrupt):
                self.simulators()
                session = self.launch()
                end(session)
            found = self.manifest(session)
            self.assertEqual((found["status"], found["error"]), ("interrupted", "Interrupted from the keyboard"))

    def test_a_script_that_ends_without_closing(self):
        """The exit of Python closes the session and knows how the script ended."""
        for problem, status in ((None, "completed"), (KeyboardInterrupt(), "interrupted"), (ValueError("wrong turn"), "failed")):
            self.simulators()
            session = self.launch()
            with self.subTest(status), mock.patch.object(sys, "last_value", problem, create=True), \
                    mock.patch.object(simulation, "_open_sessions", {session}):
                simulation._close_open_sessions()
                self.assertEqual(self.manifest(session)["status"], status)
        self.assertEqual(self.manifest(session)["error"], "ValueError: wrong turn")

    def test_a_long_wait_is_split(self):
        started = self.simulators()
        with self.launch() as session:
            self.assertEqual(session.tick(20_000), 20_000)
            steps = [message["tickCount"] for message in started[0].requests if message["messageType"] == "step"]
        self.assertEqual((steps[0], sum(steps)), (200, 20_000))
        self.assertLess(len(steps), 40)


class ProtocolTest(FakeCase):
    def test_the_fake_answers_like_the_recorded_simulator(self):
        """Each reply of the fake has the fields that the client reads from the real one."""
        real = {}
        for sender, message in recorded():
            if sender == "server" and message["status"] != "error":
                real.setdefault(message["messageType"], set(message))
        started = self.simulators()
        with self.launch() as session:
            client = session.client
            session.generate_trip_between_roads([7], ["E00_01"], ["E33_32"])
            session.tick(3)
            for kind in ("vehicle", "zone", "onRoadVehicles", "activeRoads", "chargingStation", "coSimVehicle"):
                with self.subTest(kind=kind):
                    reply = client.send_receive_msg({"messageType": kind}, ignore_heartbeats=True)
                    self.assertEqual(set(reply) - real[kind], set())
            record = client.query_vehicle([7], private_veh=True)["data"][0]
            truth = next(message["data"][0] for sender, message in recorded()
                         if sender == "server" and message["messageType"] == "vehicle" and message.get("data"))
            self.assertEqual(set(record), set(truth))
            started[0].happen("pickup", 8, tick=5)
            snapshot, request = client.advance_and_snapshot(5, []), client.query_request([8])["data"][0]
            samples = {message["messageType"]: message for sender, message in recorded() if sender == "server" and message["messageType"] in ("advanceAndSnapshot", "request")
                       and (message.get("events") or message.get("data", [{}])[0].get("status") == "ok")}
            self.assertEqual(set(snapshot), set(samples["advanceAndSnapshot"]))
            self.assertEqual(set(snapshot["events"][0]), set(samples["advanceAndSnapshot"]["events"][0]))
            self.assertEqual(set(request), set(samples["request"]["data"][0]))
        self.assertIn("generateTripsByRoad", [message["messageType"] for message in started[0].requests])


if __name__ == "__main__":
    unittest.main()
