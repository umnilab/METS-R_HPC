"""The live map stream: slow browsers, several browsers and scripts that pause."""

import json
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock

from websockets.sync.client import connect

from metsr.clients.METSRClient import DIRECT_CONNECTION
from metsr.live import LiveMap
from metsr.scheduler import Schedule
from metsr.tests.fake_server import METERS_PER_TICK, ROAD_LENGTH
from metsr.tests.test_dashboard import DashboardCase
from metsr.tests.test_simulation import FakeCase
from metsr.utils.visualization.client import _QueuedViewer


class SlowSocket:
    """A browser connection that takes one message each time ``take`` is called."""

    def __init__(self):
        self.received, self._turn, self.closed = [], threading.Semaphore(0), False

    def send(self, message):
        self._turn.acquire()
        self.received.append(message)

    def take(self, count, total):
        self._turn.release(count)
        deadline = time.monotonic() + 5
        while len(self.received) < total and time.monotonic() < deadline:
            time.sleep(0.005)
        return self.received

    def close(self):
        self.closed = True


class QueueTest(FakeCase):
    def viewer(self, **options):
        socket = SlowSocket()
        viewer = _QueuedViewer(socket, {"roads": 1}, **options)
        self.addCleanup(socket._turn.release, 1000)
        self.addCleanup(viewer.close)
        return socket, viewer

    def wait(self, condition):
        deadline = time.monotonic() + 5
        while not condition():
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.005)

    def test_a_slow_browser_skips_frames_and_ends_with_the_newest(self):
        socket, viewer = self.viewer()
        for tick in range(1, 20):
            viewer.offer(tick, [f"frame {tick}"])
        self.assertFalse(viewer.has_room)
        self.assertEqual(socket.take(5, 2), ["frame 1", "frame 19"])
        self.wait(lambda: viewer.has_room)
        viewer.offer(20, ["frame 20"])
        self.assertEqual(socket.take(1, 3)[-1], "frame 20")

    def test_the_start_message_survives_when_the_first_frame_after_a_reset_is_skipped(self):
        socket, viewer = self.viewer()
        for tick in (50, 60, 0, 1, 2):
            viewer.offer(tick, [f"frame {tick}"])
        self.assertEqual(socket.take(9, 4), ["frame 50", '{"type": "reset"}', '{"type": "manifest", "manifest": {"roads": 1}}', "frame 2"])
        viewer.offer(3, ["frame 3"])
        self.assertEqual(socket.take(1, 5)[4:], ["frame 3"])

    def test_a_browser_that_takes_nothing_is_dropped(self):
        socket, viewer = self.viewer(patience=0.1)
        for tick in range(3):
            viewer.offer(tick, ["frame"])
        time.sleep(0.15)
        with self.assertRaisesRegex(ConnectionError, "stopped reading"):
            viewer.offer(4, ["frame"])
        with self.assertRaisesRegex(ConnectionError, "gone"):
            viewer.offer(5, ["frame"])


class Viewer:
    """Reads a stream and keeps the description of each frame."""

    def __init__(self, address, session):
        known = len(session.client.viz_stream_clients)
        self.socket, self.frames = connect(address, close_timeout=0.2, **DIRECT_CONNECTION), []
        while len(session.client.viz_stream_clients) == known:
            time.sleep(0.005)

    def until(self, tick, timeout=30):
        """Read until the frame of ``tick`` and return its description."""
        deadline = time.monotonic() + timeout
        while True:
            message = self.socket.recv(timeout=max(0.01, deadline - time.monotonic()))
            if isinstance(message, str) and (value := json.loads(message))["type"] == "chunkMeta":
                self.frames.append(value["chunk"])
                if value["chunk"]["lastTick"] == tick:
                    return value["chunk"]


class StreamTest(FakeCase):
    def test_a_frame_after_a_skipped_one_clears_every_road(self):
        """A road without traffic is sent once more. A browser that skips that frame gets it with the next one."""
        self.simulators()
        with self.launch(traffic={"vehicles": 1}) as session:
            live = LiveMap(session)
            viewer = Viewer(live.open(), session)
            self.addCleanup(viewer.socket.close)
            session.tick(10)
            live.frame()
            self.assertEqual(viewer.until(10)["linkCount"], 1)
            end = int(ROAD_LENGTH / METERS_PER_TICK) + 10
            session.tick(end - 10)
            live.frame()
            self.assertEqual(viewer.until(end)["linkCount"], 1, "the empty road was not cleared")
            session.tick(1)
            live.frame()
            self.assertEqual(viewer.until(end + 1)["linkCount"], 0)
            session.tick(1)
            with mock.patch.object(session.client, "_viewer_is_behind", return_value=True):
                live.frame()
            self.assertEqual(viewer.until(end + 2)["linkCount"], 1)
            live.close()

    def test_forced_frames_wait_for_later_viewers(self):
        self.simulators()
        with self.launch(traffic={"vehicles": 2}) as session:
            live = LiveMap(session)
            address = live.open()
            session.tick(7)
            self.assertFalse(live.frame(), "nobody watches")
            self.assertTrue(live.frame(force=True))
            viewer = Viewer(address, session)
            self.addCleanup(viewer.socket.close)
            self.assertEqual(viewer.until(7)["vehicleCount"], 2)
            live.close()


class QuietScriptTest(DashboardCase):
    def test_charts_have_gaps_only_where_nobody_watched(self):
        self.simulators()
        with self.launch(traffic={"vehicles": 3}, dashboard=self.dashboard) as session:
            key = next(iter(self.dashboard.monitors))
            def drive_until(wanted):
                """Watch the panel and tick without a break until it shows the wanted number of values."""
                values, deadline = [], time.monotonic() + 60
                while len(values) < wanted and time.monotonic() < deadline:
                    values = [value for _, value in self.page.metrics(self.page.poll(key, "traffic"), "vehicles")]
                    for _ in range(20):
                        session.tick(7)
                self.assertGreaterEqual(len(values), wanted)
                return values
            values = drive_until(5)
            self.assertLess(len(values), session.current_tick / 7, "a fast script is not sampled every time")
            self.assertNotIn(None, values)
            end = time.monotonic() + 0.6  # Longer than the time between two values.
            while time.monotonic() < end:
                self.page.poll(key)
                session.tick(7)
            self.assertEqual(drive_until(len(values) + 5).count(None), 1)

    def test_the_page_shows_the_last_tick_when_the_script_pauses(self):
        """A fast script skips most of the display work, and its last tick can be any of them."""
        started = self.simulators()
        with self.launch(traffic={"vehicles": 3}, dashboard=self.dashboard) as session:
            key = next(iter(self.dashboard.monitors))
            viewer = Viewer(self.page.poll(key, "map", "traffic")["stream"], session)
            self.addCleanup(viewer.socket.close)
            for last in (37, 41, 163):
                while session.current_tick < last:
                    session.tick(1)
                self.assertEqual(viewer.until(last)["vehicleCount"], 3)
                self.page.wait(key, lambda run: self.page.metrics(run, "vehicles")[-1] == [last, 3], "map", "traffic")
            with self.subTest("then it stops asking"):
                time.sleep(0.4)
                count = len(started[0].requests)
                time.sleep(0.6)
                self.assertEqual(len(started[0].requests), count)
            with self.subTest("nothing is drawn for folded panels"):
                self.page.poll(key)
                session.tick(20)
                count = len(started[0].requests)
                time.sleep(0.5)
                self.assertEqual(len(started[0].requests), count)
            with self.subTest("the script can go on at any moment"):
                for _ in range(30):
                    self.page.poll(key, "map", "traffic")
                    session.tick(3)
                    self.assertEqual(session.query_vehicle([1], private_veh=True)["status"] in ("ok", "partial"), True)
                    time.sleep(0.02 if _ % 5 else 0.16)
                self.assertEqual(session.current_tick, 183 + 90)
            viewer.socket.close()  # The session would wait ten seconds for a viewer that no longer answers.

    def test_close_does_not_wait_for_a_silent_simulator(self):
        """The display thread may be waiting for an answer that never comes."""
        started = self.simulators()
        session = self.launch(traffic={"vehicles": 1}, dashboard=self.dashboard, timeout=2)
        key = next(iter(self.dashboard.monitors))
        self.page.poll(key, "traffic")
        session.tick(3)
        self.page.wait(key, lambda run: self.page.metrics(run, "vehicles")[-1][0] == 3, "traffic")
        with mock.patch("metsr.simulation._IDLE_WORK_S", 0.5):
            started[0].lost = 10_000
            session.tick(2)
            time.sleep(0.6)  # Now the display thread asks and gets no answer.
            began = time.monotonic()
            try:
                session.close()
            except Exception:
                pass  # A silent simulator may also fail the shutdown. It must only end soon.
            self.assertLess(time.monotonic() - began, 15)
        self.assertTrue(session.closed)
        self.assertEqual(started[0].handles.stopped, 1)


class PaceTest(unittest.TestCase):
    """A map that follows training takes a bounded share of the time, however fast the simulator or large the fleet is."""

    def play(self, tick_s, frame_s, decision=300, ticks=60_000, seconds_per_tick=0.2):
        """Run a clock with the given costs in wall-clock seconds. Returns the time without frames, the frames and the extra stops."""
        now, frames, stops = [100.0], [], 0
        simulation = SimpleNamespace(schedule=Schedule(seconds_per_tick), step_size=seconds_per_tick, current_tick=0)
        live = LiveMap(simulation)

        def frame():
            now[0] += frame_s
            live.cost_s, live.drawn_at = frame_s, now[0]
            frames.append(simulation.current_tick)
        live.frame = frame
        with mock.patch("metsr.live.time.monotonic", lambda: now[0]):
            live.follow(decision, self.fail)
            while (tick := simulation.current_tick) < ticks:
                end = (tick // decision + 1) * decision
                simulation.current_tick = min(end, simulation.schedule.next_due(tick))
                stops += simulation.current_tick < end
                now[0] += (simulation.current_tick - tick) * tick_s
                simulation.schedule.run_due(simulation.current_tick)
        return ticks * tick_s, frames, stops

    def test_a_small_network_at_full_speed(self):
        spent, frames, stops = self.play(tick_s=5e-5, frame_s=0.005)
        self.assertLess(len(frames) * 0.005, 0.05 * spent)
        self.assertGreater(len(frames), 2.5 * spent, "several pictures per second")
        self.assertLess(stops, 60, "the clock hardly stops more often than for the decisions")

    def test_a_large_fleet(self):
        spent, frames, _ = self.play(tick_s=0.005, frame_s=0.3)
        self.assertLess(len(frames) * 0.3, 0.15 * spent)
        self.assertGreater(len(frames), 0.2 * spent)

    def test_a_slow_simulator_shows_more_than_one_picture_per_decision(self):
        spent, frames, _ = self.play(tick_s=0.01, frame_s=0.005, ticks=6000)
        self.assertGreater(len(frames), 5 * 6000 / 300)
        self.assertLess(len(frames) * 0.005, 0.1 * spent)

    def test_short_decisions_still_show_pictures(self):
        _, frames, _ = self.play(tick_s=5e-5, frame_s=0.001, decision=20, ticks=60_000)
        self.assertGreater(len(frames), 5)
