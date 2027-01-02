"""Ride-hailing events, and commands whose replies get lost, repeated or delayed. Uses a fake simulator."""

import time
import unittest
from unittest import mock

from metsr.errors import SimulationError
from metsr.state import RideHailingEvents
from metsr.tests.test_simulation import FakeCase


def facts(events):
    return [(event["type"], event["requestID"], event["tick"]) for event in events]


class EventsTest(FakeCase):
    def test_journal_and_polling_tell_the_same_story(self):
        story = [("match", 1, 3), ("pickup", 1, 60), ("match", 2, 70), ("cancellation", 2, 110), ("cancellation", 3, 120), ("dropoff", 1, 260)]
        found = {}
        for method, unknown in (("journal", ()), ("polling", {"advanceAndSnapshot"})):
            started = self.simulators(unknown=unknown)
            with self.launch() as session:
                for kind, request, tick in story:
                    started[0].happen(kind, request, tick=tick)
                events = RideHailingEvents(session)
                events.watch([1, 2, 3])
                found[method] = [facts(session.advance(100, events)) for _ in range(3)]
                self.assertEqual((events.method, session.current_tick), (method, 300))
        self.assertEqual(found["journal"], [story[:3], story[3:5], story[5:]])
        # Polls run every 10 s, which are 50 ticks here. Matches and pickups keep their ticks, and the ends of requests come up to one poll late.
        self.assertEqual(found["polling"], [story[:3], [("cancellation", 2, 150), ("cancellation", 3, 150)], [("dropoff", 1, 300)]])

    def test_an_order_after_a_read_is_not_missed(self):
        started = self.simulators()
        with self.launch() as session:
            events = RideHailingEvents(session)
            started[0].happen("cancellation", 9, tick=10)
            self.assertEqual(facts(session.advance(10, events)), [("cancellation", 9, 10)])
            started[0].happen("match", 5)  # Belongs to tick 10 and sorts before the cancellation that was read already.
            self.assertEqual(facts(session.advance(10, events)), [("match", 5, 10)])
            self.assertEqual(facts(session.advance(10, events)), [])


class RepeatedCommandTest(FakeCase):
    def impatient(self, session, seconds):
        """Ask again after a fraction of a second instead of two minutes."""
        original = session.client.send_receive_msg
        return mock.patch.object(session.client, "send_receive_msg", lambda message, **options: original(message, **{**options, "timeout": seconds}))

    def sent(self, server):
        return [message["data"]["commandId"] for message in server.requests if message["messageType"] == "advanceAndSnapshot"]

    def test_a_lost_reply_does_not_advance_twice(self):
        started = self.simulators()
        with self.launch() as session:
            server, events = started[0], RideHailingEvents(session)
            server.happen("pickup", 4, tick=3)
            server.lost = 2
            with self.impatient(session, 0.2):
                self.assertEqual(facts(session.advance(5, events)), [("pickup", 4, 3)])
            self.assertEqual((server.tick, session.current_tick), (5, 5))
            self.assertEqual((len(self.sent(server)), len(set(self.sent(server)))), (3, 1), "asked three times for one command")
            self.assertEqual(facts(session.advance(5, events)), [])
            self.assertEqual((server.tick, len(set(self.sent(server)))), (10, 2))

    def test_a_reply_that_arrives_twice_is_used_once(self):
        started = self.simulators()
        with self.launch() as session:
            server, events = started[0], RideHailingEvents(session)
            server.happen("pickup", 4, tick=3)
            server.duplicates = 1
            self.assertEqual(facts(session.advance(5, events)), [("pickup", 4, 3)])
            self.assertEqual(session.query_vehicle(), {"messageType": "vehicle", "publicVehicleIds": [], "privateVehicleIds": [], "status": "ok"})
            self.assertEqual(facts(session.advance(5, events)), [])
            self.assertEqual((server.tick, session.current_tick), (10, 10))

    def test_a_slow_reply_is_awaited_and_its_copies_are_ignored(self):
        started = self.simulators(tick_s=0.012)
        with self.launch() as session:
            server, events = started[0], RideHailingEvents(session)
            with self.impatient(session, 0.1):  # The answer takes 0.36 s, so the client asks again while the server works.
                session.advance(30, events)
            self.assertEqual((server.tick, session.current_tick), (30, 30))
            time.sleep(0.2)
            self.assertGreater(len(self.sent(server)), 1)
            self.assertEqual(len(set(self.sent(server))), 1)
            self.assertEqual(session.query_vehicle()["messageType"], "vehicle", "late copies are not taken for the next answer")
            session.advance(2, events)
            self.assertEqual((server.tick, session.current_tick), (32, 32))

    def test_a_refused_command_leaves_the_clock_alone(self):
        started = self.simulators()
        with self.launch() as session:
            started[0].tick = 7  # Somebody else moved the clock.
            with self.assertRaisesRegex(SimulationError, "startTick is 0 at tick 7"):
                session.advance(5, RideHailingEvents(session))
            self.assertEqual(started[0].tick, 7)


if __name__ == "__main__":
    unittest.main()
