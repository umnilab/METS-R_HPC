"""Shared observations of one tick, and the record of ride-hailing events."""

from collections import Counter
from dataclasses import dataclass

from .errors import IncompleteSnapshotError, SimulationError
from .utils.dashboard.fleet import query_network_records

WGS84, NETWORK = "wgs84", "network"


@dataclass(frozen=True)
class Snapshot:
    """The vehicle fleet at one tick.

    ``vehicles`` maps ``(is_private, vehicle_id)`` to its record, because a
    private and a public vehicle can share a number. An empty mapping means
    that the simulator reported no vehicles. A failed query raises instead.
    ``coordinates`` is ``"wgs84"`` (degrees) or ``"network"`` (meters).
    """

    epoch: int
    tick: int
    time: float
    coordinates: str
    vehicles: dict

    @property
    def records(self):
        return list(self.vehicles.values())

    @property
    def mean_speed(self):
        """Mean speed in m/s, or None without vehicles."""
        speeds = [record["speed"] for record in self.records if record.get("speed") is not None]
        return sum(speeds) / len(speeds) if speeds else None


class SnapshotCache:
    """Query the fleet once per tick and coordinate system, however many consumers ask."""

    def __init__(self, simulation):
        self._simulation = simulation
        self._entries, self._key = {}, None
        self.queries = 0

    def get(self, coordinates=WGS84):
        if coordinates not in (WGS84, NETWORK):
            raise ValueError(f"coordinates must be {WGS84!r} or {NETWORK!r}, got {coordinates!r}")
        simulation = self._simulation
        key = (simulation.epoch, simulation.current_tick)
        if key != self._key:
            self._entries, self._key = {}, key
        if coordinates not in self._entries:
            self.queries += 1
            try:
                # The simulator works in degrees. Its flag asks for the projected meters of the network.
                records = query_network_records(simulation.client, transform_coords=coordinates == NETWORK)
            except (ValueError, AssertionError, RuntimeError) as exc:
                raise IncompleteSnapshotError(
                    f"The vehicle query at tick {simulation.current_tick} was incomplete: {exc}") from exc
            if (simulation.epoch, simulation.current_tick) != key:
                raise IncompleteSnapshotError("The simulation advanced while the fleet was being read")
            self._entries[coordinates] = Snapshot(
                simulation.epoch, key[1], simulation.time, coordinates,
                {(record["private_veh"], record["vehicleId"]): record for record in records})
        return self._entries[coordinates]

    def clear(self):
        self._entries, self._key = {}, None


class RideHailingEvents:
    """Follow ride requests through matching, pickup, drop-off and cancellation.

    The simulator keeps an event journal, which ``advanceAndSnapshot`` returns
    together with the last tick of an advance. Servers without that request are
    polled every ten simulated seconds for the requests in ``watch``. Polling
    reports the same matches and pickups with the same ticks. Its drop-offs and
    cancellations carry the tick of the poll, which is up to ten seconds late.
    """

    _POLL_S = 10.0

    def __init__(self, simulation, method="journal"):
        if method not in ("journal", "polling"):
            raise ValueError(f"method must be 'journal' or 'polling', got {method!r}")
        self._simulation, self.method = simulation, method
        self.restart()

    def restart(self):
        """Forget old requests. Call after a reset or load, which restart the journal."""
        self.cursor, self._watched, self._seen = 0, {}, Counter()

    def watch(self, request_ids):
        """Track requests by polling. The journal needs no list."""
        for request_id in request_ids:
            self._watched.setdefault(int(request_id), {})

    def advance(self, ticks):
        """Tick the simulator and return the events of the interval. Used by ``Simulation``."""
        client = self._simulation.client
        if self.method == "journal":
            before = client.current_tick
            try:
                reply = client.advance_and_snapshot(ticks, [], event_cursor=self.cursor)
            except RuntimeError as exc:
                if "unknown" not in str(exc).lower() or client.current_tick != before:
                    raise
                self.method = "polling"  # An older server refused the request before advancing.
            else:
                return self._unseen(reply["events"], client.current_tick)
        events, pause = [], max(1, round(self._POLL_S / self._simulation.step_size))
        while ticks:
            step = min(ticks, pause)
            client.tick(step, wait_forever=True, max_stalled_seconds=client.timeout)
            events += self.poll()
            ticks -= step
        return events

    def _unseen(self, events, tick):
        """Drop events that the last read already returned.

        The simulator sorts its journal by tick and event type on every read.
        An order sent after a read gets the tick of that read, and its match can
        land before the cursor. So the cursor stays at the start of the current
        tick, and the next read skips what is known.
        """
        fresh, seen = [], self._seen
        keys = [tuple(event.get(name) for name in ("tick", "type", "taxiID", "requestID", "zoneID")) for event in events]
        for key, event in zip(keys, events):
            if seen[key]:
                seen[key] -= 1
            else:
                fresh.append(event)
        final = sum(event["tick"] < tick for event in events)
        self.cursor, self._seen = self.cursor + final, Counter(keys[final:])
        return fresh

    def poll(self):
        """Compare watched requests with their last known state."""
        if not self._watched:
            return []
        client, events = self._simulation.client, []
        identifiers = sorted(self._watched)
        reply = client.query_request(identifiers)
        records = reply.get("data") if isinstance(reply, dict) else None
        if not isinstance(records, list) or len(records) != len(identifiers):
            raise SimulationError("The simulator returned an incomplete request list")
        tick = client.current_tick
        for request_id, record in zip(identifiers, records):
            known = self._watched[request_id]
            if record.get("status") == "error":
                kind = "dropoff" if known.get("picked_up") else "cancellation"
                events.append({"type": kind, "tick": tick, "requestID": request_id, **known.get("fields", {})})
                del self._watched[request_id]
                continue
            fields = {"originZoneID": record.get("originZoneId"), "destZoneID": record.get("destinationZoneId")}
            known["fields"] = fields
            for key, kind in (("matchedTime", "match"), ("pickupTime", "pickup")):
                flag = "matched" if kind == "match" else "picked_up"
                value = record.get(key)
                if not known.get(flag) and isinstance(value, (int, float)) and value > 0:
                    known[flag] = True
                    events.append({"type": kind, "tick": int(value), "requestID": request_id, **fields})
        return sorted(events, key=lambda event: (event["tick"], event["requestID"]))
