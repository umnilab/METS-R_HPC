"""Fleet, demand and passenger accounting shared by the ride-hailing tasks."""

from heapq import heappop, heappush
import math

import numpy as np

from ..errors import ConfigurationError, SimulationError

# A taxi in one of these states takes a new order at once: finished, parked or cruising.
IDLE_STATES = (-1, 0, 5)
OCCUPIED, RELOCATING, TO_CHARGER, TO_PICKUP = 1, 2, 4, 6
WAITING, MATCHED, ON_BOARD, COMPLETED, ABANDONED = "waiting", "matched", "on_board", "completed", "abandoned"
NOT_SERVABLE = "not_servable"


def meters_per_degree(latitude):
    """Return the length of one degree of longitude and of latitude on the WGS84 ellipsoid."""
    angle = math.radians(latitude)
    return np.array([111412.84 * math.cos(angle) - 93.5 * math.cos(3 * angle) + 0.118 * math.cos(5 * angle),
                     111132.92 - 559.82 * math.cos(2 * angle) + 1.175 * math.cos(4 * angle)])


def count_choices(config, kind, wanted, expected=None):
    """Return how many ``"zones"`` or ``"charging_stations"`` a task uses, before a simulator starts.

    Synthetic scenarios list them. A city brings its own, often hundreds, so
    the user has to choose.
    """
    listed, option = (config.get("facilities") or {}).get(kind) or [], kind.split("_")[-1]
    if wanted is None and not listed:
        raise ConfigurationError(f"Scenario {config.scenario!r} brings its own {kind.replace('_', ' ')}. "
                                 f"Choose the ones to use with {option}=[...]")
    if wanted is not None and len({str(item) for item in wanted}) != len(wanted):
        raise ConfigurationError(f"{option} lists an entry twice: {list(wanted)}")
    count = len(listed if wanted is None else wanted)
    if expected is not None and count != expected:
        raise ConfigurationError(f"taxis_per_zone has {expected} entries for {count} zones")
    return count


class Zones:
    """Zones in a fixed order, with positions in meters around their center."""

    def __init__(self, session, wanted=None):
        listed = session.zones or {str(item): item for item in session.query_zone()["zoneIds"]}
        if wanted is not None:
            names = {str(key): (str(key), value) for key, value in listed.items()}
            names.update({str(value): (str(key), value) for key, value in listed.items()})
            missing = [item for item in wanted if str(item) not in names]
            if missing:
                raise ConfigurationError(f"Unknown zones: {missing}")
            listed = dict(names[str(item)] for item in wanted)
        self.names, self.ids = tuple(listed), tuple(listed.values())
        self.index = {identifier: position for position, identifier in enumerate(self.ids)}
        records = session.query_zone(list(self.ids))["data"]
        degrees = np.array([(record["x"], record["y"]) for record in records], dtype=float)
        self.origin = degrees.mean(axis=0)
        self.scale = meters_per_degree(self.origin[1])
        self.positions = (degrees - self.origin) * self.scale
        # City blocks: north-south plus east-west distance.
        self.distance_km = np.abs(self.positions[:, None] - self.positions[None]).sum(axis=2) / 1000
        self.extent = max(1.0, float(np.abs(self.positions).max()) * 2)

    def __len__(self):
        return len(self.ids)

    def meters(self, x, y):
        """Convert degrees to meters around the center of the zones."""
        return (np.array([x, y], dtype=float) - self.origin) * self.scale


class Roads:
    """Driving times and distances between roads on empty streets.

    They come from the simulator's network and ignore traffic, so the same
    situation always looks the same to a policy.
    """

    def __init__(self, session):
        self._session = session
        names = session.query_road()["roadIds"]
        # A reply with every road of a city would exceed the client's message limit.
        records = [record for start in range(0, len(names), 2000)
                   for record in session.query_road(names[start:start + 2000])["data"]]
        self.seconds = {record["segmentId"]: record["length"] / record["speedLimit"] for record in records}
        self.meters = {record["segmentId"]: record["length"] for record in records}
        self._next = {record["segmentId"]: record["downstreamIds"] for record in records}
        self._trips, self._ends = {}, {}

    def trip(self, start, end, *, from_end=False, to_entry=False):
        """Return free-flow seconds and meters between the selected road endpoints."""
        if from_end and to_entry and start == end:
            # The taxi has passed the pickup. It must come back via a successor.
            return min((self.trip(after, end, to_entry=True) for after in self._next[start]
                        if after in self.seconds), default=(math.inf, math.inf))
        if start not in self._trips:
            found, queue = {}, [(self.seconds[start], self.meters[start], start)]
            while queue:
                seconds, meters, road = heappop(queue)
                if road not in found:
                    found[road] = seconds, meters
                    for after in self._next[road]:
                        if after not in found and after in self.seconds:
                            heappush(queue, (seconds + self.seconds[after], meters + self.meters[after], after))
            self._trips[start] = found
        seconds, meters = self._trips[start].get(end, (math.inf, math.inf))
        if from_end:
            seconds -= self.seconds[start]
            meters -= self.meters[start]
        if to_entry and end in self.seconds:
            seconds -= self.seconds[end]
            meters -= self.meters[end]
        return max(0.0, seconds), max(0.0, meters)

    def ends(self, x, y):
        """Return the roads on which trips from and to a position begin and end."""
        key = round(x, 6), round(y, 6)
        if key not in self._ends:
            record = self._session.query_route(x, y, x, y)["data"][0]
            if record.get("status") == "error" or not record.get("segmentIds"):
                raise SimulationError(f"The simulator found no road near {key}: {record}")
            self._ends[key] = record["segmentIds"][0], record["segmentIds"][-1]
        return self._ends[key]


class Fleet:
    """Taxis in a fixed order and their latest records."""

    def __init__(self, session, zones, roads, per_zone, **battery):
        self.session, self.zones, self.roads = session, zones, roads
        self._curbs = set()
        reply = session.add_taxi(list(zones.ids), list(per_zone), **battery)
        self.ids = tuple(vehicle for record in reply["data"] for vehicle in record.get("vehicleIds", []))
        if len(self.ids) != sum(per_zone):
            raise SimulationError(f"Asked for {sum(per_zone)} taxis but got {len(self.ids)}: {reply}")
        self.index = {identifier: position for position, identifier in enumerate(self.ids)}
        session.tick(1)
        self.refresh()

    def restart(self):
        """Read the fleet after the initial state was loaded."""
        self._curbs = set()
        self.refresh()
        self._first_energy = self.energy.copy()

    def inputs(self):
        """Return the starting zone and battery of each taxi."""
        return [[int(zone), round(float(level), 9)] for zone, level in zip(self.zone(), self.battery)]

    def energy_used(self):
        """Energy that the fleet used in this episode, in kWh."""
        return float((self.energy - self._first_energy).sum())

    def refresh(self):
        """Read all taxis at the current tick."""
        records = self.session.query_taxi(list(self.ids))["data"]
        if len(records) != len(self.ids) or any(record.get("status") == "error" for record in records):
            raise SimulationError("The simulator returned an incomplete taxi list")
        self.records = records
        self.states = np.array([record["state"] for record in records])
        self.positions = np.array([self.zones.meters(record["x"], record["y"]) for record in records])
        self.battery = np.array([record["battery"] for record in records], dtype=float)
        self.energy = np.array([record["energyConsumed"] for record in records], dtype=float)

    def idle(self):
        """Return a mask of taxis that can take an order now."""
        free = np.isin(self.states, IDLE_STATES)
        return free & np.array([not record["toBoardRequestIds"] and not record["onBoardRequestIds"]
                                for record in self.records])

    def zone(self):
        """Return the zone index of each taxi: where it is, or where its trip ends."""
        gaps = np.abs(self.positions[:, None] - self.zones.positions[None]).sum(axis=2)
        nearest = np.argmin(np.round(gaps, 3), axis=1)
        return np.array([self.zones.index.get(record["destinationZoneId"], int(near))
                         for record, near in zip(self.records, nearest)])

    def trips(self, roads, taxis=None, *, for_pickup=False):
        """Return seconds and meters from each taxi to each destination.

        Taxis outside ``taxis`` get infinity. A parked taxi starts on the road
        that begins where it stands. A taxi at a completed stop can start
        its next trip at the road end. Pickups finish at the entrance of
        the designated road, so only the passenger leg traverses it.
        """
        seconds = np.full((len(self.ids), len(roads)), np.inf)
        meters = seconds.copy()
        for taxi in np.flatnonzero(self.idle() if taxis is None else taxis):
            record, extra = self.records[taxi], (0.0, 0.0)
            from_end = False
            if record.get("lastDeparturableRoadId") is not None:
                # The virtual return to the last junction costs time only.
                # Routing from the road end also forces a loop for a pickup
                # at the entrance of that same road.
                start = record["lastDeparturableRoadId"]
                from_end = True
                wait = record["deadEndRecoverySeconds"]
                extra = (math.inf if wait is None else wait), 0.0
            elif record["onRoad"]:
                start = record.get("segmentId") or record["destinationRoadId"]
                # A completed drop-off retains the road but has left the lane.
                from_end = (for_pickup and record.get("state") == -1
                            and record.get("laneIndex") == -1 and not record.get("onConnector")
                            and start == record.get("destinationRoadId"))
                # Charger trips use the ordinary departure procedure.
                if not from_end:
                    extra = self.roads.seconds[start], self.roads.meters[start]
            else:
                start = self.roads.ends(record["x"], record["y"])[0]
            for column, road in enumerate(roads):
                found = self.roads.trip(start, road, from_end=from_end, to_entry=for_pickup)
                seconds[taxi, column], meters[taxi, column] = found[0] + extra[0], found[1] + extra[1]
        return seconds, meters

    def park(self, busy=()):
        """Move idle taxis out of the lane to the curb, where they stay available.

        Under external control a taxi stops in the lane after a trip and blocks
        the traffic behind it. Parking takes one pass of its road.
        """
        idle = [taxi for taxi in np.flatnonzero(self.idle()) if self.records[taxi]["onRoad"] and taxi not in busy]
        roads = [self.records[taxi].get("segmentId") or self.records[taxi]["destinationRoadId"] for taxi in idle]
        new = sorted(set(roads) - self._curbs)
        if new:
            self.session.update_road_parking_capacity(new, len(self.ids))
            self._curbs.update(new)
        if idle:
            self.session.go_parking([self.ids[taxi] for taxi in idle], None, roads)


class Demand:
    """Requests for one episode, drawn before it starts so that no action can change them."""

    def __init__(self, rng, zones, intervals, interval_seconds, per_hour, *, swing=0.6, period_seconds=3600.0,
                 patience_seconds=300.0):
        self.patience_seconds = patience_seconds
        count = len(zones)
        times = (np.arange(intervals) + 0.5) * interval_seconds
        # Each zone has its own share and its own peak.
        base = rng.uniform(0.6, 1.4, count)
        phase = rng.permutation(count) * 2 * np.pi / count + rng.uniform(0, 2 * np.pi)
        waves = 1 + swing * np.sin(2 * np.pi * times[:, None] / period_seconds + phase)
        self.rates = per_hour * base / base.sum() * waves  # Requests per hour from each zone.
        attraction = rng.uniform(0.6, 1.4, count)
        self.requests = []
        for step in range(intervals):
            batch = []
            for origin in range(count):
                weights = np.where(np.arange(count) == origin, 0, attraction)
                for _ in range(rng.poisson(self.rates[step, origin] * interval_seconds / 3600)):
                    batch.append((origin, int(rng.choice(count, p=weights / weights.sum())), int(rng.integers(1, 4))))
            self.requests.append([batch[index] for index in rng.permutation(len(batch))])

    @classmethod
    def scripted(cls, requests, intervals, patience_seconds=300.0):
        """Build demand from ``(interval, origin index, destination index, passengers)`` rows."""
        self = cls.__new__(cls)
        self.patience_seconds, self.requests, self.rates = patience_seconds, [[] for _ in range(intervals)], None
        for interval, origin, destination, passengers in requests:
            self.requests[interval].append((origin, destination, passengers))
        return self


class Ledger:
    """Every request of an episode, in exactly one state at any time."""

    def __init__(self, session, zones, step_size, events):
        self.session, self.zones, self.step_size, self.events = session, zones, step_size, events
        self.requests = {}

    def release(self, batch, patience_seconds):
        """Add requests at the current tick and return their IDs."""
        if not batch:
            return []
        ticks = int(round(patience_seconds / self.step_size))
        reply = self.session.add_taxi_requests(
            [self.zones.ids[item[0]] for item in batch], [self.zones.ids[item[1]] for item in batch],
            [item[2] for item in batch], [ticks] * len(batch))
        identifiers = [record.get("requestId") for record in reply["data"]]
        if None in identifiers or len(identifiers) != len(batch):
            raise SimulationError(f"The simulator rejected a request: {reply}")
        active = [key for key, row in zip(identifiers, reply["data"]) if row.get("action") != "notServable"]
        self.events.watch(active)
        records = self.session.query_request(active)["data"] if active else []
        if len(records) != len(active):
            raise SimulationError("The simulator returned an incomplete request list")
        by_id = dict(zip(active, records))
        for identifier, (origin, destination, passengers) in zip(identifiers, batch):
            record = by_id.get(identifier)
            self.requests[identifier] = {
                "origin": origin, "destination": destination, "passengers": passengers,
                "state": WAITING if record is not None else NOT_SERVABLE,
                "road": record["originRoadId"] if record is not None else None,
                "released": self.session.current_tick, "taxi": None, "picked_up": None,
                "finished": None if record is not None else self.session.current_tick}
        return identifiers

    def apply(self, events):
        """Move requests along with simulator events. Returns counts for the interval."""
        counts = {"match": 0, "pickup": 0, "dropoff": 0, "cancellation": 0}
        for event in events:
            request, kind = self.requests.get(event.get("requestID")), event["type"]
            if request is None or request["state"] == NOT_SERVABLE:
                continue
            if kind == "notServable":
                request.update(state=NOT_SERVABLE, finished=event["tick"])
                continue
            if kind not in counts:
                continue
            counts[kind] += 1
            if kind == "match":
                if request["state"] == WAITING:
                    request.update(state=MATCHED, taxi=event.get("taxiID", request["taxi"]))
            elif kind == "pickup":
                request.update(state=ON_BOARD, picked_up=event["tick"])
            else:
                request.update(state=COMPLETED if kind == "dropoff" else ABANDONED, finished=event["tick"])
        return counts

    def in_state(self, *states):
        """Return request IDs in the given states, oldest first."""
        return [key for key, item in sorted(self.requests.items(), key=lambda pair: (pair[1]["released"], pair[0]))
                if item["state"] in states]

    def waited(self, first_tick, last_tick):
        """Request-minutes spent waiting for a pickup between two ticks."""
        total = 0
        for item in self.requests.values():
            end = item["picked_up"] if item["picked_up"] is not None else item["finished"]
            end = last_tick if end is None else min(end, last_tick)
            total += max(0, end - max(first_tick, item["released"]))
        return total * self.step_size / 60

    def totals(self):
        """Count requests and passengers by state."""
        result = {"requests": len(self.requests), "passengers": sum(r["passengers"] for r in self.requests.values())}
        for state in (WAITING, MATCHED, ON_BOARD, COMPLETED, ABANDONED, NOT_SERVABLE):
            chosen = [item for item in self.requests.values() if item["state"] == state]
            result[state], result[f"{state}_passengers"] = len(chosen), sum(item["passengers"] for item in chosen)
        return result

    def log(self):
        """Return one row per request. Times are ticks, and None means that it did not happen."""
        names = self.zones.names
        return {"tick_s": self.step_size, "last_tick": self.session.current_tick, "requests": {
            "columns": ["request", "origin", "destination", "passengers", "released", "taxi", "picked_up", "finished", "state"],
            "rows": [[key, names[item["origin"]], names[item["destination"]], item["passengers"], item["released"], item["taxi"],
                      item["picked_up"], item["finished"], item["state"]] for key, item in self.requests.items()]}}

    def metrics(self, now):
        """Keep requests without a feasible route separate from wait-related service outcomes."""
        totals = self.totals()
        waits = [((item["picked_up"] if item["picked_up"] is not None else item["finished"]
                   if item["finished"] is not None else now) - item["released"]) * self.step_size / 60
                 for item in self.requests.values()]
        served = totals[ON_BOARD] + totals[COMPLETED]
        settled = served + totals[ABANDONED]
        return {"requests": totals["requests"], "served": served, "completed": totals[COMPLETED],
                "abandoned": totals[ABANDONED], "not_servable": totals[NOT_SERVABLE],
                "service_rate": served / settled if settled else None,
                "mean_wait_min": float(np.mean(waits)) if waits else None}


def assign_nearest(fleet, ledger, request_ids, available=None, same_zone=False):
    """Match requests, oldest first, with the idle taxi that can be there first.

    Ties go to the lower taxi ID. ``same_zone`` allows only taxis in the zone
    of the request.
    """
    free = fleet.idle() if available is None else available.copy()
    if not free.any() or not request_ids:
        return []
    seconds, _ = fleet.trips([ledger.requests[item]["road"] for item in request_ids], free, for_pickup=True)
    zones, pairs = fleet.zone(), []
    for column, request_id in enumerate(request_ids):
        allowed = free & (zones == ledger.requests[request_id]["origin"]) if same_zone else free
        times = np.where(allowed, np.round(seconds[:, column], 3), np.inf)
        taxi = int(np.argmin(times))
        if np.isfinite(times[taxi]):
            free[taxi] = False
            pairs.append((taxi, request_id))
    return pairs


def dispatch(session, fleet, ledger, pairs):
    """Send ``(taxi index, request ID)`` pairs. Returns accepted pairs and rejections with reasons."""
    if not pairs:
        return [], []
    reply = session.dispatch_taxi(
        [fleet.ids[taxi] for taxi, _ in pairs], [request for _, request in pairs],
        [ledger.zones.ids[ledger.requests[request]["origin"]] for _, request in pairs])
    accepted, rejected = [], []
    for (taxi, request), record in zip(pairs, reply["data"]):
        if record.get("status") == "error":
            if record.get("action") == "notServable":
                ledger.requests[request].update(state=NOT_SERVABLE, finished=session.current_tick)
            rejected.append({"taxi": fleet.ids[taxi], "request": request, "reason": record.get("message", "rejected")})
        else:
            accepted.append((taxi, request))
            ledger.requests[request].update(state=MATCHED, taxi=fleet.ids[taxi])
    return accepted, rejected
