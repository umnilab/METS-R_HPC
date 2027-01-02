"""Random demand for maps without demand files: private trips, taxis and ride requests."""

import random

from .errors import ConfigurationError, SimulationError
from .scheduler import TRAFFIC

FIRST_VEHICLE = 1_000_000
AMOUNTS = ("trips_per_hour", "vehicles", "requests_per_hour", "taxis")


def check_traffic(settings, zones=True):
    """Raise ConfigurationError for ``traffic=`` settings that cannot work. ``zones`` tells whether there are two zones."""
    if not isinstance(settings, dict):
        raise ConfigurationError(f"traffic must be a mapping such as {{'trips_per_hour': 600}}, got {settings!r}")
    unknown = set(settings) - {*AMOUNTS, "seed", "seconds"}
    if unknown:
        raise ConfigurationError(f"traffic: unknown setting {', '.join(sorted(unknown))}. Use {', '.join(AMOUNTS)} or seed.")
    for name in AMOUNTS:
        value = settings.get(name, 0)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
            raise ConfigurationError(f"traffic: {name} must not be negative, got {value!r}")
    if not zones and (settings.get("requests_per_hour") or settings.get("taxis")):
        raise ConfigurationError("traffic: taxis and ride requests need a scenario with at least two zones")


class _Arrivals:
    """Arrival times of a Poisson process, repeatable by seed."""

    def __init__(self, seed, per_hour):
        self.random, self.per_hour = random.Random(seed), per_hour
        self.next = self._gap()

    def _gap(self):
        return self.random.expovariate(self.per_hour / 3600) if self.per_hour else float("inf")

    def until(self, now):
        """Return how many arrivals happened up to ``now``, in seconds."""
        count = 0
        while self.next <= now:
            count += 1
            self.next += self._gap()
        return count


class RandomTraffic:
    """Keep a map busy with seeded random demand.

    ``trips_per_hour`` starts private trips between random roads, and
    ``vehicles`` adds some at the start. ``requests_per_hour`` creates ride
    requests between random zones, and ``taxis`` spreads that many electric
    taxis over the zones. The seed fixes all times and places, so a repeated
    run gets the same demand. ``started``, ``requested`` and ``refused`` count
    what the simulator accepted and what it had no route for.

    Set it with ``launch(..., traffic={"trips_per_hour": 600})``.
    """

    def __init__(self, simulation, trips_per_hour=0, vehicles=0, requests_per_hour=0, taxis=0, seed=None, seconds=5.0):
        amounts = {"trips_per_hour": trips_per_hour, "vehicles": vehicles, "requests_per_hour": requests_per_hour,
                   "taxis": taxis}
        check_traffic(amounts)
        self._simulation, self._amounts = simulation, amounts
        self.seed = simulation.config.seed if seed is None else int(seed)
        self._roads = self._zones = None
        if requests_per_hour or taxis:
            self._zones = simulation.query_zone()["zoneIds"]
            check_traffic(amounts, zones=len(self._zones) > 1)
        ticks = max(1, round(seconds / simulation.step_size))
        self.event = simulation.schedule.every(self._start_due, ticks=ticks, name="traffic", priority=TRAFFIC, at_start=True)
        self.restart()

    def restart(self, *_):
        """Repeat the same demand from the start. Runs after every reset."""
        self._trips = _Arrivals(f"{self.seed} trips", self._amounts["trips_per_hour"])
        self._requests = _Arrivals(f"{self.seed} requests", self._amounts["requests_per_hour"])
        self.started = self.requested = self.refused = 0
        self._first = True

    def _start_due(self, tick):
        now = (tick - self.event.anchor) * self._simulation.step_size
        trips, requests = self._trips.until(now), self._requests.until(now)
        if self._first:
            self._first = False
            trips += int(self._amounts["vehicles"])
            self._add_taxis()
        if trips:
            self._add_trips(trips)
        if requests:
            self._add_requests(requests)

    def _add_trips(self, count):
        client = self._simulation.client
        if self._roads is None:
            self._roads = sorted(str(road) for road in client.query_road()["roadIds"])
        pairs = [self._trips.random.sample(self._roads, 2) for _ in range(count)]
        first = FIRST_VEHICLE + self.started + self.refused
        reply = client.generate_trip_between_roads([first + index for index in range(count)],
                                                   [origin for origin, _ in pairs],
                                                   [destination for _, destination in pairs])
        refused = sum(record.get("status") == "error" for record in reply["data"])
        self.refused += refused
        self.started += count - refused

    def _add_taxis(self):
        client, total = self._simulation.client, int(self._amounts["taxis"])
        if not total or client.query_taxi()["taxiIds"]:  # A restored state has its fleet.
            return
        share, rest = divmod(total, len(self._zones))
        counts = {zone: share + (index < rest) for index, zone in enumerate(self._zones)}
        counts = {zone: count for zone, count in counts.items() if count}
        reply = client.add_taxi(list(counts), list(counts.values()))
        added = sum(len(record.get("vehicleIds", [])) for record in reply["data"])
        if added != total:
            raise SimulationError(f"traffic: asked for {total} taxis but the simulator added {added}")

    def _add_requests(self, count):
        pairs = [self._requests.random.sample(self._zones, 2) for _ in range(count)]
        reply = self._simulation.client.add_taxi_requests(
            [origin for origin, _ in pairs], [destination for _, destination in pairs], [1] * count)
        refused = sum(record.get("status") == "error" for record in reply["data"])
        self.refused += refused
        self.requested += count - refused
