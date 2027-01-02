"""TaxiRebalancing-v0: move idle taxis between zones ahead of demand."""

import gymnasium
import numpy as np

from ..errors import ConfigurationError
from ..scheduler import to_ticks
from .base import MetsrEnv, bounded, box
from .ride_hailing import (
    RELOCATING, WAITING, Demand, Fleet, Ledger, Roads, Zones, assign_nearest, count_choices, dispatch,
)


def integer_targets(shares, total):
    """Split ``total`` taxis by ``shares`` with the largest-remainder rule. Ties go to the earlier zone."""
    shares = np.clip(np.nan_to_num(np.asarray(shares, dtype=float)), 0, None)
    if total <= 0:
        return np.zeros(len(shares), int)
    if shares.sum() <= 0:
        shares = np.ones(len(shares))
    exact = np.round(shares / shares.sum() * total, 5)  # Hides rounding noise, so that ties stay ties.
    counts = np.floor(exact).astype(int)
    order = np.lexsort((np.arange(len(shares)), -np.round(exact - counts, 5)))
    counts[order[:total - counts.sum()]] += 1
    return counts


def cheapest_moves(supply, demand, distance):
    """Cover as much demand as the supply allows with the least total distance.

    ``supply`` and ``demand`` count taxis by zone. Returns ``(origin,
    destination, count)``. No zone sends more than its supply or gets more than
    its demand, and unreachable pairs (infinite distance) stay unused. When
    several zones are equally close, the earlier one is served first.
    """
    from scipy.optimize import linear_sum_assignment
    surplus = np.repeat(np.arange(len(supply)), supply)
    need = np.repeat(np.arange(len(demand)), demand)
    if not len(surplus) or not len(need):
        return []
    cost = np.asarray(distance, float)[np.ix_(surplus, need)]
    reachable = np.isfinite(cost)
    # A cost above every real total keeps unreachable pairs last. They are dropped afterwards.
    penalty = 1e6
    # A tiny slope by position breaks ties the same way every time.
    slope = 1e-9 * np.add.outer(np.arange(len(surplus)), np.arange(len(need)) * 2)
    rows, columns = linear_sum_assignment(np.where(reachable, cost, penalty) + slope)
    moves = {}
    for row, column in zip(rows, columns):
        if reachable[row, column]:
            pair = int(surplus[row]), int(need[column])
            moves[pair] = moves.get(pair, 0) + 1
    return [(origin, destination, count) for (origin, destination), count in sorted(moves.items())]


def plan_moves(stock, targets, distance):
    """Turn a target split into the moves with the least total distance."""
    gap = np.asarray(targets, int) - np.asarray(stock, int)
    return cheapest_moves(np.clip(-gap, 0, None), np.clip(gap, 0, None), distance)


def action_for(weights):
    """Return the action that stands for zone weights between 0 and 1."""
    return np.clip(2 * np.asarray(weights, dtype=np.float32) - 1, -1, 1)


class TaxiRebalancingEnv(MetsrEnv):
    """Choose what share of the idle taxis each zone should have.

    The action holds one number per zone in ``[-1, 1]``, which stands for a
    weight from 0 to 1. Weights become whole taxis with the largest-remainder
    rule, and taxis move from zones with too many to zones with too few over
    the shortest total distance. A fixed rule gives each request to the idle
    taxi in the same zone that can be there first. Charging is off.
    """

    decision_seconds, horizon_seconds = 300.0, 3600.0
    reward_weights = {"pickups": 1.0, "waiting_min": -0.1, "abandoned": -1.0, "empty_km": -0.1}
    settings = {"simulation_zone_refresh_interval": 5}  # Seconds.

    def __init__(self, scenario=None, *, taxis_per_zone=(3, 3, 3, 3), requests_per_hour=150, demand_swing=0.9,
                 patience_seconds=420.0, dispatch_seconds=30.0, zones=None, **settings):
        self.taxis_per_zone = tuple(taxis_per_zone)
        self.requests_per_hour, self.demand_swing = float(requests_per_hour), float(demand_swing)
        self.patience_seconds, self.dispatch_seconds = float(patience_seconds), float(dispatch_seconds)
        self._wanted_zones = zones
        super().__init__(scenario, **settings)
        round_ticks = to_ticks(self.dispatch_seconds, self.config.step_size, "dispatch_seconds")
        self.rounds, rest = divmod(self.decision_ticks, round_ticks)
        if rest:
            raise ConfigurationError("decision_seconds must be a multiple of dispatch_seconds")

    def define_spaces(self):
        zones = count_choices(self.config, "zones", self._wanted_zones, len(self.taxis_per_zone))
        self.action_space = box(-1, 1, (zones,))
        self.observation_space = gymnasium.spaces.Dict({
            "idle": box(0, 1, (zones,)), "waiting": box(0, 1, (zones,)), "arriving": box(0, 1, (zones,)),
            "expected_requests": box(0, 1, (zones,)), "time": box(0, 1, (1,))})

    def setup(self, session):
        self.zones = Zones(session, self._wanted_zones)
        self.fleet = Fleet(session, self.zones, Roads(session), self.taxis_per_zone)

    def begin_episode(self, options):
        intervals = self.max_decisions * self.rounds
        script = options.get("requests")
        self.demand = Demand.scripted(script, intervals, self.patience_seconds) if script is not None else \
            Demand(self.np_random, self.zones, intervals, self.decision_seconds / self.rounds, self.requests_per_hour,
                   swing=self.demand_swing, period_seconds=self.horizon_seconds, patience_seconds=self.patience_seconds)
        self.ledger = Ledger(self.session, self.zones, self.config.step_size, self.events)
        self.terms, self.empty_km, self.moved, self.interval_empty_km = {}, 0.0, 0, 0.0
        self.fleet.restart()
        self._serve(0)
        self.fleet.refresh()

    def _serve(self, interval):
        self.ledger.release(self.demand.requests[interval], self.patience_seconds)
        pairs = assign_nearest(self.fleet, self.ledger, self.ledger.in_state(WAITING), same_zone=True)
        accepted, _ = dispatch(self.session, self.fleet, self.ledger, pairs)
        self.fleet.park(busy={taxi for taxi, _ in accepted})

    def idle_by_zone(self):
        return np.bincount(self.fleet.zone()[self.fleet.idle()], minlength=len(self.zones))

    def arriving_by_zone(self):
        """Taxis that will become idle in each zone: with passengers, or relocating."""
        counts = np.zeros(len(self.zones))
        for record in self.fleet.records:
            zone = self.zones.index.get(record["destinationZoneId"])
            if zone is not None and record["state"] in (1, RELOCATING):
                counts[zone] += 1
        return counts

    def plan(self, action):
        """Return the moves that an action asks for, before the simulator sees them."""
        stock = self.idle_by_zone()
        targets = integer_targets((np.asarray(action, dtype=float) + 1) / 2, int(stock.sum()))
        return stock, targets, plan_moves(stock, targets, self.zones.distance_km)

    def apply_action(self, action):
        stock, targets, moves = self.plan(action)
        zone_of, idle = self.fleet.zone(), self.fleet.idle()
        orders, self.interval_empty_km = [], 0.0
        for origin, destination, count in moves:
            candidates = [taxi for taxi in np.flatnonzero(idle & (zone_of == origin))
                          if taxi not in {taxi for taxi, _, _ in orders}]
            orders += [(int(taxi), origin, destination) for taxi in candidates[:count]]
        moved, rejected = [], []
        if orders:
            reply = self.session.reposition_taxi([self.fleet.ids[taxi] for taxi, _, _ in orders],
                                                 [self.zones.ids[destination] for _, _, destination in orders])
            for (taxi, origin, destination), record in zip(orders, reply["data"]):
                entry = {"taxi": self.fleet.ids[taxi], "from": self.zones.names[origin], "to": self.zones.names[destination]}
                if record.get("status") == "error":
                    rejected.append({**entry, "reason": record.get("message", "rejected")})
                else:
                    moved.append(entry)
                    self.interval_empty_km += self.zones.distance_km[origin, destination]
        self.moved += len(moved)
        self.empty_km += self.interval_empty_km
        return {"idle": stock.tolist(), "targets": targets.tolist(), "moved": moved, "rejected": rejected}

    def advance(self):
        events = []
        self.counts = {"match": 0, "pickup": 0, "dropoff": 0, "cancellation": 0}
        for step in range(self.rounds):
            batch = self.session.advance(self.decision_ticks // self.rounds, self.events)
            events += batch
            for key, value in self.ledger.apply(batch).items():
                self.counts[key] += value
            self.fleet.refresh()
            interval = self.decision * self.rounds + step + 1
            if interval < len(self.demand.requests):
                self._serve(interval)
        return events

    def update(self, events):
        now = self.session.current_tick
        self.fleet.refresh()  # The last round sent orders after its reading.
        self.terms = {"pickups": self.counts["pickup"], "abandoned": self.counts["cancellation"],
                      "waiting_min": self.ledger.waited(now - self.decision_ticks, now),
                      "empty_km": self.interval_empty_km}

    def observe(self):
        fleet = max(1, len(self.fleet.ids))
        waiting = np.bincount([self.ledger.requests[item]["origin"] for item in self.ledger.in_state(WAITING)],
                              minlength=len(self.zones))
        start = min(self.decision, self.max_decisions - 1) * self.rounds
        rates = self.demand.rates
        expected = np.zeros(len(self.zones)) if rates is None else \
            rates[start:start + self.rounds].mean(axis=0) * self.decision_seconds / 3600
        return {"idle": bounded(self.idle_by_zone() / fleet), "waiting": bounded(waiting / 10),
                "arriving": bounded(self.arriving_by_zone() / fleet), "expected_requests": bounded(expected / 10),
                "time": bounded([self.decision / self.max_decisions])}

    def episode_inputs(self):
        return [self.demand.requests, self.fleet.inputs()]

    def episode_log(self):
        return self.ledger.log()

    def order(self):
        return {"zones": list(self.zones.names), "taxis": len(self.fleet.ids)}

    def reward_terms(self):
        """Requests, request-minutes and kilometers driven empty to rebalance."""
        return self.terms

    def episode_metrics(self):
        if self.session is None:
            return {}
        return {**self.ledger.metrics(self.session.current_tick), "energy_kwh": self.fleet.energy_used(),
                "empty_km": float(self.empty_km), "moves": self.moved}
