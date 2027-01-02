"""TaxiDispatch-v0: match taxis with waiting requests."""

import gymnasium
import numpy as np

from .base import MetsrEnv, bounded, box
from .ride_hailing import MATCHED, WAITING, Demand, Fleet, Ledger, Roads, Zones, count_choices, dispatch


class TaxiDispatchEnv(MetsrEnv):
    """Give each idle taxi one of the waiting requests, or let it wait.

    The agent sees the ``visible_requests`` that have waited longest.
    ``action[i] = 0`` leaves taxi ``i`` alone, and ``k`` offers it the visible
    request that it can reach k-th fastest. When several taxis pick one
    request, the one that can be there first gets it and the others are
    refused. Taxis without an order park at the curb.
    """

    decision_seconds, horizon_seconds = 30.0, 3600.0
    reward_weights = {"pickups": 1.0, "waiting_min": -0.1, "abandoned": -2.0, "empty_km": -0.2}
    settings = {"simulation_zone_refresh_interval": 5}  # Seconds. Requests expire this close to their limit.

    def __init__(self, scenario=None, *, taxis_per_zone=(2, 1, 1, 2), visible_requests=6, requests_per_hour=100,
                 demand_swing=0.8, patience_seconds=300.0, zones=None, **settings):
        self.taxis_per_zone, self.visible_requests = tuple(taxis_per_zone), int(visible_requests)
        self.requests_per_hour, self.demand_swing = float(requests_per_hour), float(demand_swing)
        self.patience_seconds, self._wanted_zones = float(patience_seconds), zones
        super().__init__(scenario, **settings)

    def define_spaces(self):
        taxis, slots = sum(self.taxis_per_zone), self.visible_requests
        zones = count_choices(self.config, "zones", self._wanted_zones, len(self.taxis_per_zone))
        self.action_space = gymnasium.spaces.MultiDiscrete([slots + 1] * taxis)
        self.observation_space = gymnasium.spaces.Dict({
            # One row per taxi and one column per choice, fastest pickup first.
            **{name: box(0, 1, (taxis, slots)) for name in
               ("choice_mask", "pickup_time", "request_wait", "queue_position", "faster_taxis")},
            "idle": box(0, 1, (taxis,)), "taxi_zone": box(0, 1, (taxis, zones)), "queue": box(0, 1, (zones,)),
            "time": box(0, 1, (1,))})

    def setup(self, session):
        self.zones = Zones(session, self._wanted_zones)
        self.fleet = Fleet(session, self.zones, Roads(session), self.taxis_per_zone)

    def begin_episode(self, options):
        script = options.get("requests")
        self.demand = Demand.scripted(script, self.max_decisions, self.patience_seconds) if script is not None else \
            Demand(self.np_random, self.zones, self.max_decisions, self.decision_seconds, self.requests_per_hour,
                   swing=self.demand_swing, period_seconds=self.horizon_seconds, patience_seconds=self.patience_seconds)
        self.ledger = Ledger(self.session, self.zones, self.config.step_size, self.events)
        self.terms, self.empty_km, self.rejections, self.interval_empty_km = {}, 0.0, 0, 0.0
        self.fleet.restart()
        self.ledger.release(self.demand.requests[0], self.patience_seconds)
        self._look()

    def visible(self):
        """Return the IDs of the requests that the agent sees, longest waiting first."""
        return self.ledger.in_state(WAITING)[:self.visible_requests]

    def _look(self):
        """Find the trips from every idle taxi to every visible request and rank them."""
        roads = [self.ledger.requests[item]["road"] for item in self.visible()]
        seconds, self.pickup_meters = self.fleet.trips(roads, for_pickup=True)
        self.pickup_seconds = np.round(seconds, 3)
        self.choices = np.argsort(self.pickup_seconds, axis=1, kind="stable")

    def apply_action(self, action):
        visible, idle, seconds = self.visible(), self.fleet.idle(), self.pickup_seconds
        wishes, refused = {}, []
        for taxi, choice in enumerate(np.asarray(action).tolist()):
            if not choice:
                continue
            slot = int(self.choices[taxi, choice - 1]) if choice <= len(visible) else None
            reason = "taxi is busy" if not idle[taxi] else "no such request" if slot is None else \
                None if np.isfinite(seconds[taxi, slot]) else "no route"
            if reason is None:
                wishes.setdefault(slot, []).append(taxi)
            else:
                refused.append({"taxi": self.fleet.ids[taxi], "request": None, "reason": reason})
        pairs = []
        for slot, taxis in wishes.items():
            taxis.sort(key=lambda taxi: (seconds[taxi, slot], taxi))
            pairs.append((taxis[0], visible[slot]))
            refused += [{"taxi": self.fleet.ids[taxi], "request": visible[slot], "reason": "another taxi is faster"}
                        for taxi in taxis[1:]]
        accepted, rejected = dispatch(self.session, self.fleet, self.ledger, sorted(pairs))
        self.fleet.park(busy={taxi for taxi, _ in accepted})
        self.interval_empty_km = float(sum(self.pickup_meters[taxi, visible.index(request)]
                                           for taxi, request in accepted)) / 1000
        self.empty_km += self.interval_empty_km
        self.rejections += len(refused) + len(rejected)
        return {"dispatched": [(self.fleet.ids[taxi], request) for taxi, request in accepted],
                "refused": refused, "rejected": rejected}

    def update(self, events):
        counts = self.ledger.apply(events)
        self.fleet.refresh()
        now = self.session.current_tick
        self.terms = {"pickups": counts["pickup"], "abandoned": counts["cancellation"],
                      "waiting_min": self.ledger.waited(now - self.decision_ticks, now),
                      "empty_km": self.interval_empty_km}
        if self.decision + 1 < self.max_decisions:
            self.ledger.release(self.demand.requests[self.decision + 1], self.patience_seconds)
        self._look()

    def observe(self):
        visible, now, taxis = self.visible(), self.session.current_tick, len(self.fleet.ids)
        seconds, count = self.pickup_seconds, len(visible)
        waits = np.array([now - self.ledger.requests[item]["released"] for item in visible]) * self.config.step_size
        # A taxi wins a request over equally fast ones with a higher index.
        ahead = seconds[None] + np.arange(taxis)[:, None] * 1e-6
        faster = (ahead < np.swapaxes(ahead, 0, 1)).sum(axis=1)
        known = np.isfinite(np.take_along_axis(seconds, self.choices, axis=1))

        def ranked(values, missing=0.0):
            table = np.full((taxis, self.visible_requests), missing)
            values = np.broadcast_to(values, (taxis, count))
            table[:, :count] = np.where(known, np.take_along_axis(values, self.choices, axis=1), missing)
            return bounded(table)

        queue = np.bincount([self.ledger.requests[item]["origin"] for item in self.ledger.in_state(WAITING)],
                            minlength=len(self.zones))
        return {"choice_mask": ranked(1.0), "pickup_time": ranked(seconds / self.patience_seconds, 1.0),
                "request_wait": ranked(waits / self.patience_seconds),
                "queue_position": ranked(np.arange(count) / self.visible_requests, 1.0),
                "faster_taxis": ranked(faster / taxis, 1.0), "idle": self.fleet.idle().astype(np.float32),
                "taxi_zone": np.eye(len(self.zones), dtype=np.float32)[self.fleet.zone()],
                "queue": bounded(queue / 10), "time": bounded([self.decision / self.max_decisions])}

    def episode_inputs(self):
        return [self.demand.requests, self.fleet.inputs()]

    def episode_log(self):
        return self.ledger.log()

    def order(self):
        return {"zones": list(self.zones.names), "taxis": len(self.fleet.ids)}

    def reward_terms(self):
        """Pickups and abandonments are requests, waiting is request-minutes and empty distance is km."""
        return self.terms

    def episode_metrics(self):
        if self.session is None:
            return {}
        return {**self.ledger.metrics(self.session.current_tick), "energy_kwh": self.fleet.energy_used(),
                "empty_km": self.empty_km,
                "refused_choices": self.rejections, "matched_waiting": len(self.ledger.in_state(MATCHED))}
