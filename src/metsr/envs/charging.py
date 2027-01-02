"""EVCharging-v0: decide when, where and how electric taxis charge while they serve demand."""

import gymnasium
import numpy as np

from ..errors import ConfigurationError, SimulationError
from ..scheduler import to_ticks
from ..utils.configuration import _read_property_values
from .base import MetsrEnv, bounded, box
from .ride_hailing import (
    TO_CHARGER, WAITING, Demand, Fleet, Ledger, Roads, Zones, assign_nearest, count_choices, dispatch,
)

LEVEL_2, DC_FAST = 0, 1
CHARGERS = ((LEVEL_2, "level 2"), (DC_FAST, "DC fast"))


class EVChargingEnv(MetsrEnv):
    """Send idle taxis to chargers, or keep them in service.

    ``action[i] = 0`` keeps taxi ``i`` in service. Other values pick a station
    and a charger type: ``1 + 2 * station + type``, where type 0 is Level 2 and
    1 is DC fast. A fixed rule gives each request to the idle taxi that can be
    there first, so policies differ only in charging. Batteries hold 12 kWh, much less than
    in a real taxi, so that charging matters within a three-hour episode. Energy
    that is missing at the end, compared with the start, costs the base price of
    fast charging. Draining the batteries therefore saves nothing.

    While this task controls charging, private EVs and buses do not charge on
    their own. The task sends them to a charger at the simulator's own recharge
    levels, and they continue their trip afterwards.
    """

    decision_seconds, horizon_seconds = 120.0, 10800.0
    reward_weights = {"pickups": 1.0, "abandoned": -1.0, "waiting_min": -0.05, "charging_cost": -1.0,
                      "missing_kwh": -0.5, "stranded": -5.0}
    settings = {"charging_taper_start_soc": 0.8, "charging_target_soc": 0.9, "simulation_zone_refresh_interval": 5,
                "simulation_charging_station_refresh_interval": 5}  # Intervals are in seconds.

    def __init__(self, scenario=None, *, taxis_per_zone=(2, 2, 2, 2), requests_per_hour=90, demand_swing=0.8,
                 patience_seconds=480.0, battery_kwh=12.0, initial_soc=0.6, dispatch_seconds=30.0, minimum_soc=0.12,
                 price_level_2=0.25, price_dc_fast=0.5, peak_price_factor=2.5, zones=None, stations=None, **settings):
        self.taxis_per_zone = tuple(taxis_per_zone)
        self.requests_per_hour, self.demand_swing = float(requests_per_hour), float(demand_swing)
        self.patience_seconds, self.dispatch_seconds = float(patience_seconds), float(dispatch_seconds)
        self.battery_kwh, self.initial_soc, self.minimum_soc = float(battery_kwh), float(initial_soc), float(minimum_soc)
        self.base_prices = {LEVEL_2: float(price_level_2), DC_FAST: float(price_dc_fast)}
        self.peak_price_factor, self._wanted_zones, self._wanted_stations = float(peak_price_factor), zones, stations
        super().__init__(scenario, **settings)
        round_ticks = to_ticks(self.dispatch_seconds, self.config.step_size, "dispatch_seconds")
        self.rounds, rest = divmod(self.decision_ticks, round_ticks)
        if rest:
            raise ConfigurationError("decision_seconds must be a multiple of dispatch_seconds")

    def define_spaces(self):
        taxis = sum(self.taxis_per_zone)
        count_choices(self.config, "zones", self._wanted_zones, len(self.taxis_per_zone))
        stations = count_choices(self.config, "charging_stations", self._wanted_stations)
        options = stations * len(CHARGERS)
        self.action_space = gymnasium.spaces.MultiDiscrete([1 + options] * taxis)
        self.observation_space = gymnasium.spaces.Dict({
            "soc": box(0, 1, (taxis,)), "idle": box(0, 1, (taxis,)), "charging": box(0, 1, (taxis,)),
            "station_time": box(0, 1, (taxis, stations)), "free_chargers": box(0, 1, (options,)),
            "queue": box(0, 1, (options,)), "price": box(0, 1, (len(CHARGERS),)), "next_price": box(0, 1, (len(CHARGERS),)),
            "waiting_requests": box(0, 1, (1,)), "time": box(0, 1, (1,))})

    def setup(self, session):
        self.zones = Zones(session, self._wanted_zones)
        roads = Roads(session)
        self.fleet = Fleet(session, self.zones, roads, self.taxis_per_zone, battery_capacity=self.battery_kwh,
                           initial_soc=self.initial_soc)
        known = {str(item): item for item in session.query_chargingStation()["chargingStationIds"]}
        known.update({str(name): identifier for name, identifier in session.stations.items()})
        self.station_names = [str(item) for item in self._wanted_stations or session.stations]
        missing = [name for name in self.station_names if name not in known]
        if missing:
            raise ConfigurationError(f"Unknown charging stations: {missing}")
        self.stations = tuple(known[name] for name in self.station_names)
        records = session.query_chargingStation(list(self.stations))["data"]
        self.station_roads = [roads.ends(record["x"], record["y"])[1] for record in records]
        self.capacity = np.array([[record["level2ChargerCount"], record["level3ChargerCount"]] for record in records])
        values = _read_property_values(session.run_dir / "data" / "Data.properties")
        self.recharge_kwh = {
            "private EVs": float(values["EV_BATTERY"]) * float(values["RECHARGE_LEVEL_LOW"]),
            "buses": float(values["BUS_BATTERY"]) * float(values["BUS_RECHARGE_LEVEL_LOW"])}

    # Prices and demand
    # -----------------

    def price(self, decision):
        """Price per kWh for each charger type. The peak covers the middle third of the episode."""
        fraction = (decision % self.max_decisions) / self.max_decisions
        factor = self.peak_price_factor if 1 / 3 <= fraction < 2 / 3 else 1.0
        return np.array([self.base_prices[kind] * factor for kind, _ in CHARGERS])

    def begin_episode(self, options):
        intervals = self.max_decisions * self.rounds
        script = options.get("requests")
        self.demand = Demand.scripted(script, intervals, self.patience_seconds) if script is not None else \
            Demand(self.np_random, self.zones, intervals, self.dispatch_seconds, self.requests_per_hour,
                   swing=self.demand_swing, period_seconds=self.horizon_seconds / 2,
                   patience_seconds=self.patience_seconds)
        self.ledger = Ledger(self.session, self.zones, self.config.step_size, self.events)
        self.fleet.restart()
        self.sent, self.charged_kwh, self.cost, self.visits, self.refused = {}, 0.0, 0.0, 0, 0
        self.terms, self.interval_cost, self.stranded = {}, 0.0, np.zeros(len(self.fleet.ids), bool)
        self.soc_low, self.first_kwh = float(self.fleet.battery.min() / self.battery_kwh), float(self.fleet.battery.sum())
        self._serve(0)
        self.fleet.refresh()
        self._read_stations()

    def _serve(self, interval):
        """Release requests, match them and park the rest. Taxis with a low battery get no orders."""
        self.ledger.release(self.demand.requests[interval], self.patience_seconds)
        available = self.fleet.idle() & (self.soc() > self.minimum_soc)
        pairs = assign_nearest(self.fleet, self.ledger, self.ledger.in_state(WAITING), available=available)
        accepted, _ = dispatch(self.session, self.fleet, self.ledger, pairs)
        self.assigned = {taxi for taxi, _ in accepted}
        self.fleet.park(busy=self.assigned)

    def soc(self):
        return self.fleet.battery / self.battery_kwh

    def _read_stations(self):
        records = self.session.query_chargingStation(list(self.stations))["data"]
        if len(records) != len(self.stations):
            raise SimulationError("The simulator returned an incomplete charging station list")
        self.free = np.array([[record["availableLevel2ChargerCount"], record["availableLevel3ChargerCount"]]
                              for record in records])
        self.queued = np.array([[record["level2QueueCount"], record["level3QueueCount"]] for record in records])

    # Decisions
    # ---------

    def apply_action(self, action):
        idle, orders, refused = self.fleet.idle(), [], []
        for taxi, choice in enumerate(np.asarray(action).tolist()):
            if not choice:
                continue
            station, kind = divmod(choice - 1, len(CHARGERS))
            if not idle[taxi]:
                refused.append({"taxi": self.fleet.ids[taxi], "reason": "taxi is busy"})
            elif self.soc()[taxi] >= self.config["charging_target_soc"]:
                refused.append({"taxi": self.fleet.ids[taxi], "reason": "battery is at the target level"})
            elif not self.capacity[station, kind]:
                refused.append({"taxi": self.fleet.ids[taxi], "reason": "the station has no such charger"})
            else:
                orders.append((taxi, station, kind))
        accepted = []
        if orders:
            reply = self.session.go_charging([self.fleet.ids[taxi] for taxi, _, _ in orders], False,
                                             [kind for _, _, kind in orders],
                                             [self.stations[station] for _, station, _ in orders])
            for (taxi, station, kind), record in zip(orders, reply["data"]):
                if record.get("status") == "error":
                    refused.append({"taxi": self.fleet.ids[taxi], "reason": record.get("errorCode") or record.get("message")})
                else:
                    accepted.append({"taxi": self.fleet.ids[taxi], "station": self.stations[station],
                                     "charger": CHARGERS[kind][1]})
                    self.sent[taxi] = kind
        self.visits += len(accepted)
        self.refused += len(refused)
        return {"sent": accepted, "refused": refused, "others_sent": self._charge_others()}

    def _charge_others(self):
        """Send private EVs and buses with a low battery to a charger. Returns how many went."""
        session, sent = self.session, {}
        for kind, private, identifiers in (
                ("private EVs", True, session.query_vehicle().get("privateVehicleIds")),
                ("buses", False, session.query_bus().get("busIds"))):
            if not identifiers:
                continue
            reply = session.query_vehicle(identifiers, private_veh=True) if private else session.query_bus(identifiers)
            low = [identifier for identifier, record in zip(identifiers, reply["data"])
                   if record.get("onRoad", True) and record.get("state") != TO_CHARGER
                   and record.get("battery", np.inf) < self.recharge_kwh[kind]]
            if low:
                reply = session.go_charging(low, private)
                sent[kind] = sum(record.get("status") != "error" for record in reply["data"])
        return sent

    def advance(self):
        """Advance in dispatch rounds. Battery gains at a charger are billed at the current price."""
        events, price = [], self.price(self.decision)
        self.interval_cost, self.counts = 0.0, {"match": 0, "pickup": 0, "dropoff": 0, "cancellation": 0}
        ticks = self.decision_ticks // self.rounds
        for step in range(self.rounds):
            before, plugged = self.fleet.battery.copy(), self._plugged()
            batch = self.session.advance(ticks, self.events)
            events += batch
            for key, value in self.ledger.apply(batch).items():
                self.counts[key] += value
            self.fleet.refresh()
            gained = np.where(plugged | self._plugged(), np.clip(self.fleet.battery - before, 0, None), 0)
            for taxi in np.flatnonzero(gained > 1e-9):
                self.charged_kwh += gained[taxi]
                self.interval_cost += gained[taxi] * price[self.sent.get(int(taxi), DC_FAST)]
            interval = self.decision * self.rounds + step + 1
            if interval < len(self.demand.requests):
                self._serve(interval)
        return events

    def _plugged(self):
        """Taxis at a charger or in its queue, which are off the road."""
        return np.array([record["state"] == TO_CHARGER and not record["onRoad"] for record in self.fleet.records])

    def update(self, events):
        now = self.session.current_tick
        self.fleet.refresh()  # The last round sent orders after its reading.
        self._read_stations()
        empty = self.soc() <= 0.01
        newly = empty & ~self.stranded
        self.stranded |= empty
        self.cost += self.interval_cost
        self.soc_low = min(self.soc_low, float(self.soc().min()))
        last = self.decision + 1 >= self.max_decisions
        self.terms = {"pickups": self.counts["pickup"], "abandoned": self.counts["cancellation"],
                      "waiting_min": self.ledger.waited(now - self.decision_ticks, now),
                      "charging_cost": self.interval_cost, "missing_kwh": self.missing_kwh() if last else 0.0,
                      "stranded": int(newly.sum())}

    def missing_kwh(self):
        """Energy that the fleet's batteries hold less than at the start of the episode."""
        return max(0.0, self.first_kwh - float(self.fleet.battery.sum()))

    def observe(self):
        seconds, _ = self.fleet.trips(self.station_roads)
        capacity = np.maximum(self.capacity, 1)
        top = max(self.base_prices.values()) * self.peak_price_factor
        return {"soc": bounded(self.soc()), "idle": self.fleet.idle().astype(np.float32),
                "charging": (self.fleet.states == TO_CHARGER).astype(np.float32),
                "station_time": bounded(seconds / 600),
                "free_chargers": bounded(self.free / capacity).ravel(), "queue": bounded(self.queued / 4).ravel(),
                "price": bounded(self.price(self.decision) / top),
                "next_price": bounded(self.price(min(self.decision + 5, self.max_decisions - 1)) / top),
                "waiting_requests": bounded([len(self.ledger.in_state(WAITING)) / 10]),
                "time": bounded([self.decision / self.max_decisions])}

    def episode_inputs(self):
        return [self.demand.requests, self.fleet.inputs()]

    def episode_log(self):
        return self.ledger.log()

    def order(self):
        return {"zones": list(self.zones.names), "taxis": len(self.fleet.ids), "stations": list(self.station_names)}

    def reward_terms(self):
        """Counts of requests, request-minutes, dollars, missing energy at the end, and newly empty taxis."""
        return self.terms

    def episode_metrics(self):
        if self.session is None:
            return {}
        return {**self.ledger.metrics(self.session.current_tick), "energy_kwh": self.fleet.energy_used(),
                "charging_visits": self.visits,
                "charged_kwh": float(self.charged_kwh), "charging_cost": float(self.cost), "missing_kwh": self.missing_kwh(),
                "mean_soc": float(self.soc().mean()), "lowest_soc": self.soc_low,
                "stranded": int(self.stranded.sum()), "refused_choices": self.refused}


def charger_choice(station, kind):
    """Return the action value for a station index and charger type."""
    return 1 + station * len(CHARGERS) + kind
