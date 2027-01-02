"""TrafficSignal-v0: choose the green phase at one junction."""

import gymnasium
import numpy as np

from ..errors import ConfigurationError, SimulationError
from ..scheduler import to_ticks
from .base import MetsrEnv, bounded, box

ARMS = ("N", "E", "S", "W")
TURNS = ("right", "through", "left")
# Exit arm for each approach and turn, for right-hand traffic.
EXITS = {(arm, turn): ARMS[(index + step) % 4]
         for index, arm in enumerate(ARMS) for turn, step in (("right", 3), ("through", 2), ("left", 1))}
MOVEMENTS = tuple(EXITS)
PHASES = (
    ("north-south through and right", tuple((arm, turn) for arm in "NS" for turn in ("right", "through"))),
    ("north-south left", (("N", "left"), ("S", "left"))),
    ("east-west through and right", tuple((arm, turn) for arm in "EW" for turn in ("right", "through"))),
    ("east-west left", (("E", "left"), ("W", "left"))),
)
# Through and right share a lane, so they queue together.
GROUPS = tuple((arm, left) for arm in ARMS for left in (False, True))
PHASE_GROUPS = ((0, 4), (1, 5), (2, 6), (3, 7))
# Measured on the bundled intersection with an empty road and a green light.
FREE_FLOW_SECONDS = {"right": 62.2, "through": 60.2, "left": 63.4}
QUEUE_SPEED_MPS = 5 / 3.6
SPEED_LIMIT_MPS = 13.89
HOLD_TICKS = 10_000_000  # Longer than any run, so a phase lasts until the next command.
GREEN, YELLOW, RED = 0, 1, 2


class PhaseController:
    """Hold one phase green and switch with exact yellow and all-red times.

    The simulator runs each change by itself once it is sent. A switch takes
    one command and its timing is exact to the tick.
    """

    def __init__(self, session, signals, yellow_ticks, all_red_ticks, min_green_ticks):
        self._session, self._signals = session, signals
        self.yellow, self.all_red, self.min_green = yellow_ticks, all_red_ticks, min_green_ticks
        self.phase, self.green_since = 0, 0

    @property
    def intergreen(self):
        return self.yellow + self.all_red

    def start(self, phase=0):
        """Show ``phase`` at once and hold everything else at red."""
        self.phase, self.green_since = phase, self._session.current_tick
        self._send({movement: (GREEN, 0) if movement in PHASES[phase][1] else (RED, 0) for movement in self._signals})

    def green_elapsed(self):
        """Ticks since the current green began. Negative during the change to it."""
        return self._session.current_tick - self.green_since

    def can_switch(self):
        return self.green_elapsed() >= self.min_green

    def request(self, phase):
        """Switch to ``phase`` when the minimum green has passed. Returns what happened."""
        if phase == self.phase:
            return "held"
        if not self.can_switch():
            return "minimum green" if self.green_elapsed() >= 0 else "changing"
        states = {movement: (YELLOW, 0) for movement in PHASES[self.phase][1]}
        # A red that has already lasted all but the intergreen turns green right after it.
        states.update({movement: (RED, HOLD_TICKS - self.intergreen) for movement in PHASES[phase][1]})
        self._send(states)
        self.phase, self.green_since = phase, self._session.current_tick + self.intergreen
        return "switched"

    def _send(self, states):
        identifiers = [self._signals[movement] for movement in states]
        reply = self._session.set_signal_phase_plan_ticks(
            identifiers, HOLD_TICKS, self.yellow, HOLD_TICKS, [state for state, _ in states.values()],
            [offset for _, offset in states.values()])
        rejected = [item for item in reply.get("data", []) if item.get("status") == "error"]
        if rejected or reply.get("status") == "error":
            raise SimulationError(f"The simulator rejected a signal change: {rejected or reply}")


class TrafficSignalEnv(MetsrEnv):
    """One signalized junction with four approaches and four protected phases.

    Each decision picks the phase to show. Picking the current phase extends
    it. Another phase starts after ``yellow_seconds`` and ``all_red_seconds``.
    A request before ``min_green_seconds`` is refused and the phase continues.
    """

    decision_seconds, horizon_seconds = 5.0, 1800.0
    reward_weights = {"queue_veh": -0.1, "switches": 0.0, "completed": 0.0}
    uses_requests = False
    track_exit_positions = False  # Counting exits only needs to know when a vehicle could leave.
    max_vehicles = 60  # Per approach lane, for scaling observations.
    free_flow_seconds = FREE_FLOW_SECONDS  # From the start of a trip to its end. Another junction needs its own.

    def __init__(self, scenario=None, *, vehicles_per_hour=1700, demand_swing=0.6, demand_period_seconds=900,
                 left_share=0.2, right_share=0.15, min_green_seconds=10.0, yellow_seconds=3.0, all_red_seconds=2.0,
                 **settings):
        self.vehicles_per_hour, self.demand_swing = float(vehicles_per_hour), float(demand_swing)
        self.demand_period_seconds = float(demand_period_seconds)
        self.turn_shares = {"right": right_share, "through": 1 - left_share - right_share, "left": left_share}
        if not 0 <= self.demand_swing <= 1 or min(self.turn_shares.values()) < 0 or self.vehicles_per_hour < 0:
            raise ConfigurationError("Demand must not be negative, and demand_swing and turn shares lie between 0 and 1")
        self._timing = min_green_seconds, yellow_seconds, all_red_seconds
        super().__init__(scenario, **settings)
        self._timing_ticks = tuple(to_ticks(value, self.config.step_size, name) for value, name in zip(
            self._timing, ("min_green_seconds", "yellow_seconds", "all_red_seconds")))
        if sum(self._timing_ticks[1:]) > self.decision_ticks:
            raise ConfigurationError("yellow_seconds plus all_red_seconds must fit in one decision interval")

    def define_spaces(self):
        groups = len(GROUPS)
        self.action_space = gymnasium.spaces.Discrete(len(PHASES))
        self.observation_space = gymnasium.spaces.Dict({
            "queue": box(0, 1, (groups,)), "approaching": box(0, 1, (groups,)), "exits": box(0, 1, (len(ARMS),)),
            "phase": box(0, 1, (len(PHASES),)), "timing": box(0, 1, (2,))})

    def encode_phase(self, phase):
        """Return the action that shows ``phase``."""
        return int(phase)

    def setup(self, session):
        upstream = [f"{arm}_in" for arm, _ in MOVEMENTS]
        downstream = [f"{exit_arm}_out" for exit_arm in EXITS.values()]
        reply = session.query_signal_between_roads(upstream, downstream)
        records = reply.get("data", [])
        if len(records) != len(MOVEMENTS) or any("signalId" not in record for record in records):
            raise ConfigurationError(
                f"{self.config.scenario or 'This network'} needs roads named N_in, N_out and so on, with a signal for "
                "every movement, as in the intersection scenario.")
        self.signals = {movement: record["signalId"] for movement, record in zip(MOVEMENTS, records)}

    # Demand
    # ------

    def begin_episode(self, options):
        steps, share = self.max_decisions, self.decision_seconds / 3600
        times = np.arange(steps) * self.decision_seconds
        # The two directions peak at different times, and each approach gets its own weight.
        shift = self.np_random.uniform(0, 2 * np.pi)
        wave = self.demand_swing * np.sin(2 * np.pi * times / self.demand_period_seconds + shift)
        weights = self.np_random.uniform(0.8, 1.2, 4)
        rates = np.zeros((steps, len(MOVEMENTS)))
        for index, (arm, turn) in enumerate(MOVEMENTS):
            direction = 1 + (wave if arm in "NS" else -wave)
            rates[:, index] = self.vehicles_per_hour / 4 * weights[ARMS.index(arm)] * self.turn_shares[turn] * direction
        arrivals = self.np_random.poisson(np.clip(rates, 0, None) * share)
        if options.get("arrivals") is not None:  # A scripted list of (decision, arm, turn).
            arrivals = np.zeros_like(arrivals)
            for decision, arm, turn in options["arrivals"]:
                arrivals[decision, MOVEMENTS.index((arm, turn))] += 1
        self.arrivals = [[MOVEMENTS[index] for index in self.np_random.permutation(np.repeat(np.arange(12), row))]
                         for row in arrivals]
        self.controller = PhaseController(self.session, self.signals, *self._timing_ticks[1:], self._timing_ticks[0])
        self.controller.start(int(options.get("phase", 0)))
        self.vehicles, self.records, self.delays, self._next_look = {}, {}, [], {}
        self.trips = []  # Vehicle, movement, and the times at which it entered and was seen to have left.
        self.released = self.completed = self.switches = 0
        self.interval = {"completed": 0, "switches": 0}
        self.queue_sum = 0.0
        self._release(0)
        self._locate()

    def _release(self, decision):
        """Send this interval's vehicles onto the approaches."""
        movements = self.arrivals[decision] if decision < len(self.arrivals) else []
        if not movements:
            return
        identifiers = list(range(self.released + 1, self.released + len(movements) + 1))
        reply = self.session.generate_trip_between_roads(
            identifiers, [f"{arm}_in" for arm, _ in movements], [f"{EXITS[item]}_out" for item in movements])
        failed = [item for item in reply["data"] if item.get("status") == "error"]
        if failed:
            raise SimulationError(f"The simulator could not add {len(failed)} vehicles: {failed[0]}")
        for identifier, movement in zip(identifiers, movements):
            self.vehicles[identifier] = (movement, self.session.time)
        self.released += len(movements)

    # Decisions
    # ---------

    def apply_action(self, action):
        outcome = self.controller.request(int(action))
        self.interval = {"completed": 0, "switches": int(outcome == "switched")}
        self.switches += self.interval["switches"]
        return {"requested": PHASES[int(action)][0], "showing": PHASES[self.controller.phase][0], "outcome": outcome}

    def update(self, events):
        self._locate()
        self.queue_sum += float(self.queue.sum())
        self._release(self.decision + 1)

    def _locate(self):
        """Find every vehicle, settle the ones that left and count the rest.

        A vehicle on an exit road keeps its record until it could have left.
        """
        now = self.session.current_tick
        identifiers = [item for item in self.vehicles if self._next_look.get(item, 0) <= now]
        if identifiers:
            reply = self.session.query_vehicle(identifiers, private_veh=True, transform_coords=True)
            if len(reply["data"]) != len(identifiers):
                raise SimulationError("The simulator returned an incomplete vehicle list")
            for identifier, record in zip(identifiers, reply["data"]):
                if record.get("status") == "error":
                    raise SimulationError(f"Vehicle {identifier} is missing: {record}")
                if record["state"] == -1 and not record["onRoad"]:
                    movement, released = self.vehicles.pop(identifier)
                    self.records.pop(identifier, None)
                    self._next_look.pop(identifier, None)
                    self.delays.append(max(0.0, self.session.time - released - self.free_flow_seconds[movement[1]]))
                    self.trips.append([identifier, *movement, released, self.session.time])
                    self.interval["completed"] += 1
                    self.completed += 1
                else:
                    self.records[identifier] = record
                    if not self.track_exit_positions and (record.get("segmentId") or "").endswith("_out") and record.get("distanceToSegmentEnd"):
                        seconds = record["distanceToSegmentEnd"] / SPEED_LIMIT_MPS
                        self._next_look[identifier] = now + int(seconds / self.config.step_size)
        self.queue, self.approaching = np.zeros(len(GROUPS)), np.zeros(len(GROUPS))
        self.exits = np.zeros(len(ARMS))
        for identifier, record in self.records.items():
            arm, turn = self.vehicles[identifier][0]
            if record.get("segmentType") == "connector":
                continue  # Crossing the junction.
            segment = record.get("segmentId") or ""
            if segment.endswith("_out"):
                self.exits[ARMS.index(segment[0])] += 1
            elif segment.endswith("_in") or not record["onRoad"]:
                group = GROUPS.index((arm, turn == "left"))
                queued = record["speed"] < QUEUE_SPEED_MPS
                (self.queue if queued else self.approaching)[group] += 1

    def observe(self):
        phase = np.zeros(len(PHASES), np.float32)
        phase[self.controller.phase] = 1
        elapsed = max(0, self.controller.green_elapsed()) * self.config.step_size
        return {"queue": bounded(self.queue / self.max_vehicles), "exits": bounded(self.exits / self.max_vehicles),
                "approaching": bounded(self.approaching / self.max_vehicles), "phase": phase,
                "timing": bounded([elapsed / 60, float(self.controller.can_switch())])}

    def episode_inputs(self):
        return self.arrivals

    def episode_log(self):
        """Return one row per vehicle. ``left_s`` is None for vehicles that are still on their way."""
        open_trips = [[identifier, *movement, released, None] for identifier, (movement, released) in self.vehicles.items()]
        return {"end_s": self.session.time, "free_flow_s": self.free_flow_seconds,
                "vehicles": {"columns": ["vehicle", "arm", "turn", "released_s", "left_s"], "rows": sorted(self.trips + open_trips)}}

    def order(self):
        return {"queue": [f"{arm} {'left' if left else 'through and right'}" for arm, left in GROUPS],
                "exits": list(ARMS), "phase": [name for name, _ in PHASES]}

    def reward_terms(self):
        """``queue_veh``: queued vehicles at the end of the interval. Others are counts in the interval."""
        return {"queue_veh": self.queue.sum(), **self.interval}

    def episode_metrics(self):
        """Delay is time beyond free flow, and includes vehicles that are still on their way."""
        waiting = [max(0.0, self.session.time - released - self.free_flow_seconds[movement[1]])
                   for movement, released in self.vehicles.values()] if self.session else []
        delays = self.delays + waiting
        return {"released": self.released, "completed": self.completed, "switches": self.switches,
                "mean_delay_s": float(np.mean(delays)) if delays else None,
                "mean_queue_veh": self.queue_sum / max(1, self.decision)}
