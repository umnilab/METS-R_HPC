"""ConnectedTrafficSignal-v0: choose the green phase from radio messages heard at the roadside."""

import json
import math

import gymnasium
import numpy as np

from ..errors import ConfigurationError
from ..recording import LAYOUT
from ..v2x import V2X, address, newest_messages
from .base import bounded, box
from .signals import ARMS, GROUPS, QUEUE_SPEED_MPS, SPEED_LIMIT_MPS, TrafficSignalEnv

MODES = ("monitor", "observe", "control")
RECEIVER = "station:roadside"
FIELDS = ("x", "y", "speed", "heading east", "heading north", "age")
_RANGE_M = 400.0  # Scales positions. The approaches end 400 m from the middle of the junction.
_STOP_LINE_M = 10.0
_LEFT_LANE_M = 3.2  # The left-turn lane lies between the center line and this distance from it.
_TASK_OPTIONS = ("traffic", "stations", "interval_s", "ego", "send_every")


def lane_of(x, y, heading_deg):
    """Return the index in ``GROUPS`` for a vehicle before the junction, or None for all others.

    ``heading_deg`` is clockwise from north. Left-turners have their own lane,
    so the position tells what a message does not say.
    """
    vertical = abs(y) > abs(x)
    arm = ("N" if y > 0 else "S") if vertical else ("E" if x > 0 else "W")
    along, side = (abs(y), abs(x)) if vertical else (abs(x), abs(y))
    heading = math.radians(heading_deg)
    if along < _STOP_LINE_M or x * math.sin(heading) + y * math.cos(heading) >= 0:
        return None
    return GROUPS.index((arm, side < _LEFT_LANE_M))


def queue_from_messages(observation):
    """Count slow vehicles per lane group from the message rows of one observation."""
    counts = np.zeros(len(GROUPS))
    for (x, y, speed, east, north, _), valid in zip(observation["messages"], observation["message_mask"]):
        if valid and speed * SPEED_LIMIT_MPS < QUEUE_SPEED_MPS:
            lane = lane_of(x * _RANGE_M, y * _RANGE_M, math.degrees(math.atan2(east, north)))
            if lane is not None:
                counts[lane] += 1
    return counts


class ConnectedTrafficSignalEnv(TrafficSignalEnv):
    """The junction of ``TrafficSignal-v0`` with a radio receiver at its center.

    ``mode="monitor"`` keeps the observations and actions of that task. The
    radio only collects evidence. With ``"observe"`` the policy sees its own
    signal and what the receiver has heard by now, nothing else. With
    ``"control"`` each action also sets how often vehicles send, as
    ``[phase, index into send_intervals_s]``.

    A row of ``messages`` is the newest message of one vehicle, at most
    ``expiry_s`` old, youngest first. ``radio`` holds :class:`metsr.V2X` options,
    for example ``{"backend": "veins", "penetration": 0.5}``. No backend has
    roadside units, so the receiver is a vehicle that never moves, 5 m above
    the ground. Its antenna and transmit power are those of a car.

    ``message_budget`` limits the messages of one decision interval. The
    reward uses the true queue. ``info["truth"]`` has it too, but observations
    do not. ``radio/decisions.jsonl`` lists the messages behind each decision.
    """

    reward_weights = {**TrafficSignalEnv.reward_weights, "messages": 0.0}
    track_exit_positions = True  # Vehicles can leave radio range before leaving the exit road.
    MESSAGE_PRICE = 0.0005  # Default weight of a message in control mode, so that silence has a value.

    def __init__(self, scenario=None, *, mode="observe", radio=None, send_interval_s=1.0, send_intervals_s=(1.0, 2.0, 5.0),
                 message_budget=None, max_messages=64, expiry_s=5.0, reward_weights=None, launch_options=None, **settings):
        if mode not in MODES:
            raise ConfigurationError(f"mode must be one of {', '.join(MODES)}, got {mode!r}")
        radio = {"backend": radio} if isinstance(radio, str) else dict(radio or {})
        taken = [name for name in _TASK_OPTIONS if radio.get(name) is not None]
        if taken or (launch_options or {}).get("v2x") is not None:
            raise ConfigurationError(f"This task sets up its own radio. Leave out {', '.join(taken) or 'v2x in launch_options'} "
                                     "and use radio= for the rest, for example radio={'backend': 'veins'}.")
        if message_budget is not None and (isinstance(message_budget, bool) or message_budget < 0):
            raise ConfigurationError(f"message_budget must not be negative, got {message_budget!r}")
        self.mode, self.message_budget = mode, message_budget
        self.send_intervals_s = tuple(map(float, send_intervals_s)) if mode == "control" else (float(send_interval_s),)
        self.max_messages, self.expiry_s = int(max_messages), float(expiry_s)
        self.radio_options = {"radius_m": 300.0, "max_vehicles": 200, "max_pairs": 400, **radio, "traffic": "stations",
                              "stations": {"roadside": (0.0, 0.0, 5.0)}, "interval_s": min(self.send_intervals_s)}
        if mode == "control":
            reward_weights = {"messages": -self.MESSAGE_PRICE, **(reward_weights or {})}
        super().__init__(scenario, reward_weights=reward_weights, launch_options=launch_options, **settings)
        self._every = [self._exchanges(value) for value in self.send_intervals_s]
        V2X(**self.radio_options).check(self.config)
        start = self._launch
        self._launch = lambda seed: start(seed, v2x=V2X(**self.radio_options))
        self.add_listener(self._log_decision)

    def _exchanges(self, interval_s):
        """Convert a sending interval to radio exchanges."""
        base = self.radio_options["interval_s"]
        every = round(interval_s / base)
        if every < 1 or abs(every * base - interval_s) > 1e-9 or interval_s > self.decision_seconds:
            raise ConfigurationError(f"Sending every {interval_s:g} s does not work here. Use a multiple of the shortest interval, "
                                     f"{base:g} s, up to one decision interval, {self.decision_seconds:g} s.")
        return every

    def define_spaces(self):
        super().define_spaces()
        if self.mode == "monitor":
            return
        own = self.observation_space.spaces
        self.observation_space = gymnasium.spaces.Dict({
            "messages": box(-1, 1, (self.max_messages, len(FIELDS))), "message_mask": box(0, 1, (self.max_messages,)),
            "heard_queue": box(0, 1, (len(GROUPS),)), "heard_approaching": box(0, 1, (len(GROUPS),)),
            "phase": own["phase"], "timing": own["timing"]})
        if self.mode == "control":
            self.action_space = gymnasium.spaces.MultiDiscrete([self.action_space.n, len(self.send_intervals_s)])

    def encode_phase(self, phase):
        """Return the action that shows ``phase`` and leaves messages at the shortest interval."""
        return np.array([phase, 0]) if self.mode == "control" else int(phase)

    # Episode
    # -------

    def begin_episode(self, options):
        super().begin_episode(options)
        self._check_capacity()
        self.radio = self.session.radio
        self.radio.send_every, self.radio.budget = self._every[0], self.message_budget
        self.known, self._listened_s = {}, None
        self._listen()
        self._counted = {"messages": 0, "lost": 0}
        self.interval.update(messages=0)

    def _check_capacity(self):
        """A cellular bridge has a fixed number of devices, and a device keeps its vehicle for the whole episode."""
        if not self.radio_options.get("backend", "").startswith("sim5g_"):
            return
        radio = self.session.radio
        equipped = sum(radio.equipped((True, number + 1)) for number in range(sum(map(len, self.arrivals))))
        if equipped >= radio.num_vehicles:
            raise ConfigurationError(
                f"This episode has {equipped} vehicles with a radio, but the bridge has {radio.num_vehicles} devices, one of them "
                f"at the roadside. Set num_vehicles={equipped + 1} in radio=, lower penetration, or shorten horizon_seconds.")

    def apply_action(self, action):
        phase, choice = (int(action[0]), int(action[1])) if self.mode == "control" else (int(action), 0)
        applied = super().apply_action(phase)
        self.radio.send_every, self.radio.budget = self._every[choice], self.message_budget
        return {**applied, "send_interval_s": self.send_intervals_s[choice]}

    def update(self, events):
        super().update(events)
        self._listen()
        counts = self.radio.counts
        self.interval["messages"] = counts["requested"] - counts["manual"] - self._counted["messages"]
        self._counted["messages"] += self.interval["messages"]

    def _listen(self):
        """Read the receiver's inbox. Only packets that have arrived by now are in it."""
        now = self.session.time
        fresh = self.radio.inbox(RECEIVER, since_s=self._listened_s)
        self.known = newest_messages([*self.known.values(), *fresh], now, self.expiry_s)
        self._listened_s = now

    def observe(self):
        if self.mode == "monitor":
            return super().observe()
        now, own = self.session.time, super().observe()
        rows = np.zeros((self.max_messages, len(FIELDS)), np.float32)
        mask, queue, approaching = np.zeros(self.max_messages, np.float32), np.zeros(len(GROUPS)), np.zeros(len(GROUPS))
        packets = sorted(self.known.values(), key=lambda packet: (-packet.sent_s, packet.sender))
        for index, packet in enumerate(packets):
            # A radio delivers a message unchanged or not at all.
            message = packet.payload
            x, y, speed, heading = message["x"], message["y"], message["speed_mps"], message["heading_deg"]
            lane = lane_of(x, y, heading)
            if lane is not None:
                (queue if speed < QUEUE_SPEED_MPS else approaching)[lane] += 1
            if index < self.max_messages:
                angle = math.radians(heading)
                rows[index] = (x / _RANGE_M, y / _RANGE_M, speed / SPEED_LIMIT_MPS, math.sin(angle), math.cos(angle),
                               (now - packet.sent_s) / self.expiry_s)
                mask[index] = 1
        return {"messages": bounded(rows, -1), "message_mask": mask, "heard_queue": bounded(queue / self.max_vehicles),
                "heard_approaching": bounded(approaching / self.max_vehicles), "phase": own["phase"], "timing": own["timing"]}

    # Evidence
    # --------

    def _info(self, terms, applied, first_tick):
        """``truth`` is for evaluation only. A policy must not read it."""
        info = super()._info(terms, applied, first_tick)
        summary = self.radio.summary()
        info["truth"] = {"queue": self.queue.astype(int).tolist(), "approaching": self.approaching.astype(int).tolist()}
        info["radio"] = {name: summary[name] for name in ("backend", "modeled", "state", "error", "pending", "duplicates", "late",
                                                          "manual_messages")}
        return info

    def _log_decision(self, kind, observation, action, reward, info):
        run_dir = self.session.run_dir
        if run_dir is None:
            return
        row = {"episode": self.episode, "epoch": self.session.epoch, "decision": info["decision"], "time_s": round(self.session.time, 9),
               "action": None if action is None else np.asarray(action).tolist(), "reward": reward, "reward_terms": info["reward_terms"],
               "known": sorted(packet.id for packet in self.known.values()), "manual_messages": info["radio"]["manual_messages"],
               "truth": info["truth"]}
        with open(run_dir / LAYOUT["radio"] / "decisions.jsonl", "a", encoding="utf-8", newline="\n") as file:
            file.write(json.dumps(row) + "\n")

    def order(self):
        extra = {} if self.mode == "monitor" else {"messages": list(FIELDS), "send_intervals_s": list(self.send_intervals_s)}
        return {**super().order(), **extra}

    def episode_metrics(self):
        """Adds what the radio did: a delivery rate over resolved packets, and the share of vehicles near the junction it knew."""
        metrics = super().episode_metrics()
        radio = self.session.radio if self.session else None
        if radio is None:
            return metrics
        summary = radio.summary()
        near = {address((True, identifier)) for identifier, record in self.records.items()
                if record["onRoad"] and math.hypot(record["x"], record["y"]) <= radio.radius_m}
        known_share = len(near.intersection(self.known)) / len(near) if near else None
        return {**metrics, "messages": summary["requested_deliveries"], "received": summary["received"], "lost": summary["dropped"],
                "suppressed": summary["suppressed"], "delivery_rate": summary["delivery_rate"],
                "latency_p95_ms": summary["latency_p95_ms"], "known_share": known_share}
