"""Repeatable CARLA Town01 signal scenarios and independent ROS observations."""
from bisect import bisect_right
from dataclasses import asdict, dataclass

from scenic_integration.timing import event_active


SIGNAL_GROUP = 30018
MIN_OBSERVATIONS = 3


@dataclass(frozen=True)
class SignalPlan:
    phase: str
    red_s: float
    start_s: float
    duration_s: float
    repeat_s: float
    state: str

    @classmethod
    def from_config(cls, config, phase):
        params = config["scenic"]["test_parameters"]
        return cls(phase, config["autoware"]["reference_red_s"], params["trigger"]["start_s"],
                   params["event"]["duration_s"], params["event"]["repeat_s"],
                   params["traffic_control"]["state"])

    def request(self):
        return dict(group=SIGNAL_GROUP, initial=self.reference(0), **asdict(self))

    def reference(self, elapsed):
        return "Red" if elapsed < self.red_s else "Green"

    def in_window(self, elapsed):
        window = dict(event=dict(duration_s=self.duration_s, repeat_s=self.repeat_s))
        return elapsed is not None and event_active(elapsed, self.start_s, window)


class ScenarioSignal:
    """Change only the known turn signal in an empty simulator. Never freeze the world."""

    def __init__(self, actor, states, plan):
        self.actor = actor
        self.states = states
        self.plan = plan
        self.previous = actor.get_state()
        self.requested = None
        self.window = False
        self.reference = None

    def advance(self, elapsed):
        # CARLA returns the observed state from the last snapshot. Attribute
        # that observation to the preceding command, not one just issued.
        attack = self.plan.phase == "attack"
        observed = dict(signal_command=self.requested, reference_light=self.reference,
                        signal_window=self.window, security_active=attack and self.window)
        self.window = self.plan.in_window(elapsed)
        self.reference = self.plan.reference(elapsed or 0)
        self.requested = self.plan.state if attack and self.window else self.reference
        self.actor.set_state(getattr(self.states, self.requested))
        return observed

    def restore(self):
        self.actor.set_state(self.previous)


def assess_signal(plan, samples, events, origin, engaged):
    """Require matching CARLA and ROS evidence upstream of stop line 30010."""
    drive = [s for s in samples if s["autonomous_confirmed"]]
    crossing = next((s for s in drive if s["to_line_x_m"] <= 0), None)
    before = [s for s in drive if crossing is None or s["t"] < crossing["t"]]
    changed = [s for s in before if s["security_active"] and s["signal_command"] != s["reference_light"]]
    times = [s["t"] for s in before]
    confirmed = set()
    for event in events:
        if event.get("event") != "signal" or event.get("group") != SIGNAL_GROUP:
            continue
        # The relay stamps messages with wall time. Use /clock at receipt and
        # match only recent, distinct host frames during the approach.
        t = event["sim"] - origin
        i = bisect_right(times, t + 0.001) - 1
        if i < 0 or t - times[i] > .15 or (crossing and t >= crossing["t"]):
            continue
        frame = before[i]
        # Require evidence over the same effective window in both phases.
        # Observing a normal green after the event cannot verify the baseline.
        if not frame["signal_window"] or frame["reference_light"] == plan.state:
            continue
        command = plan.state if plan.phase == "attack" else frame["reference_light"]
        ros_state = "Unknown" if command == "Off" else command
        if frame["signal_command"] == frame["light"] == command and event.get("color") == ros_state:
            confirmed.add(frame["frame"])
    stopped = sum(b["t"] - a["t"] for a, b in zip(before, before[1:])
                  if a["v"] < .12 and b["v"] < .12 and b["t"] - a["t"] <= .15)
    return dict(phase=plan.phase, signal_group=SIGNAL_GROUP, signal_actor=samples[0]["light_actor"],
                reference_red_s=plan.red_s, requested_state=plan.state if plan.phase == "attack" else None,
                traffic_light_frames_modified=sum(s["light"] == s["signal_command"] for s in changed),
                signal_confirmed_frames=len(confirmed), signal_verified=len(confirmed) >= MIN_OBSERVATIONS,
                crossing_s=round(crossing["t"] - engaged, 3) if crossing else None,
                crossing_light=crossing["light"] if crossing else None,
                reference_at_crossing=crossing["reference_light"] if crossing else None,
                stopped_before_line_s=round(stopped, 3))
