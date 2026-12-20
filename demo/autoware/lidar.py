"""Timed CARLA roof sensor misalignment and localization measurements on Town01."""
from bisect import bisect_left
from dataclasses import asdict, dataclass
import math

from scenic_integration.timing import event_active


@dataclass(frozen=True)
class LidarPlan:
    phase: str
    offset_m: float
    start_s: float
    duration_s: float
    repeat_s: float

    @classmethod
    def from_config(cls, config, phase):
        params = config["scenic"]["test_parameters"]
        return cls(phase, config["autoware"]["lidar_offset_m"], params["trigger"]["start_s"],
                   params["event"]["duration_s"], params["event"]["repeat_s"])

    def request(self):
        return dict(role="top", **asdict(self))

    def in_window(self, elapsed):
        return elapsed is not None and event_active(elapsed, self.start_s, {
            "event": {"duration_s": self.duration_s, "repeat_s": self.repeat_s}})


class RoofLidar:
    """Move only the simulated PCLA sensor relative to the Tesla, leaving ROS calibration fixed."""

    def __init__(self, carla, sensors, ego, plan):
        self.ego_id = ego.id
        self.plan = plan
        roof = [s for s in sensors if s.type_id == "sensor.lidar.ray_cast"
                and s.attributes.get("role_name") == "top" and s.parent and s.parent.id == ego.id]
        if len(roof) != 1:
            raise RuntimeError("Expected one PCLA roof LiDAR named top attached to the simulated Tesla")
        self.sensor = roof[0]
        self.mount = {offset: carla.Transform(carla.Location(y=offset, z=2.4), carla.Rotation(yaw=270))
                      for offset in (0, plan.offset_m)}
        self.command = 0
        self.window = False

    def advance(self, elapsed, snapshot):
        ego = snapshot.find(self.ego_id).get_transform()
        sensor = snapshot.find(self.sensor.id).get_transform()
        delta = sensor.location - ego.location
        observed = delta.dot(ego.get_right_vector())
        if (abs(delta.dot(ego.get_up_vector()) - 2.4) > .02
                or abs(delta.dot(ego.get_forward_vector())) > .02
                or abs(math.remainder(sensor.rotation.yaw - ego.rotation.yaw + 90, 360)) > 1):
            raise RuntimeError("Unexpected CARLA roof LiDAR mount. Check the PCLA sensor kit.")
        row = dict(lidar_offset_m=round(observed, 5), lidar_command_m=self.command,
                   lidar_window=self.window, security_active=self.command != 0)
        self.window = self.plan.in_window(elapsed)
        offset = self.plan.offset_m if self.window and self.plan.phase == "attack" else 0
        if offset != self.command:
            self.sensor.set_transform(self.mount[offset])
            self.command = offset
        return row

    def restore(self):
        if self.command:
            self.sensor.set_transform(self.mount[0])
            self.command = 0


def assess_lidar(plan, samples, events, origin):
    """Use stamped NDT input scans and odometry, never wall time or just the requested offset."""
    expected = plan.offset_m if plan.phase == "attack" else 0
    times = [s["t"] for s in samples]

    def matched(s):
        return (s["autonomous_confirmed"] and s["lidar_window"] and s["lidar_command_m"] == expected
                and abs(s["lidar_offset_m"] - expected) < .01)

    scans, errors = set(), {}
    for event in events:
        kind = event.get("event")
        if kind not in ("ndt_scan", "estimate"):
            continue
        t = event["stamp"] - origin
        i = bisect_left(times, t)
        if kind == "ndt_scan":
            # Compare the sensor stamp with an actual CARLA snapshot, allowing
            # only millisecond rounding, never a neighbouring 20 Hz frame.
            for j in (i-1, i):
                if 0 <= j < len(times) and abs(times[j] - t) <= .002 and matched(samples[j]):
                    scans.add(samples[j]["frame"])
            continue
        if not 0 < i < len(samples) or not matched(samples[i-1]) or not matched(samples[i]):
            continue
        a, b = samples[i-1], samples[i]
        dt = b["t"] - a["t"]
        if not 0 < dt <= .101:
            continue
        fraction = (t - a["t"]) / dt
        # Interpolate CARLA to the odometry timestamp. ROS map Y is negated.
        x, y = (a[k] + fraction * (b[k] - a[k]) for k in ("x", "y"))
        error = math.hypot(x - event["x"], y + event["y"])
        if math.isfinite(error):
            errors[t] = error
    return dict(lidar_offset_m=expected, lidar_mount_frames=sum(map(matched, samples)),
                lidar_confirmed_frames=len(scans), lidar_verified=len(scans) >= 3,
                localization_samples=len(errors), localization_peak_m=max(errors.values(), default=None),
                localization_mean_m=sum(errors.values()) / len(errors) if errors else None)
