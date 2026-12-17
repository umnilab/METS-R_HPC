"""Coordinate and control helpers for the Alpamayo adapter only."""
import math


def rear_axle_offset(wheels, pose, *, calibration=None):
    """Return the ground-projected rear-axle midpoint in actor-local metres.

    CARLA 0.9.16 returns wheel centres in world centimetres. Measure once,
    after sensor warm-up, when the actor transform is available. Never use
    a guessed wheelbase or rely on the order of wheels in a blueprint.
    """
    import numpy as np

    if len(wheels) != 4:
        raise ValueError("Alpamayo requires a four-wheel CARLA vehicle")
    centers = np.array([[w.position.x, w.position.y, w.position.z] for w in wheels]) / 100.
    radii = np.array([w.radius for w in wheels]) / 100.
    # On Town12, spawning a hero can move Unreal's origin to a kilometre
    # tile. Wheel positions follow Unreal while the actor stays in global
    # CARLA coordinates. Recover only whole tile translations, leaving
    # sub-tile errors for the geometry checks below.
    tile = np.rint((pose[:2, 3] - centers[:, :2].mean(axis=0)) / 1000.) * 1000.
    centers[:, :2] += tile
    local = (centers - pose[:3, 3]) @ pose[:3, :3]
    local[:, 2] -= radii
    order = np.argsort(local[:, 0])
    rear, front = np.split(local[order], 2)
    separation = front[:, 0].mean() - rear[:, 0].mean()
    if (not np.isfinite(local).all() or not np.all((radii > 0.) & (radii < 2.))
            or not 1. < separation < 8. or np.abs(local).max() > 8.
            or any(abs(axle[0, 1] - axle[1, 1]) < .5 for axle in (front, rear))):
        raise ValueError("Invalid CARLA wheel geometry or inconsistent wheel and actor frames")
    if calibration is not None:
        calibration["wheel_origin_xy_m"] = tile.tolist()
        calibration["wheelbase_m"] = float(separation)
        calibration["front_track_m"] = float(abs(front[0, 1] - front[1, 1]))
        limits = [getattr(wheels[i], "max_steer_angle", None) for i in order[2:]]
        if all(isinstance(x, (float, int)) and 0 < x < 90 for x in limits):
            calibration["front_steer_limit_deg"] = float(min(limits))
    return rear.mean(axis=0)


def calibrate_steering(geometry, vehicle_type):
    """Record the normalized steering response for a measured four-wheel rig."""
    if "front_steer_limit_deg" not in geometry:
        raise ValueError("Curvature tracking requires valid front wheel steering limits")
    # 16 mirrored low-speed arcs in CARLA 0.9.16. Integrate travel at the
    # rear axle, then solve the inside wheel angle. Mean ratio was 0.948.
    geometry["steering_response"] = .95 if vehicle_type == "vehicle.mini.cooper_s_2021" else 1.


def pursuit_steer(ahead, right, geometry):
    """Normalize the inside wheel angle for an arc from the rear axle to the target."""
    length = geometry["wheelbase_m"]
    track = geometry["front_track_m"]
    limit = math.radians(geometry["front_steer_limit_deg"])
    # Bound sensitivity to centimetre-scale lateral noise as the plan stops.
    chord_sq = max(ahead**2 + right**2, (.4 * length)**2)
    curvature = 2. * right / chord_sq
    # The inside front wheel runs on a radius half a track narrower.
    angle = math.atan2(length * curvature, 1. - .5 * track * abs(curvature))
    return angle / (limit * geometry["steering_response"])


def sample_path(origin, path, step):
    """Linear interpolation in 0.1 s units. The first prediction is at step 1."""
    i = math.floor(step)
    a = path[i - 1] if i else origin
    if i == step:
        return a
    return tuple(x + (y - x) * (step - i) for x, y in zip(a, path[i]))


class TrajectoryPID:
    """Keep PCLA's speed PID and steering limits, with a plan-aware lateral PD."""

    def __init__(self, vehicle, carla, timestep):
        from leaderboard_codes.controller import PIDLongitudinalController

        self._speed = PIDLongitudinalController(vehicle, K_P=.5, K_I=.05, K_D=0., dt=timestep)
        self._carla = carla
        self._dt = timestep
        self._steer = float(vehicle.get_control().steer)
        self._bearing = None

    def run_step(self, speed_kmh, bearing, *, new_plan, pursuit=None):
        # Do not differentiate two bearings to targets on different plans.
        # Keep the longitudinal integral and steering slew state across replans.
        derivative = 0. if new_plan or self._bearing is None else (bearing - self._bearing) / self._dt
        self._bearing = bearing
        steer = 1.25 * bearing + .2 * derivative
        if pursuit is not None:
            # The calibration covers low speeds only. Blend back to the
            # original bearing controller between 3 and 5 m/s.
            weight = min(1., max(0., (5. - speed_kmh / 3.6) / 2.))
            steer += weight * (pursuit - steer)
        if not math.isfinite(steer):
            raise ValueError("Non-finite Alpamayo steering output")
        steer = max(self._steer - .1, min(self._steer + .1, steer))
        self._steer = max(-.8, min(.8, steer))
        acceleration = float(self._speed.run_step(speed_kmh))
        if not math.isfinite(acceleration):
            raise ValueError("Non-finite Alpamayo speed controller output")
        return self._carla.VehicleControl(throttle=max(0., min(.75, acceleration)),
                                          brake=max(0., min(1., -acceleration)),
                                          steer=self._steer)
