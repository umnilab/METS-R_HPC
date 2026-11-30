"""Verified native policy clock/vehicle contracts, without simulator imports.

The policies below were trained/evaluated with 20 CARLA frames per second.
Their own frame skipping remains inside the policy; it is not a reason to run
CARLA at 10 Hz. Unknown/custom policies retain their caller's configuration.
"""
from __future__ import annotations

from dataclasses import dataclass
import functools
import math


@dataclass(frozen=True)
class PCLAControlProfile:
    ego_blueprint: str | None
    timestep: float


# Evidence paths are relative to the installed PCLA checkout. Blueprint None
# means the vehicle contract has not been verified, not that geometry is free.
# tfv3/config.py: dt=.05/action_repeat=2; tfv4/5 config: carla_fps=20;
# tfv6/lead/common/config_base.py: carla_fps=20; simlingo/config_simlingo.py.
# lav/lav_agent.py: FPS=20; wor/lbc_agent.py: dt=.05;
# tt/thinktwice_agent.py: EgoModel(dt=.05); minddrive: timestamp=step/20;
# carl/eval_agent.py: original_frame_rate=20; plant2 carla_garage/config.py.
# IF/NEAT/WOR native sensor declarations: IMU .05, speedometer 20 Hz.
# MindDrive uses Bench2Drive's fixed Lincoln 2020 ego, not a sampled car:
# https://github.com/Thinklab-SJTU/Bench2Drive/blob/main/leaderboard/leaderboard/scenarios/route_scenario.py#L129-L135
# Official MindDrive team_code/minddrive_b2d_agent.py uses this evaluator.
_CONTROL_PROFILES = {
    "lmdrive": PCLAControlProfile("vehicle.lincoln.mkz_2017", .05),
    "simlingo": PCLAControlProfile("vehicle.lincoln.mkz_2020", .05),
    "tfv3": PCLAControlProfile("vehicle.lincoln.mkz_2017", .05),
    "tfv4": PCLAControlProfile("vehicle.lincoln.mkz_2017", .05),
    "tfv5": PCLAControlProfile("vehicle.lincoln.mkz_2020", .05),
    "tfv6": PCLAControlProfile("vehicle.lincoln.mkz_2020", .05),
    "lav": PCLAControlProfile(None, .05),
    "lbc": PCLAControlProfile(None, .05),
    "wor": PCLAControlProfile(None, .05),
    "neat": PCLAControlProfile(None, .05),
    "if": PCLAControlProfile(None, .05),
    "tt": PCLAControlProfile("vehicle.lincoln.mkz_2017", .05),
    "minddrive": PCLAControlProfile("vehicle.lincoln.mkz_2020", .05),
    "carl": PCLAControlProfile(None, .05),
    "plant2": PCLAControlProfile(None, .05),
}


def control_profile(selector: str) -> PCLAControlProfile | None:
    """Return only source-verified contracts, including seeded selectors."""
    return _CONTROL_PROFILES.get(selector.split("_", 1)[0])


def validate_simulation_timestep(selector, timestep):
    """Check the Scenic clock too, even when the CARLA setting is correct."""
    profile = control_profile(selector)
    if profile is not None and (
        isinstance(timestep, bool) or not isinstance(timestep, (int, float))
        or not math.isfinite(timestep)
        or not math.isclose(timestep, profile.timestep, rel_tol=0, abs_tol=1e-9)
    ):
        raise RuntimeError(
            f"{selector} requires Scenic timestep={profile.timestep:g} (20 Hz); "
            f"got {timestep!r}. Both Scenic and CARLA must use the native control rate."
        )


def validate_world_contract(selector, client, actor):
    """Reject incompatible clocks before loading weights or creating sensors."""
    profile = control_profile(selector)
    if profile is None:
        return {"selector": selector, "status": "unverified"}
    world = client.get_world()
    settings = world.get_settings()
    actual = settings.fixed_delta_seconds
    if (not settings.synchronous_mode or isinstance(actual, bool)
            or not isinstance(actual, (int, float)) or not math.isfinite(actual)
            or not math.isclose(actual, profile.timestep, rel_tol=0, abs_tol=1e-9)):
        raise RuntimeError(
            f"{selector} requires synchronous CARLA with fixed_delta_seconds="
            f"{profile.timestep:g} (20 Hz); got synchronous_mode="
            f"{settings.synchronous_mode}, fixed_delta_seconds={actual!r}. "
            "Set Scenic timestep and the METS-R clock to 0.05 as well."
        )
    actual_blueprint = str(actor.type_id)
    if profile.ego_blueprint and actual_blueprint != profile.ego_blueprint:
        raise RuntimeError(
            f"{selector} requires ego_blueprint={profile.ego_blueprint!r}; "
            f"the spawned ego is {actual_blueprint!r}. Use the native vehicle "
            "so its camera placement and control dynamics match the policy."
        )
    return {"selector": selector, "status": "verified_clock",
            "synchronous_mode": True, "fixed_delta_seconds": actual,
            "ego_blueprint": actual_blueprint,
            "expected_ego_blueprint": profile.ego_blueprint,
            "vehicle_contract": "verified" if profile.ego_blueprint else "unverified"}


def install_provider_tick(pcla, contract):
    """Refresh native cached observations once per frame, without world.tick().

    PCLA updates GameTime but omits the evaluator's CarlaDataProvider callback.
    Without it, its registered ego retains velocity=0/location=None and its
    cached world actor list never includes subsequent traffic arrivals.
    """
    original = getattr(pcla, "get_action", None)
    function = getattr(original, "__func__", original)
    provider = getattr(function, "__globals__", {}).get("CarlaDataProvider")
    refresh = getattr(provider, "on_carla_tick", None)
    if not callable(refresh):
        # A custom host can own a different observation provider. Do not mutate
        # global modules or impose PCLA's internals on that host.
        contract["provider_tick"] = "not_exposed_by_host"
        return
    last_frame = None

    @functools.wraps(original)
    def get_action(*args, **kwargs):
        nonlocal last_frame
        snapshot = pcla.world.get_snapshot()
        if snapshot is None:
            raise RuntimeError("CARLA did not provide a snapshot for AV agent observations")
        contract["last_carla_frame"] = snapshot.frame
        if snapshot.frame != last_frame:
            refresh()
            last_frame = snapshot.frame
        return original(*args, **kwargs)

    pcla.get_action = get_action
    contract["provider_tick"] = "refreshed_before_action"
