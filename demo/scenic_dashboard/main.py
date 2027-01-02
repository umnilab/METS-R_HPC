"""METS-R Scenic co-simulation integration with CARLA and PCLA.

Run this file in the existing Scenic/PCLA environment. The configuration dashboard
opens immediately; CARLA, Scenic and PCLA are imported only in a confirmed worker.
Each batch has its own configuration, logs, trajectories and analysis snapshots.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from datetime import datetime, timezone
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import mimetypes
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import threading
from typing import Any
from urllib.parse import parse_qs, quote, unquote, urlsplit
import webbrowser

from metsr import datasets, resources
from metsr.demo import scenic_dashboard
from scenic_integration.config import (
    SAFETY_SCENARIOS, SECURITY_SCENARIOS, resolve_test_parameters, validate_test_modes,
)
from scenic_integration.demand import demand_budget
from scenic_integration import alpamayo2_edge
from metsr.demo.autoware import run as autoware
from scenic_integration.impromptu_vla import (
    DEFAULT_SETTINGS as IMPROMPTU_DEFAULTS, validate_settings as validate_impromptu_settings,
)
from metsr.demo.scenic_dashboard.support.agent_catalog import (
    camera_compatibility_error, control_profile, pcla_catalog, unsupported_agent_error,
)
from metsr.utils.dashboard.traffic import TRAFFIC_PATTERNS
from metsr.utils.dashboard.v2x import V2X_BACKENDS

ASSETS = Path(scenic_dashboard.__file__).resolve().parent
DASHBOARD_PANEL_KEYS = ("live_analysis", "network_traffic", "live_v2x")
WEATHER_PRESETS = (
    "ClearNoon", "CloudyNoon", "WetNoon", "WetCloudyNoon", "SoftRainNoon",
    "MidRainyNoon", "HardRainNoon", "ClearSunset", "CloudySunset", "WetSunset",
    "WetCloudySunset", "SoftRainSunset", "MidRainSunset", "HardRainSunset",
)


def default_config() -> dict[str, Any]:
    road = resources.data_root() / "CARLA/Town12/facility/road"
    if not road.is_dir():
        road = datasets.cache_dir() / "carla-town12/CARLA/Town12/facility/road"
    return {
        "scenic": {
            "mobility_demand_rate": 2.0, "traffic_pattern": "uniform",
            # Retained for saved configurations using the original finite flow.
            # A non-null mobility_demand_rate takes precedence over both values.
            "num_commuters": 100, "spawn_interval_s": 0.5, "length": 60,
            "timestep": 0.05, "bubble_size": 100, "allow_bubble_spawns": False,
            "background_tracking_hz": -1,
            "weather": "ClearNoon",
            "seed": 33, "ego_controller": "autopilot",
            "pcla_agent": "tfv6_visiononly", "pcla_route": None,
            "safety_scenario": "none", "security_scenario": "none",
            "test_parameters": resolve_test_parameters({
                "trigger": {"start_s": 0}, "event": {"duration_s": 60.05},
                "stop_sign": {
                    "mode": "custom_text", "text": "GOAT",
                    "background_rgb": [0, 0, 255],
                },
            }),
            "attack_behavior": "none", "attack_target": "ego", "attack_start_s": 5.0,
            "attack_duration_s": 1.0, "attack_period_s": 5.0,
            "initial_pose": None, "local_commuter_poses": [],
        },
        "experiment": {
            "rounds": 1, "paired": False, "stop_sign_indices": [],
            "candidate_offset": 0, "candidate_limit": 3,
            "approach_distance_m": 35.0, "local_commuters": 8,
            "free_flow_speed_mps": 13.4,
        },
        "v2x": {
            "enabled": False, "backend": "sim5g_pc5", "host": "127.0.0.1", "port": 9099,
            "connect_timeout_s": 10.0, "request_timeout_s": 30.0,
            "every_n_steps": 2, "max_vehicles": 80, "max_messages": 240,
            "traffic_mode": "ego_neighbors", "neighbor_count": 8,
            "radius_m": 300.0, "continuous": True,
            "process_mode": "auto", "bridge_dir": "", "managed_command": [],
            "managed_num_vehicles": 64, "enb_position_m": [450.0, -4500.0, 395.0],
            "shutdown_timeout_s": 5.0,
            # Accepted for old saved configs; backend now determines the exact
            # implementation required, regardless of this deprecated flag.
            "require_simu5g": True,
        },
        "recording": {"enabled": False, "fps": 10.0, "output_dir": "", "metsr_run": False},
        "dashboard": {"live_analysis": True, "network_traffic": True, "live_v2x": False},
        "profiling": {"enabled": False},
        "diagnostics": {"enabled": False, "sample_hz": 5.0},
        "performance": {"live_visuals": True, "display_hz": 2.0, "camera_hz": 10.0},
        "impromptu_vla": deepcopy(IMPROMPTU_DEFAULTS),
        "alpamayo2_edge": deepcopy(alpamayo2_edge.DEFAULT_SETTINGS),
        "autoware": {"route": "right", "container": autoware.DEFAULT_CONTAINER,
                     "reference_red_s": 16.0, "lidar_offset_m": 0.30},
        "connection": {
            "carla_host": "127.0.0.1", "carla_port": 2000, "carla_timeout_s": 300.0,
            "metsr_host": "localhost", "metsr_port": 4000,
            "metsr_client_timestep": 0.05, "metsr_sim_dir": "",
            "pcla_dir": os.environ.get("PCLA_HOME", ""),
            "opendrive_map": str(road / "Town12.xodr"),
            "sumo_map": str(road / "Town12.net.xml"),
            "viz_stream_host": "0.0.0.0", "viz_stream_port": 8769,
            "metsr_viz_port": 8080, "route_min_distance_m": 250.0,
            "viz_url": "https://umnilab.github.io/METSR_VIS/",
        },
    }


def _merge(base: dict, updates: dict, prefix: str = "") -> dict:
    if not isinstance(updates, dict):
        raise ValueError(f"{prefix or 'configuration'} must be a JSON object")
    result = deepcopy(base)
    for key, value in updates.items():
        name = f"{prefix}.{key}" if prefix else key
        if key not in base:
            raise ValueError(f"Unknown setting: {name}")
        result[key] = _merge(base[key], value, name) if isinstance(base[key], dict) else deepcopy(value)
    return result


def _number(value: Any, label: str, minimum: float = 0, *, integer: bool = False,
            positive: bool = False, maximum: float | None = None) -> None:
    try:
        finite = isinstance(value, (int, float)) and math.isfinite(value)
    except OverflowError:
        finite = False
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not finite or (integer and not isinstance(value, int))
            or value < minimum or (positive and value <= 0)
            or (maximum is not None and value > maximum)):
        kind = "integer" if integer else "number"
        bound = "greater than zero" if positive else f"at least {minimum}"
        raise ValueError(f"{label} must be a finite {kind} {bound}"
                         + (f" and at most {maximum}" if maximum is not None else ""))


def _pose(value: Any, label: str, sizes: tuple[int, ...]) -> None:
    if not isinstance(value, list) or len(value) not in sizes:
        raise ValueError(f"{label} must be an array of {sizes} coordinates")
    for item in value:
        _number(item, label, minimum=-float("inf"))


def _background_tracking_frequency(value: Any, timestep: float) -> None:
    if isinstance(value, (int, float)) and not isinstance(value, bool) and value == -1:
        return
    maximum = 1 / timestep
    try:
        _number(value, "background_tracking_hz", positive=True, maximum=maximum)
    except ValueError:
        raise ValueError("background_tracking_hz must be -1 (off) or a finite number "
                         f"greater than zero and at most {maximum}") from None


def validate_config(raw: dict) -> dict:
    """Validate before launching; no simulator imports or connections required."""
    defaults = default_config()
    if isinstance(raw, dict) and isinstance(raw.get("scenic"), dict):
        raw = deepcopy(raw)
        old_flow = raw["scenic"]
        if old_flow.get("ego_controller") == "autoware":
            defaults["scenic"].update(mobility_demand_rate=0, num_commuters=0, length=autoware.DRIVE_SECONDS)
            lidar_trial = old_flow.get("security_scenario") == "sensor_spoofing"
            defaults["scenic"]["test_parameters"]["trigger"]["start_s"] = 6.0 if lidar_trial else 0.0
            defaults["scenic"]["test_parameters"]["event"]["duration_s"] = 6.0 if lidar_trial else 16.0
        # An agent selector may be retained while autopilot is selected. Only an
        # explicit ego_controller overrides the current controller default;
        # older pcla_agent values must not silently re-enable AV model loading.
        if "track_all_background_vehicles" in old_flow:
            legacy = old_flow.pop("track_all_background_vehicles")
            if not isinstance(legacy, bool):
                raise ValueError("track_all_background_vehicles must be a boolean")
            timestep = old_flow.get("timestep", defaults["scenic"]["timestep"])
            _number(timestep, "timestep", positive=True)
            legacy_frequency = 1 / timestep if legacy else defaults["scenic"]["background_tracking_hz"]
            if "background_tracking_hz" in old_flow:
                frequency = old_flow["background_tracking_hz"]
                _background_tracking_frequency(frequency, timestep)
                if not math.isclose(frequency, legacy_frequency, rel_tol=1e-9, abs_tol=1e-12):
                    raise ValueError("background_tracking_hz conflicts with legacy track_all_background_vehicles; "
                                     "remove the legacy flag and specify the desired frequency")
            else:
                old_flow["background_tracking_hz"] = legacy_frequency
        if ("mobility_demand_rate" not in old_flow
                and any(key in old_flow for key in ("num_commuters", "spawn_interval_s"))):
            raw["scenic"]["mobility_demand_rate"] = None
    config = _merge(defaults, raw)
    if "live_v2x" not in raw.get("dashboard", {}):
        config["dashboard"]["live_v2x"] = config["v2x"]["enabled"]
    config["impromptu_vla"] = validate_impromptu_settings(config["impromptu_vla"])
    config["alpamayo2_edge"] = alpamayo2_edge.validate_settings(config["alpamayo2_edge"])
    scenic, exp, conn = (config[name] for name in ("scenic", "experiment", "connection"))
    _number(exp["free_flow_speed_mps"], "free_flow_speed_mps", positive=True)
    v2x, recording = config["v2x"], config["recording"]
    if scenic["ego_controller"] not in ("pcla", "autopilot", "autoware"):
        raise ValueError("ego_controller must be pcla, autopilot or autoware")
    options = config["autoware"]
    autoware.validate_options(options["route"], options["container"], options["reference_red_s"])
    _number(options["lidar_offset_m"], "Autoware lidar_offset_m", minimum=-.8, maximum=.8)
    lidar_trial = scenic["ego_controller"] == "autoware" and scenic["security_scenario"] == "sensor_spoofing"
    if scenic["ego_controller"] == "autoware":
        # The Town01 trial runs outside the Town12 Scenic/METS-R clock.
        signal_trial = scenic["security_scenario"] == "traffic_control_spoofing"
        if scenic["security_scenario"] not in ("none", "traffic_control_spoofing", "sensor_spoofing"):
            raise ValueError("Autoware supports the Town01 roof LiDAR and traffic-light tests. Its signal relay "
                             "uses CARLA states and bypasses camera classification.")
        if lidar_trial and (options["route"] != "straight" or abs(options["lidar_offset_m"]) < .05):
            raise ValueError("Autoware requires the straight route and a lateral LiDAR offset of 0.05 to 0.8 m in magnitude")
        if signal_trial and config["autoware"]["route"] != "right":
            raise ValueError("Autoware traffic-light trials require the signalized right turn")
        if (scenic["safety_scenario"] != "none"
                or scenic["attack_behavior"] != "none" or scenic["initial_pose"] is not None
                or scenic["pcla_route"] or scenic["local_commuter_poses"]
                or scenic["mobility_demand_rate"] or scenic["num_commuters"]
                or (not (signal_trial or lidar_trial) and (exp["paired"] or exp["rounds"] != 1)) or exp["stop_sign_indices"]
                or v2x["enabled"] or recording["enabled"] or recording["metsr_run"] or config["diagnostics"]["enabled"]):
            raise ValueError("Autoware requires empty Town01 with a built-in route and no V2X, recording "
                             "or Scenic hazards. Pairing and repeats require a LiDAR or traffic-light trial.")
        if (scenic["timestep"] != 0.05 or conn["carla_port"] != 2000
                or scenic["length"] != autoware.DRIVE_SECONDS):
            raise ValueError("Autoware requires the Town01 bridge on port 2000 at 20 Hz "
                             "with a 90-second drive budget")
        scenic["pcla_agent"] = "autoware_v1"
    for key in ("num_commuters", "seed"):
        _number(scenic[key], key, integer=True, maximum=2**32 - 1 if key == "seed" else None)
    for key in ("length", "spawn_interval_s", "timestep", "bubble_size",
                "attack_duration_s", "attack_period_s"):
        _number(scenic[key], key, positive=True)
    _background_tracking_frequency(scenic["background_tracking_hz"], scenic["timestep"])
    _number(config["performance"]["display_hz"], "performance.display_hz", minimum=.1, maximum=60)
    _number(config["performance"]["camera_hz"], "performance.camera_hz", minimum=.1, maximum=60)
    _number(config["diagnostics"]["sample_hz"], "diagnostics.sample_hz",
            minimum=.1, maximum=1.0 / scenic["timestep"])
    if scenic["traffic_pattern"] not in TRAFFIC_PATTERNS:
        raise ValueError(f"traffic_pattern must be one of {TRAFFIC_PATTERNS}")
    if scenic["weather"] not in WEATHER_PRESETS:
        raise ValueError(f"weather must be one of {WEATHER_PRESETS}")
    demand_rate = scenic["mobility_demand_rate"]
    commuter_budget = scenic["num_commuters"]
    if demand_rate is not None:
        _number(demand_rate, "mobility_demand_rate")
        _number(demand_rate * scenic["length"], "mobility_demand_rate * length")
        commuter_budget = demand_budget(demand_rate, scenic["length"])
        if scenic["local_commuter_poses"]:
            raise ValueError("local_commuter_poses must be empty when mobility_demand_rate is set; "
                             "traffic_pattern controls all background origins")
    elif scenic["traffic_pattern"] != "uniform":
        raise ValueError("Select a mobility_demand_rate to use a city-center traffic pattern")
    _number(scenic["attack_start_s"], "attack_start_s")
    if scenic["attack_duration_s"] > scenic["attack_period_s"]:
        raise ValueError("attack_duration_s must not exceed attack_period_s")
    for group, key in ((scenic, "allow_bubble_spawns"), (exp, "paired"),
                       (v2x, "enabled"), (v2x, "require_simu5g"), (v2x, "continuous"),
                       (recording, "enabled"), (recording, "metsr_run"), (config["profiling"], "enabled"),
                       (config["diagnostics"], "enabled"),
                       (config["performance"], "live_visuals"),
                       *((config["dashboard"], key) for key in DASHBOARD_PANEL_KEYS)):
        if not isinstance(group[key], bool):
            raise ValueError(f"{key} must be a boolean")
    if not v2x["enabled"]:
        config["dashboard"]["live_v2x"] = False
    for key, choices in (("safety_scenario", SAFETY_SCENARIOS),
                         ("security_scenario", SECURITY_SCENARIOS),
                         ("attack_behavior", ("none", "periodic_brake"))):
        if scenic[key] not in choices:
            raise ValueError(f"{key} must be one of {choices}")
    target = scenic["attack_target"]
    valid_target = (isinstance(target, str) and target.startswith("car_")
                    and target[4:].isascii() and target[4:].isdigit()
                    and str(int(target[4:])) == target[4:]
                    and int(target[4:]) < commuter_budget)
    if target != "ego" and not valid_target:
        raise ValueError("attack_target must be ego or an existing commuter such as car_0")
    if scenic["ego_controller"] == "pcla":
        if not isinstance(scenic["pcla_agent"], str) or not scenic["pcla_agent"].strip():
            raise ValueError("pcla_agent must name an installed AV agent")
        if scenic["pcla_agent"] == "all":
            raise ValueError("Select a single AV agent for this batch")
        unsupported = unsupported_agent_error(scenic["pcla_agent"])
        if unsupported:
            raise ValueError(unsupported)
        if (scenic["pcla_agent"] == "impromptu_vla"
                and config["impromptu_vla"]["inference_interval_s"] < scenic["timestep"]):
            raise ValueError("Impromptu-VLA inference_interval_s must be at least the simulation timestep")
        if scenic["pcla_agent"] == "alpamayo2_edge":
            alpamayo2_edge.ticks_per_sample(scenic["timestep"])
            model = config["alpamayo2_edge"]
            if model["warmup_mode"] == "settled" and model["warmup_speed_mps"] > 0 and scenic["length"] <= 5:
                raise ValueError("Alpamayo 2 Edge needs a run longer than 5 seconds to allow for a settled warm-up")
            if scenic["length"] <= model["warmup_duration_s"]:
                raise ValueError(f"Alpamayo 2 Edge needs a run longer than {model['warmup_duration_s']:g} seconds "
                                 "to collect camera history")
            if scenic["security_scenario"] == "sensor_spoofing":
                raise ValueError("Alpamayo 2 Edge uses CARLA poses and cameras only. "
                                 "Speedometer, GNSS and IMU spoofing are unsupported.")
    profile = control_profile(scenic["pcla_agent"]) if scenic["ego_controller"] == "pcla" else None
    if profile and not math.isclose(scenic["timestep"], profile.timestep, rel_tol=0, abs_tol=1e-9):
        raise ValueError(f"{scenic['pcla_agent']} requires a {profile.timestep:g}-second timestep "
                         "(20 Hz). Set timestep and metsr_client_timestep to 0.05.")
    tests = scenic["test_parameters"] = resolve_test_parameters(scenic["test_parameters"], allow_lidar=lidar_trial)
    if scenic["ego_controller"] == "autoware" and scenic["security_scenario"] != "none":
        if tests["trigger"]["mode"] != "time" or tests["trigger"]["start_s"] >= autoware.DRIVE_SECONDS:
            raise ValueError("Autoware uses elapsed time after engagement. Start the event before 90 s.")
        if lidar_trial and (tests["sensor"]["kind"] != "lidar" or tests["sensor"]["id"] not in (None, "top")):
            raise ValueError("Autoware sensor trials require the simulated roof LiDAR (kind lidar, ID top)")
    if scenic["ego_controller"] == "autoware" and scenic["security_scenario"] == "traffic_control_spoofing":
        control, event = tests["traffic_control"], tests["event"]
        if (control["actor_id"] is not None or control["radius_m"] !=
                defaults["scenic"]["test_parameters"]["traffic_control"]["radius_m"]):
            raise ValueError("Autoware uses the mapped Town01 approach signal. Leave actor_id and radius_m unset.")
        start, red = tests["trigger"]["start_s"], config["autoware"]["reference_red_s"]
        if control["state"] == "Green" and start >= red:
            raise ValueError("Autoware's green override must start during the reference red interval")
        if control["state"] == "Red" and not event["repeat_s"] and start + event["duration_s"] <= red:
            raise ValueError("Autoware's red override must extend into the reference green interval")
    camera_threat = scenic["security_scenario"] == "adversarial_perception" or (
        scenic["security_scenario"] == "stop_sign_patch" and tests["stop_sign"]["enabled"])
    if scenic["ego_controller"] == "autopilot" and camera_threat:
        raise ValueError("CARLA autopilot uses world state, not camera pixels. Select an AV agent for "
                         "a camera/stop-sign visual attack, or select no threat for autopilot.")
    validate_test_modes(scenic["safety_scenario"], scenic["security_scenario"], scenic["ego_controller"])
    camera_error = (camera_compatibility_error(scenic["pcla_agent"], scenic["security_scenario"], tests)
                    if scenic["ego_controller"] == "pcla" else "")
    if camera_error:
        raise ValueError(camera_error)
    if (scenic["security_scenario"] != "none" and scenic["safety_scenario"] == "none"
            and tests["trigger"]["mode"] != "time"):
        raise ValueError("Distance/TTC security triggers require a vehicle encounter")
    if scenic["safety_scenario"] != "none":
        if scenic["initial_pose"] is not None:
            raise ValueError("Vehicle encounters place the ego; use placement settings instead of initial_pose")
        if scenic["bubble_size"] < tests["placement"]["gap_m"] + 15:
            raise ValueError("bubble_size must be at least placement.gap_m + 15")
    if scenic["initial_pose"] is not None:
        _pose(scenic["initial_pose"], "initial_pose", (3,))
    if not isinstance(scenic["local_commuter_poses"], list):
        raise ValueError("local_commuter_poses must be an array")
    for pose in scenic["local_commuter_poses"]:
        _pose(pose, "local_commuter_poses entry", (4, 6))
    if len(scenic["local_commuter_poses"]) > scenic["num_commuters"]:
        raise ValueError("local_commuter_poses must fit within num_commuters")
    for key in ("rounds", "candidate_limit"):
        _number(exp[key], key, positive=True, integer=True)
    for key in ("candidate_offset", "local_commuters"):
        _number(exp[key], key, integer=True)
    _number(exp["approach_distance_m"], "approach_distance_m", positive=True)
    indices = exp["stop_sign_indices"]
    if not isinstance(indices, list):
        raise ValueError("stop_sign_indices must be an array of nonnegative integers")
    for index in indices:
        _number(index, "stop_sign_indices", integer=True)
    if len(set(indices)) != len(indices):
        raise ValueError("stop_sign_indices must not contain duplicates")
    if scenic["seed"] + exp["rounds"] - 1 > 2**32 - 1:
        raise ValueError("The round seeds exceed the supported 32-bit seed range")
    for key in ("carla_port", "metsr_port", "viz_stream_port", "metsr_viz_port"):
        _number(conn[key], key, positive=True, integer=True, maximum=65535)
    for key in ("carla_timeout_s", "metsr_client_timestep", "route_min_distance_m"):
        _number(conn[key], key, positive=True)
    if not math.isclose(conn["metsr_client_timestep"], scenic["timestep"], rel_tol=0, abs_tol=1e-9):
        raise ValueError("Scenic dashboard requires metsr_client_timestep to equal timestep so each "
                         "control step advances the simulators once.")
    if not isinstance(v2x["backend"], str) or v2x["backend"] not in V2X_BACKENDS:
        raise ValueError(f"v2x.backend must be one of {tuple(V2X_BACKENDS)}")
    if v2x["traffic_mode"] not in ("ego_neighbors", "all_pairs"):
        raise ValueError("v2x.traffic_mode must be ego_neighbors or all_pairs")
    _number(v2x["neighbor_count"], "v2x.neighbor_count", positive=True, integer=True)
    _number(v2x["radius_m"], "v2x.radius_m", positive=True)
    _number(v2x["port"], "v2x.port", positive=True, integer=True, maximum=65535)
    for key in ("connect_timeout_s", "request_timeout_s"):
        _number(v2x[key], f"v2x.{key}", positive=True)
    for key in ("every_n_steps", "max_vehicles", "max_messages"):
        _number(v2x[key], f"v2x.{key}", positive=True, integer=True)
    if not isinstance(v2x["host"], str) or not v2x["host"].strip() or "\x00" in v2x["host"]:
        raise ValueError("v2x.host must be a nonempty string without NUL characters")
    if v2x["process_mode"] not in ("auto", "managed", "external"):
        raise ValueError("v2x.process_mode must be auto, managed or external")
    if not isinstance(v2x["bridge_dir"], str) or "\x00" in v2x["bridge_dir"]:
        raise ValueError("v2x.bridge_dir must be a worker-local path string without NUL characters")
    if v2x["bridge_dir"].strip():
        path = Path(v2x["bridge_dir"]).expanduser()
        v2x["bridge_dir"] = str(path.resolve())
    command = v2x["managed_command"]
    if (not isinstance(command, list) or len(command) > 128
            or any(not isinstance(part, str) or not part or "\x00" in part or len(part) > 8192 for part in command)):
        raise ValueError("v2x.managed_command must be an argv array of nonempty strings, or [] for built-in launch")
    _number(v2x["managed_num_vehicles"], "v2x.managed_num_vehicles", positive=True, integer=True)
    _number(v2x["shutdown_timeout_s"], "v2x.shutdown_timeout_s", positive=True, maximum=60)
    _pose(v2x["enb_position_m"], "v2x.enb_position_m", (3,))
    _number(recording["fps"], "recording.fps", positive=True, maximum=60)
    if recording["enabled"] and recording["fps"] * scenic["timestep"] > 1 + 1e-9:
        raise ValueError("recording.fps must not exceed the simulation rate (1 / timestep)")
    output_dir = recording["output_dir"]
    if not isinstance(output_dir, str) or "\x00" in output_dir:
        raise ValueError("recording.output_dir must be a path string without NUL characters")
    if output_dir:
        path = Path(output_dir).expanduser()
        recording["output_dir"] = str(path.resolve())
    for key in ("carla_host", "metsr_host", "viz_stream_host", "viz_url",
                "opendrive_map", "sumo_map", "metsr_sim_dir", "pcla_dir"):
        value = conn[key]
        if not isinstance(value, str) or "\x00" in value:
            raise ValueError(f"{key} must be a string without NUL characters")
        if key not in ("pcla_dir", "metsr_sim_dir") and not value.strip():
            raise ValueError(f"{key} must not be empty")
    if urlsplit(conn["viz_url"]).scheme not in ("http", "https"):
        raise ValueError("viz_url must be an HTTP or HTTPS URL")
    for group, key in [(conn, key) for key in
                       ("opendrive_map", "sumo_map", "metsr_sim_dir", "pcla_dir")] + [(scenic, "pcla_route")]:
        value = group[key]
        if key == "pcla_route" and value is not None and not isinstance(value, str):
            raise ValueError("pcla_route must be a file path or null")
        if isinstance(value, str) and "\x00" in value:
            raise ValueError(f"{key} must not contain NUL characters")
        if value:
            path = Path(value).expanduser()
            group[key] = str(path.resolve())
    return config


def _read_json(path: Path, fallback: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return fallback


def dashboard_output_path(value: Path | str) -> Path:
    """Check existing path components without creating or replacing anything.

    Inspect before resolving so a broken symlink is reported by its visible
    name instead of silently creating its missing target (possibly a mount).
    """
    requested = Path(value).expanduser().absolute()
    remedy = ("Choose a writable directory with --dashboard-dir, for example "
              "--dashboard-dir ~/metsr-output/scenic. Existing files and links are preserved.")
    for component in (*reversed(requested.parents), requested):
        if component.is_symlink() and not component.is_dir():
            target = os.readlink(component)
            kind = "a non-directory" if component.exists() else "a missing or unavailable target"
            raise ValueError(f"Dashboard output path is blocked: symbolic link {component} "
                             f"points to {kind} ({target}). {remedy}")
        if component.exists() and not component.is_dir():
            raise ValueError(f"Dashboard output path is blocked: {component} exists but is not "
                             f"a directory. {remedy}")
    try:
        return requested.resolve()
    except (OSError, RuntimeError) as exc:
        raise ValueError(f"Cannot resolve dashboard output directory {requested}: {exc}. {remedy}") from exc


class BatchManager:
    """Own at most one child; HTTP threads never run a simulation themselves."""

    def __init__(self, output_dir: Path, config: dict):
        self.output_dir = dashboard_output_path(output_dir)
        self.config = validate_config(config)
        self.token = secrets.token_urlsafe(32)
        self._lock = threading.RLock()
        self._process: subprocess.Popen | None = None
        self._session: Path | None = None
        self._launch_error = ""
        self._closing = False
        self._v2x_command_sequence = 0
        self._panels = {key: value and self.config["performance"]["live_visuals"]
                        for key, value in self.config["dashboard"].items()}

    def start(self, config: dict) -> dict:
        validated = validate_config(config)
        with self._lock:
            if self._closing:
                raise RuntimeError("The dashboard is shutting down")
            if self._process is not None and self._process.poll() is None:
                raise RuntimeError("A batch is already running")
            # Paths may change while the configuration page remains open.
            dashboard_output_path(self.output_dir)
            session_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + secrets.token_hex(4)
            session = self.output_dir / "sessions" / session_id
            try:
                session.mkdir(parents=True)
            except OSError as exc:
                dashboard_output_path(session.parent)
                raise OSError(f"Cannot create dashboard session {session}: {exc}. "
                              "Restart with --dashboard-dir pointing to a writable directory, "
                              "for example --dashboard-dir ~/metsr-output/scenic.") from exc
            config_path = session / "config.json"
            config_path.write_text(json.dumps(validated, indent=2, allow_nan=False), encoding="utf-8")
            (session / "dashboard_panels.json").write_text(
                json.dumps(validated["dashboard"], allow_nan=False), encoding="utf-8")
            self.config = validated
            self._panels = {key: value and validated["performance"]["live_visuals"]
                            for key, value in validated["dashboard"].items()}
            self._session = session
            self._launch_error = ""
            self._process = None
            try:
                with (session / "worker.log").open("wb") as log:
                    self._process = subprocess.Popen(
                        [sys.executable, "-u", "-m", "metsr.demo.scenic_dashboard.main", "--worker", str(config_path)],
                        stdin=subprocess.DEVNULL,
                        stdout=log, stderr=subprocess.STDOUT,
                        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                    )
            except OSError as exc:
                self._launch_error = f"Could not start the simulation worker: {exc}"
                raise RuntimeError(self._launch_error) from exc
            return self.status()

    def cancel(self) -> dict:
        with self._lock:
            if self._session is not None and self._process is not None and self._process.poll() is None:
                (self._session / "cancel.requested").touch()
            return self.status()

    def set_panels(self, payload: dict) -> dict:
        """Publish session-scoped monitoring preferences for the worker."""
        panels = payload.get("panels")
        if (not isinstance(panels, dict) or set(panels) != set(DASHBOARD_PANEL_KEYS)
                or any(not isinstance(value, bool) for value in panels.values())):
            raise ValueError("panels must contain boolean live_analysis, network_traffic and live_v2x values")
        with self._lock:
            if self._session is None or payload.get("session_id") != self._session.name:
                raise RuntimeError("The dashboard session changed; refresh before changing panels")
            if not self.config["performance"]["live_visuals"] and any(panels.values()):
                raise ValueError("Live visuals and dashboard sync are disabled for this batch")
            target = self._session / "dashboard_panels.json"
            temporary = target.with_suffix(".tmp")
            temporary.write_text(json.dumps(panels, allow_nan=False), encoding="utf-8")
            temporary.replace(target)
            self._panels = deepcopy(panels)
            self.config["dashboard"] = deepcopy(panels)
            return {"panels": deepcopy(panels)}

    def v2x_command(self, payload: dict) -> dict:
        """Queue a command for the simulation worker, scoped to its current trial."""
        with self._lock:
            if (self._closing or self._session is None or self._process is None
                    or self._process.poll() is not None
                    or (self._session / "cancel.requested").exists()):
                raise RuntimeError("V2X controls require an active simulation batch")
            if payload.get("session") != self._session.name:
                raise RuntimeError("The selected session has changed; refresh the dashboard")
            if not self._panels["live_v2x"]:
                raise RuntimeError("Expand Live V2X and wait for current vehicles before sending a command")
            live = _read_json(self._session / "v2x_live.json", {})
            if not isinstance(live, dict) or live.get("state") != "active":
                raise RuntimeError("Wait for the V2X bridge and current vehicles to become ready")
            run = payload.get("run")
            if isinstance(run, bool) or not isinstance(run, int) or run != live.get("run"):
                raise RuntimeError("The selected trial has changed; select vehicles again")
            action = payload.get("action")
            command = {"command_id": secrets.token_hex(16), "run": run, "action": action}
            if action == "set_continuous":
                if not isinstance(payload.get("enabled"), bool):
                    raise ValueError("enabled must be a boolean")
                command["enabled"] = payload["enabled"]
            elif action == "send_once":
                available = {vehicle.get("vehicle_id") for vehicle in live.get("vehicles", [])
                             if isinstance(vehicle, dict)}
                for key in ("sender_id", "receiver_id"):
                    identity = payload.get(key)
                    if isinstance(identity, bool) or not isinstance(identity, int) or identity not in available:
                        raise ValueError("Select a sender and receiver from the current V2X vehicles")
                    command[key] = identity
                if command["sender_id"] == command["receiver_id"]:
                    raise ValueError("Sender and receiver must be different vehicles")
            else:
                raise ValueError("V2X action must be send_once or set_continuous")
            directory = self._session / "v2x_commands"
            directory.mkdir(exist_ok=True)
            if sum(1 for _ in directory.glob("*.json")) >= 64:
                raise RuntimeError("V2X command queue is full; wait for the simulation to advance")
            self._v2x_command_sequence += 1
            target = directory / f"{self._v2x_command_sequence:020d}_{command['command_id']}.json"
            temporary = target.with_suffix(".tmp")
            temporary.write_text(json.dumps(command, allow_nan=False), encoding="utf-8")
            temporary.replace(target)
            return {"command_id": command["command_id"], "status": "queued"}

    def status(self) -> dict:
        with self._lock:
            result = {"state": "idle", "message": "Configure an experiment, then click Start.",
                      "session_id": None, "completed": 0, "total": 0,
                      "analysis_url": None, "results_url": None, "log": "", "results": [],
                      "network_metrics": None, "videos": [], "v2x": None,
                      "panels": deepcopy(self._panels), "profiling": None,
                      "live_visuals": self.config["performance"]["live_visuals"]}
            session = self._session
            if session is None:
                return result
            progress = _read_json(session / "progress.json", {})
            if isinstance(progress, dict):
                result.update({key: progress[key] for key in ("message", "completed", "total") if key in progress})
            result["session_id"] = session.name
            if self._launch_error:
                result.update(state="failed", message=self._launch_error)
            elif self._process is not None and self._process.poll() is None:
                if (session / "cancel.requested").exists():
                    result.update(state="cancelling", message="Stopping at the next simulation checkpoint; waiting for cleanup.")
                else:
                    result["state"] = "running"
                    if not progress:
                        result["message"] = "Starting worker and checking simulation dependencies..."
            else:
                exit_code = self._process.returncode if self._process is not None else 1
                state = "completed" if exit_code == 0 else "failed"
                if isinstance(progress, dict) and progress.get("state") in ("failed", "cancelled"):
                    state = progress["state"]
                elif exit_code == 130:
                    state = "cancelled"
                result["state"] = state
                if not progress or progress.get("state") not in ("completed", "failed", "cancelled"):
                    result["message"] = f"Worker {state} (exit code {exit_code}). See the log below."
            prefix = f"/sessions/{session.name}"
            if self.config["scenic"]["ego_controller"] == "autoware":
                folder = session / "autoware"
                artifacts = {}
                for trial in [folder, *sorted(folder.glob("[0-9]*_*"))]:
                    for name in ("request.json", "startup.log", "trace.jsonl", "summary.json"):
                        path = trial / name
                        if path.is_file():
                            key = path.relative_to(folder).as_posix()
                            artifacts[key] = f"{prefix}/autoware/{quote(key)}"
                result["autoware"] = {
                    "route": self.config["autoware"]["route"],
                    "samples": progress.get("samples", []) if isinstance(progress, dict) else [],
                    "phase": progress.get("phase") if isinstance(progress, dict) else None,
                    "artifacts": artifacts,
                }
            if self._panels["live_analysis"] and (session / "analysis" / "index.html").is_file():
                result["analysis_url"] = prefix + "/analysis/index.html"
            if (session / "results.csv").is_file():
                result["results_url"] = prefix + "/results.csv"
            rows = _read_json(session / "results.json", [])
            if isinstance(rows, list):
                result["results"] = rows
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    recording = row.get("recording") or {}
                    if not isinstance(recording, dict):
                        continue
                    for video in recording.get("videos", []):
                        if not isinstance(video, dict) or not isinstance(video.get("path"), str):
                            continue
                        item = dict(video, run=row.get("run", row.get("run_number")),
                                    phase=row.get("phase"), url=None)
                        try:
                            video_path = Path(video["path"])
                            if not video_path.is_absolute():
                                video_path = session / video_path
                            relative = video_path.resolve().relative_to(session.resolve())
                            if video_path.is_file():
                                item["url"] = prefix + "/" + quote(relative.as_posix(), safe="/")
                        except (OSError, ValueError):
                            pass
                        result["videos"].append(item)
            metrics = (_read_json(session / "network_metrics.json", None)
                       if self._panels["network_traffic"] else None)
            if isinstance(metrics, dict):
                result["network_metrics"] = metrics
            live = (_read_json(session / "v2x_live.json", None)
                    if self._panels["live_v2x"] else None)
            if isinstance(live, dict):
                result["v2x"] = live
                if result["state"] not in ("running", "cancelling") and live.get("state") in ("active", "waiting"):
                    live["state"] = "finished" if result["state"] == "completed" else "error"
                    live["message"] = "Simulation worker " + result["state"]
                # A trial can end while a browser request is being queued.
                # Expose unconsumed requests as rejected after that trial closes.
                commands = list(live.get("commands") or [])
                known = {item.get("command_id") for item in commands if isinstance(item, dict)}
                for command_path in sorted((session / "v2x_commands").glob("*.json"))[:64]:
                    command = _read_json(command_path, {})
                    if not isinstance(command, dict) or not command.get("command_id"):
                        continue
                    if command["command_id"] in known:
                        continue
                    ended = (command.get("run") != live.get("run")
                             or live.get("state") in ("finished", "error")
                             or result["state"] not in ("running", "cancelling"))
                    commands.append({"command_id": command["command_id"],
                                     "status": "rejected" if ended else "queued",
                                     "message": ("Trial ended before this command could execute" if ended
                                                 else "Queued for the next V2X update")})
                live["commands"] = commands[-20:]
                live["log_url"] = None
                try:
                    log_path = Path(live.get("log_path") or "")
                    relative = log_path.resolve().relative_to(session.resolve())
                    if log_path.is_file():
                        live["log_url"] = prefix + "/" + quote(relative.as_posix(), safe="/")
                except (OSError, ValueError, TypeError):
                    pass
            if self.config["profiling"]["enabled"]:
                profile = _read_json(session / "profiling" / "status.json", {})
                result["profiling"] = dict(profile) if isinstance(profile, dict) else {}
                result["profiling"].setdefault(
                    "status", "pending" if result["state"] in ("running", "cancelling") else "unavailable")
                # New batches save a reloadable sampling session. Keep downloads
                # for existing cProfile sessions without relabeling their data.
                profile_folder = session / "profiling"
                legacy_profile = result["profiling"].get("engine") == "pytest-profiling" or (
                    not result["profiling"].get("engine")
                    and not (profile_folder / "profile.pyisession").is_file()
                    and (profile_folder / "combined.prof").is_file())
                stats_name = "combined.prof" if legacy_profile else "profile.pyisession"
                result["profiling"]["stats_format"] = "pstats" if legacy_profile else "pyisession"
                for key, filename in (("report_url", "report.html"), ("stats_url", stats_name),
                                      ("text_url", "report.txt"), ("summary_url", "summary.json")):
                    artifact = session / "profiling" / filename
                    result["profiling"][key] = None
                    try:
                        artifact.resolve().relative_to(session.resolve())
                        if artifact.is_file():
                            result["profiling"][key] = prefix + "/profiling/" + filename
                    except (OSError, ValueError):
                        pass
            try:
                with (session / "worker.log").open("rb") as log:
                    log.seek(0, 2)
                    log.seek(max(0, log.tell() - 24000))
                    result["log"] = log.read().decode("utf-8", errors="replace")
            except OSError:
                pass
            return result

    def close(self) -> None:
        with self._lock:
            self._closing = True
            self.cancel()
            process = self._process
        if process is not None and process.poll() is None:
            try:
                # A pending ROS request must finish before we know whether this
                # worker owns a route to stop and clear. Allow its bounded timeout.
                process.wait(timeout=210 if self.config["scenic"]["ego_controller"] == "autoware" else 10)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


class DashboardHandler(BaseHTTPRequestHandler):
    def __init__(self, *args, manager: BatchManager, **kwargs):
        self.manager = manager
        super().__init__(*args, **kwargs)

    def log_message(self, format: str, *args) -> None:
        pass

    def _send(self, code: int, data: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _json(self, code: int, data: dict) -> None:
        self._send(code, json.dumps(data, allow_nan=False).encode("utf-8"), "application/json; charset=utf-8")

    def _file(self, target: Path) -> None:
        """Stream recordings in bounded chunks; support seeking in artifact viewers."""
        try:
            stream = target.open("rb")
        except (OSError, ValueError):
            self._json(404, {"error": "Artifact not available yet"})
            return
        with stream:
            size = os.fstat(stream.fileno()).st_size
            start, end, code = 0, size - 1, 200
            requested = self.headers.get("Range")
            if requested:
                match = re.fullmatch(r"bytes=(\d*)-(\d*)", requested)
                valid = match is not None and bool(match[1] or match[2]) and size > 0
                if valid:
                    try:
                        if match[1]:
                            start = int(match[1])
                            end = min(int(match[2]), size - 1) if match[2] else size - 1
                        else:
                            suffix = int(match[2])
                            start = max(0, size - suffix)
                        valid = 0 <= start <= end < size
                    except ValueError:
                        valid = False
                if not valid:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{size}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                code = 206
            self.send_response(code)
            self.send_header("Content-Type", mimetypes.guess_type(target.name)[0] or "application/octet-stream")
            self.send_header("Content-Length", str(max(0, end - start + 1)))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if code == 206:
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
            self.end_headers()
            stream.seek(start)
            remaining = end - start + 1
            try:
                while remaining > 0:
                    chunk = stream.read(min(1024 * 1024, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def _local_host(self) -> bool:
        port = self.server.server_port
        return self.headers.get("Host", "") in (f"127.0.0.1:{port}", f"localhost:{port}")

    def _has_token(self) -> bool:
        return secrets.compare_digest(self.headers.get("X-Scenic-Token", ""), self.manager.token)

    def do_GET(self) -> None:
        if not self._local_host():
            self._json(403, {"error": "Use the localhost dashboard URL"})
            return
        path = unquote(urlsplit(self.path).path)
        if path == "/api/config":
            query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
            # Any web page can send this GET. Without the token it could name a
            # network share, which Windows would open with the user's credentials.
            if "pcla_dir" in query and not self._has_token():
                self._json(403, {"error": "Reload the local dashboard before refreshing the agent list"})
                return
            pcla_dir = query.get("pcla_dir", [self.manager.config["connection"]["pcla_dir"]])[0]
            self._json(200, {"config": self.manager.config, "token": self.manager.token,
                             "safety_scenarios": SAFETY_SCENARIOS, "security_scenarios": SECURITY_SCENARIOS,
                             "traffic_patterns": TRAFFIC_PATTERNS, "weather_presets": WEATHER_PRESETS,
                             "v2x_backends": V2X_BACKENDS,
                             "pcla_catalog": pcla_catalog(pcla_dir)})
            return
        if path == "/api/status":
            self._json(200, self.manager.status())
            return
        if path in ("/", "/index.html"):
            target = ASSETS / "index.html"
        elif path.startswith("/sessions/"):
            root = (self.manager.output_dir / "sessions").resolve()
            try:
                relative = Path(path[len("/sessions/"):])
                if relative.anchor:  # An absolute or network path would replace the root.
                    raise ValueError(relative)
                target = (root / relative).resolve()
                target.relative_to(root)
            except (ValueError, OSError):
                self._json(403, {"error": "Invalid artifact path"})
                return
        else:
            self._json(404, {"error": "Not found"})
            return
        self._file(target)

    def do_POST(self) -> None:
        if not self._local_host() or not self._has_token():
            self._json(403, {"error": "Reload the local dashboard before submitting"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 <= length <= 128 * 1024:
                raise ValueError("Request body must be at most 128 KiB")
            payload = json.loads(self.rfile.read(length) or b"{}")
            if not isinstance(payload, dict):
                raise ValueError("Request body must be a JSON object")
            path = urlsplit(self.path).path
            if path == "/api/start":
                if payload.get("confirmed") is not True:
                    raise ValueError("Confirm Yes before starting a batch")
                if "config" not in payload:
                    raise ValueError("Missing experiment configuration")
                result = self.manager.start(payload["config"])
            elif path == "/api/cancel":
                result = self.manager.cancel()
            elif path == "/api/v2x":
                result = self.manager.v2x_command(payload)
            elif path == "/api/panels":
                result = self.manager.set_panels(payload)
            else:
                self._json(404, {"error": "Not found"})
                return
        except (ValueError, TypeError, OverflowError) as exc:
            self._json(400, {"error": str(exc)})
        except RuntimeError as exc:
            self._json(409, {"error": str(exc)})
        except OSError as exc:
            self._json(500, {"error": f"Could not save the batch: {exc}"})
        else:
            self._json(200, result)


class DashboardServer(ThreadingHTTPServer):
    daemon_threads = True

    def close_request(self, request: Any) -> None:
        # Closing with unread input resets the connection, which can drop the
        # answer to a request rejected early. Let the client close first.
        try:
            request.settimeout(1)
            for _ in range(512):
                if not request.recv(65536):
                    break
        except OSError:
            pass
        super().close_request(request)


def make_server(manager: BatchManager, port: int = 0) -> ThreadingHTTPServer:
    return DashboardServer(("127.0.0.1", port), partial(DashboardHandler, manager=manager))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dashboard-port", type=int, default=8897)
    parser.add_argument("--dashboard-dir", type=Path, default=Path.cwd() / "output" / "scenic_dashboard")
    parser.add_argument("--no-open-browser", action="store_true", help="Print the dashboard URL without opening a tab.")
    parser.add_argument("--config", type=Path, help="Path to a JSON configuration or a bundled example name.")
    parser.add_argument("--carla-timeout-s", type=float,
                        help="CARLA RPC timeout, including map loads (default: 300 s); overrides --config.")
    for option in ("carla-host", "pcla-dir", "opendrive-map", "sumo-map", "metsr-sim-dir"):
        parser.add_argument("--" + option, help="Initial connection setting; also editable in the dashboard.")
    parser.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.worker is not None:
        # Keep heavyweight imports, Scenic global state, and GPU use in the child.
        import traceback
        try:
            config = validate_config(json.loads(args.worker.read_text(encoding="utf-8")))
            from metsr.demo.scenic_dashboard.support.experiment_runner import run_batch
            if config["profiling"]["enabled"]:
                from metsr.utils.dashboard.profiling import run_profiled_batch
                return run_profiled_batch(config, args.worker.resolve().parent,
                                          lambda: run_batch(config, args.worker.resolve().parent),
                                          label="Scenic dashboard")
            return run_batch(config, args.worker.resolve().parent)
        except BaseException as exc:
            traceback.print_exc()
            cancelled = isinstance(exc, KeyboardInterrupt)
            progress = {"state": "cancelled" if cancelled else "failed", "message": str(exc) or type(exc).__name__}
            (args.worker.parent / "progress.json").write_text(json.dumps(progress), encoding="utf-8")
            return 130 if cancelled else 1
    try:
        _number(args.dashboard_port, "dashboard-port", integer=True, maximum=65535)
        if args.config and not args.config.exists() and args.config.parent == Path("."):
            example = ASSETS / "examples" / args.config.name
            if example.is_file():
                args.config = example
        config = validate_config(json.loads(args.config.read_text(encoding="utf-8")) if args.config else {})
        for key in ("carla_host", "pcla_dir", "opendrive_map", "sumo_map", "metsr_sim_dir"):
            if getattr(args, key) is not None:
                config["connection"][key] = getattr(args, key)
        if args.carla_timeout_s is not None:
            _number(args.carla_timeout_s, "--carla-timeout-s", positive=True)
            config["connection"]["carla_timeout_s"] = args.carla_timeout_s
        manager = BatchManager(args.dashboard_dir, config)
        server = make_server(manager, args.dashboard_port)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    url = f"http://127.0.0.1:{server.server_port}/"
    print(f"METS-R Scenic dashboard: {url}", flush=True)
    print(f"Saved batches: {manager.output_dir}", flush=True)
    print("Configure the experiment in your browser. Press Ctrl+C here to close.", flush=True)
    if not args.no_open_browser:
        try:
            webbrowser.open(url)
        except webbrowser.Error:
            print(f"Open {url} in your browser.", flush=True)
    try:
        server.serve_forever(poll_interval=0.25)
    except KeyboardInterrupt:
        print("Stopping the dashboard and simulation worker...", flush=True)
    finally:
        manager.close()
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
