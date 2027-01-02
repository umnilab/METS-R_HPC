"""Isolated simulation worker for the Scenic experiment dashboard.

The public configuration helpers use only the standard library. Simulator and
dashboard dependencies are loaded only after the browser has started a batch.
"""
from __future__ import annotations

from copy import deepcopy
import csv
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import time
import traceback
from types import MethodType, SimpleNamespace
from typing import Any, Mapping, Sequence

from metsr import resources
from scenic_integration.demand import demand_budget
from .agent_catalog import control_profile
from metsr.utils.dashboard.panels import PanelVisibility
from metsr.utils.dashboard.fleet import query_network_records
from metsr.utils.dashboard.trial_metrics import TrialMetrics, query_network_snapshot, snapshot_from_records
from metsr.utils.dashboard.performance import RunPerformance, observer_camera_interval
from metsr.utils.dashboard.carla_diagnostics import carla_runtime_snapshot
from metsr.utils.dashboard.render import render_with_records
# Startup progress can publish while PCLA temporarily owns the utils namespace.
from metsr.utils.dashboard.telemetry import filter_ego_telemetry

_TEMPLATE = resources.bundle_root() / "configs/scenic_config/scenarios/traffic_template.scenic"


class Cancelled(Exception):
    """Cooperative cancellation requested by the dashboard."""


@dataclass(frozen=True)
class RunSpec:
    run_number: int
    round_number: int
    seed: int
    candidate: Any
    attack_enabled: bool
    phase: str
    safety_scenario: str
    security_scenario: str


def build_run_specs(candidates: Sequence[Any], config: Mapping[str, Any]) -> list[RunSpec]:
    """Pair identical seeds/sites within each round; vary seeds across rounds."""
    scenic = config["scenic"]
    experiment = config["experiment"]
    safety = scenic.get("safety_scenario", "none")
    security = scenic.get("security_scenario", "none")
    patch_enabled = scenic.get("test_parameters", {}).get("stop_sign", {}).get("enabled", True)
    security_enabled = security != "none" and (security != "stop_sign_patch" or patch_enabled)
    has_attack = security_enabled or scenic.get("attack_behavior", "none") != "none"
    phases = ("baseline", "attack") if experiment.get("paired", True) else ("attack",)
    if not has_attack:
        phases = ("scenario",)
    result = []
    for round_number in range(1, int(experiment.get("rounds", 1)) + 1):
        seed = int(scenic.get("seed", 33)) + round_number - 1
        for candidate in candidates or (None,):
            for phase in phases:
                result.append(RunSpec(
                    len(result) + 1, round_number, seed, candidate,
                    phase == "attack", phase, safety, security,
                ))
    return result


def compile_parameters(
    config: Mapping[str, Any], spec: RunSpec, run_base: Path,
    initial_pose: Any = None, local_poses: Any = None,
    traffic: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Forward edited template parameters without modifying the source file."""
    params = deepcopy(dict(config["scenic"]))
    controller = params.get("ego_controller", "pcla")
    profile = control_profile(params["pcla_agent"]) if controller == "pcla" else None
    params["ego_blueprint"] = profile.ego_blueprint if profile else None
    if params.get("mobility_demand_rate") is not None:
        params["num_commuters"] = demand_budget(params["mobility_demand_rate"], params["length"])
        params["local_commuter_poses"] = ()
        if traffic is not None:
            params.update(deepcopy(dict(traffic)))
    connection = config["connection"]
    params.update(
        backend="cosim", town="Town12", ego_controller=controller,
        address=connection["carla_host"], map=connection["opendrive_map"],
        xml_map=connection["sumo_map"], seed=spec.seed,
        run_name=str(run_base), export_folder=str(run_base.parent),
    )
    params.setdefault("test_parameters", {})
    if spec.phase == "baseline":
        params["security_scenario"] = "none"
        params["attack_behavior"] = "none"
        params["test_parameters"].setdefault("stop_sign", {})["enabled"] = False
    if spec.candidate is not None:
        params["test_parameters"].setdefault("stop_sign", {})["index"] = spec.candidate.index
        params["attack_stop_index"] = spec.candidate.index
        params["attack_enabled"] = spec.attack_enabled
    if initial_pose is not None:
        params["initial_pose"] = tuple(initial_pose)
    if local_poses is not None and params.get("mobility_demand_rate") is None:
        params["local_commuter_poses"] = tuple(tuple(pose) for pose in local_poses)
    return params


def update_rankings(rows: list[dict[str, Any]], paired: bool) -> None:
    """Rank comparable trials, never mixing baselines from different rounds."""
    groups: dict[tuple[Any, ...], dict[str, dict[str, Any]]] = {}
    for row in rows:
        row["rank"] = None
        row["attack_delta_s"] = None
        if row.get("status") != "finished":
            continue
        score = row.get("congestion_score_s")
        if (isinstance(score, bool) or not isinstance(score, (int, float))
                or not math.isfinite(score)):
            continue
        if row.get("metrics_version") is not None:
            duration, reference = row.get("duration_s"), row.get("free_flow_speed_mps")
            if (row["metrics_version"] != "network_speed_loss_v1"
                    or any(isinstance(value, bool) or not isinstance(value, (int, float))
                           or not math.isfinite(value) for value in (duration, reference))
                    or duration < 0 or reference <= 0):
                continue
        patch_requested = row.get("patch_requested", row.get("security_scenario") == "stop_sign_patch")
        if row.get("phase") == "attack" and patch_requested:
            if int(row.get("patched_frames") or 0) == 0:
                continue
        key = tuple(row.get(field) for field in (
            "round", "seed", "candidate_index", "safety_scenario", "security_scenario",
            "metrics_version", "free_flow_speed_mps",
        ))
        groups.setdefault(key, {})[str(row.get("phase"))] = row
    ranked = []
    for phases in groups.values():
        attack, baseline = phases.get("attack"), phases.get("baseline")
        if attack is None or (paired and baseline is None):
            continue
        if (paired and attack.get("metrics_version") and
                not math.isclose(attack.get("duration_s", -1), baseline.get("duration_s", -2),
                                 rel_tol=1e-9, abs_tol=1e-9)):
            continue
        delta = float(attack["congestion_score_s"])
        if paired:
            delta -= float(baseline["congestion_score_s"])
        ranked.append((delta, phases))
    ranked.sort(key=lambda item: item[0], reverse=True)
    for rank, (delta, phases) in enumerate(ranked, start=1):
        for row in phases.values():
            row.update(rank=rank, attack_delta_s=(delta if paired or not row.get("metrics_version") else None))


def _atomic_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, default=str, allow_nan=False), encoding="utf-8")
    for attempt in range(8):
        try:
            os.replace(temporary, path)
            return
        except PermissionError:
            if attempt == 7:
                raise
            time.sleep(0.015 * (attempt + 1))


def _consume_v2x_commands(collector: Any, session_dir: Any) -> None:
    """Apply queued browser controls on the worker's simulation thread only."""
    if not session_dir:
        return
    directory = Path(session_dir) / "v2x_commands"
    for path in sorted(directory.glob("*.json"))[:64]:
        try:
            command = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            print(f"Ignoring unreadable V2X command {path.name}: {exc}", flush=True)
        else:
            collector.queue_command(command)
        path.unlink(missing_ok=True)


def _write_results(directory: Path, rows: list[dict[str, Any]]) -> None:
    _atomic_json(directory / "results.json", rows)
    fields = ["run", "round", "seed", "phase", "candidate_index", "safety_scenario",
              "security_scenario", "status", "duration_s", "spawned_vehicles", "arrived_vehicles",
              "ego_speed_mean_mps", "ego_speed_min_mps", "ego_speed_max_mps", "ego_speed_std_mps",
              "network_speed_mean_mps", "network_speed_min_mps", "network_speed_max_mps", "network_speed_std_mps",
              "total_vehicle_travel_time_s", "congestion_score_s", "attack_delta_s", "metrics_status", "rank"]
    fields.extend(sorted({key for row in rows for key in row} - set(fields)))
    temporary = directory / "results.csv.tmp"
    with temporary.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: json.dumps(value) if isinstance(value, (dict, list, tuple)) else value
                             for key, value in row.items()})
    os.replace(temporary, directory / "results.csv")


def _arguments(config: Mapping[str, Any], session_dir: Path) -> SimpleNamespace:
    scenic, connection, experiment = (config[key] for key in ("scenic", "connection", "experiment"))
    from scenic_integration.config import resolve_test_parameters

    stop = resolve_test_parameters(scenic.get("test_parameters"))["stop_sign"]
    # Fixed tick cadences round up so displays never update more often than
    # requested; non-dividing timesteps add less than one tick per interval.
    # Display refreshes are independent of the 0.1 s formal metric observations.
    # Recording and agent sensor/control clocks retain their own schedules.
    display_hz = config.get("performance", {}).get("display_hz", 2.0)
    camera_hz = config.get("performance", {}).get("camera_hz", 10.0)
    display_every = max(1, math.ceil(1.0 / (display_hz * float(scenic["timestep"]))))
    args = dict(connection)
    args.update(scenic)
    if scenic.get("mobility_demand_rate") is not None:
        args["num_commuters"] = demand_budget(scenic["mobility_demand_rate"], scenic["length"])
    args.update(
        ego_controller=scenic.get("ego_controller", "pcla"),
        session_dir=str(session_dir),
        recording=deepcopy(config.get("recording", {"enabled": False})),
        diagnostics=deepcopy(config.get("diagnostics", {"enabled": False})),
        v2x=deepcopy(config.get("v2x", {"enabled": False})),
        dashboard=deepcopy(config.get("dashboard", {})),
        live_visuals=config.get("performance", {}).get("live_visuals", True),
        display_hz=display_hz,
        camera_hz=camera_hz,
        town="Town12", address=connection["carla_host"],
        scenic_file=str(_TEMPLATE), scenic_model="scenic.simulators.cosim.model", verbosity=2,
        export_folder=str(session_dir / "runs"), dashboard_dir=str(session_dir / "analysis"),
        pcla_dir=connection.get("pcla_dir") or os.environ.get("PCLA_HOME"),
        metsr_sim_dir=connection.get("metsr_sim_dir") or None,
        route_output_dir=str(session_dir / "routes"),
        pcla_route=scenic.get("pcla_route"),
        route_min_distance_m=connection.get("route_min_distance_m", 250.0),
        free_flow_speed_mps=experiment.get("free_flow_speed_mps", 13.4),
        carla_camera_z=85.0, render_every=display_every, dashboard_every=display_every,
        viz_coord_scale=10_000_000,
        camera_every=max(1, math.ceil(1.0 / (camera_hz * float(scenic["timestep"])))),
        trial_metrics_every=max(1, math.ceil(0.1 / float(scenic["timestep"]))),
        network_metrics_every=max(1, math.ceil(5.0 / float(scenic["timestep"]))),
        attack_max_distance_m=stop["max_distance_m"], attack_roi_scale=stop["roi_scale"],
        attack_min_patch_pixels=stop["min_patch_pixels"],
        attack_patch_mode=stop["mode"], attack_text=stop["text"],
        attack_background_rgb=tuple(stop["background_rgb"]),
        attack_text_rgb=tuple(stop["text_rgb"]), attack_font_scale=stop["font_scale"],
        stop_sign_patch_enabled=stop["enabled"],
        attack_min_valid_frames=experiment.get("attack_min_valid_frames", 3),
        local_commuters=(experiment.get("local_commuters", 0)
                         if scenic.get("mobility_demand_rate") is None else 0),
    )
    return SimpleNamespace(**args)


def _error_message(error: BaseException) -> str:
    """Keep RPC causes and native METS-R errors hidden by generic wrappers."""
    messages = []
    seen = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        message = str(error).strip() or type(error).__name__
        response = getattr(error, "response", None)
        if isinstance(response, dict):
            detail = ": ".join(str(response[key]) for key in ("errorCode", "message")
                               if response.get(key))
            if detail and detail not in message:
                message += f" ({detail})"
        # Wrappers such as "V2X collection failed: {exc}" already include the
        # cause verbatim. Still walk deeper causes for distinct native details.
        if not any(existing.endswith(message) for existing in messages):
            messages.append(message)
        error = error.__cause__ or error.__context__
    return " Caused by: ".join(messages)


def configure_metsr_boundary_api(client, *, log=print):
    """Use the current boundary-distance request on this Scenic client only.

    Older independently installed Scenic clients omit the now-required
    boundaryDist field. Reuse the repository API's validated 6 m default and
    validate a read-only reply before loading the expensive Scenic road model.
    Scenic's bridge continues to validate every subsequent boundary response.
    """
    from metsr.models.query_APIs.query_cosim import QueryCosimMixin

    query = MethodType(QueryCosimMixin.query_boundary_vehicle, client)
    for name in ("query_boundary_vehicle", "query_boundaryVehicle", "queryBoundaryVeh"):
        setattr(client, name, query)
    try:
        response = client.query_boundary_vehicle()
    except Exception as exc:
        raise RuntimeError(f"METS-R boundary-vehicle preflight failed: {_error_message(exc)}") from exc

    def reject(detail):
        error = RuntimeError(f"METS-R boundary-vehicle preflight failed: {detail}")
        error.response = response
        raise error

    if not isinstance(response, dict):
        reject("expected a response object")
    if response.get("messageType") != "boundaryVehicle":
        reject(f"expected boundaryVehicle, received {response.get('messageType')!r}")
    if response.get("status") != "ok":
        detail = ": ".join(str(response[key]) for key in ("errorCode", "message")
                           if response.get(key))
        reject(detail or f"unexpected response status {response.get('status')!r}")
    if not isinstance(response.get("data"), (list, tuple)):
        reject("successful boundaryVehicle response must contain a data array")
    log(f"METS-R boundary vehicle API ready: boundaryDist=6.0 m; {len(response['data'])} vehicle(s).")
    return response


def probe_carla_connection(config, carla_module, detect_windows_host, *, log=print,
                           connection=None):
    """Read CARLA endpoint/map metadata without loading or changing its world.

    Preserve a reachable configured endpoint. A failed loopback connection may
    retry the Windows gateway detected inside WSL; explicit remote hosts are
    never replaced. If supplied, ``connection`` retains native handles for the
    constructor's guarded reuse path; the returned metadata stays JSON-safe.
    Dependencies are injected so this can be tested offline.
    """
    connection_settings = config["connection"]
    requested_host = str(connection_settings["carla_host"]).strip()
    port = int(connection_settings["carla_port"])
    timeout = float(connection_settings["carla_timeout_s"])
    probe_timeout = min(3.0, timeout)
    errors = []
    last_error = None

    def connect(host):
        nonlocal last_error
        try:
            client = carla_module.Client(host, port)
            client.set_timeout(probe_timeout)
            version = str(client.get_server_version())
            return client, version
        except Exception as exc:
            last_error = exc
            errors.append(f"{host}:{port}: {_error_message(exc)}")
            return None

    host = requested_host
    connected = connect(host)
    if connected is None and requested_host.lower() in {"127.0.0.1", "localhost", "::1"}:
        try:
            gateway = detect_windows_host()
        except Exception as exc:
            gateway = None
            errors.append(f"WSL host detection: {_error_message(exc)}")
        if gateway and gateway != requested_host and gateway.lower() not in {"127.0.0.1", "localhost", "::1"}:
            log(f"CARLA did not respond at {requested_host}:{port}; trying WSL Windows gateway {gateway}:{port}.")
            host = gateway
            connected = connect(host)
    if connected is None:
        raise RuntimeError(
            "Cannot reach CARLA. " + " | ".join(errors)
            + ". Check the running CARLA server and the CARLA host/port in Connections."
        ) from last_error

    client, version = connected
    client.set_timeout(timeout)
    try:
        world = client.get_world()
        world_map = world.get_map()
        current_map = str(world_map.name)
        available_maps = [str(name) for name in client.get_available_maps()]
    except Exception as exc:
        raise RuntimeError(
            f"CARLA {version} responded at {host}:{port}, but its map metadata could not be read: "
            f"{_error_message(exc)}"
        ) from exc
    if current_map.split("/")[-1] == "Town01" and world.get_settings().synchronous_mode:
        raise RuntimeError("Town01 is synchronous. Stop the external tick owner and restore asynchronous "
                           "mode before switching to Town12, or use the Autoware (Town01) controller.")
    town_maps = sorted(name for name in available_maps
                       if name.replace("\\", "/").rstrip("/").rsplit("/", 1)[-1].lower() == "town12")
    if not town_maps:
        raise RuntimeError(
            f"CARLA {version} at {host}:{port} does not list Town12 as an installed map. "
            f"Current map: {current_map}. Available maps: {', '.join(available_maps) or '(none)'}. "
            "Install the Town12 map package for this CARLA server."
        )
    canonical_map = town_maps[0]
    log(f"CARLA endpoint {host}:{port} | server {version} | current map {current_map}")
    log(f"Selected installed CARLA map: {canonical_map}")
    log(f"CARLA timeout: {timeout:g} s (including map loading)")
    if connection is not None:
        connection.update(client=client, world=world, world_map=world_map,
                          host=host, port=port, available_maps=available_maps)
    return dict(
        requested_host=requested_host, resolved_host=host, port=port,
        server_version=version, current_map=current_map, town_map=canonical_map,
        used_wsl_fallback=host != requested_host,
    )


def _panel_enabled(owner, key):
    panels = getattr(owner, "panels", None)
    return True if panels is None else panels.enabled(key)


# How a trial ended, in the words of a METS-R run. A trial that left the road is a completed run.
_METSR_STATUS = {"failed": "failed", "cancelled": "stopped"}
_TRIAL_OUTCOMES = (
    "round", "phase", "safety_scenario", "security_scenario", "ego_controller", "pcla_agent", "status",
    "duration_s", "spawned_vehicles", "arrived_vehicles", "ego_speed_mean_mps", "avg_network_speed_mps",
    "ego_stopped_s", "congestion_score_s", "patched_frames",
)


def _follow_trial(runtime):
    """Keep a trial as a METS-R run too. Scenic keeps the clock, and the run ends before Scenic removes its actors."""
    from metsr.carla import CarlaWorld
    from metsr.config import resolve_config
    from metsr.cosim import follow

    args, simulation = runtime.args, runtime.simulation

    def vehicles():
        return {(simulation.getMetsrPrivateVehId(item), True): item.carlaActor for item in simulation.carla_actors}

    session = follow(
        simulation.metsr_client, "Scenic", record=1, output_dir=Path(args.session_dir) / "metsr",
        config=resolve_config("town12", overrides={"sim_step_size": args.metsr_client_timestep}),
        adapter=CarlaWorld(simulation.carla_world, vehicles, opendrive=args.opendrive_map),
        ego=(simulation.getMetsrPrivateVehId(runtime._ego()[0]), True))
    # The simulator was started elsewhere, so only Scenic's own seed is known.
    session.record.update(seeds={"simulator": None, "scenic": runtime.spec.seed})
    return session


def _runtime_types(cosim_runtime: Any):
    """Build runtime adapters only after the simulation dependencies are loaded."""
    from scenic_integration.lifecycle import register_pre_actor_teardown
    from scenic_integration.scenario import scenario_test_records
    # Every FileDashboard callback, including inherited state serialization,
    # must keep these host bindings while PCLA replaces the global utils tree.
    from metsr.utils import cosim_support as dashboard_support
    from metsr.utils.util import build_metsr_vis_url

    class FileDashboard(cosim_runtime.ScenicDashboard):
        # Scenic dashboard presents the full traffic metrics in its outer Trial results.
        _SHOW_RUNS_TABLE = False

        def _external_css(self):
            from .ego_view import EGO_CSS
            return super()._external_css() + EGO_CSS

        def _external_page_html(self):
            from .ego_view import ego_analysis_page
            return ego_analysis_page(super()._external_page_html())

        def _external_state(self):
            state = super()._external_state()
            state["telemetry"] = filter_ego_telemetry(state.get("telemetry", {}))
            return state

        def _png_uri(self, data):
            # The inherited wire keys retain their names; browser previews can
            # use JPEG while recording-enabled runs retain their PNG snapshots.
            if data and data.startswith(b"\xff\xd8\xff"):
                import base64
                return "data:image/jpeg;base64," + base64.b64encode(data).decode("ascii")
            return super()._png_uri(data)

        def _refresh_external_state(self, force=False):
            if _panel_enabled(self, "live_analysis"):
                return super()._refresh_external_state(force=force)

        def configure_camera_views(self, specs):
            self._pending_camera_specs = specs
            if _panel_enabled(self, "live_analysis"):
                super().configure_camera_views(specs)
                self._pending_camera_specs = None

        def publish(self, **values):
            if _panel_enabled(self, "live_analysis"):
                pending = getattr(self, "_pending_camera_specs", None)
                if pending is not None:
                    self.configure_camera_views(pending)
                return super().publish(**values)

        def publish_frames(self, *, overhead_png, camera_views):
            if _panel_enabled(self, "live_analysis"):
                with self._pcla_lock:
                    status, telemetry = self._status_text, dict(self._telemetry)
                self.publish(status=status, telemetry=telemetry,
                             overhead_png=overhead_png, camera_views=camera_views)

        def configure_viewer(self, stream_url):
            """Host the verified viewer adapter beside this session's analysis."""
            self.stream_url = stream_url
            info = dashboard_support.prepare_local_metsr_vis(
                str(self.directory), self.viz_url, stream_url,
                follow_vehicle=True, zoom=15.5, smooth_motion=True,
                cache_dir=str(self.directory.parent.parent / "_viewer_cache"),
            )
            self._local_viz_url = info["url"]
            self.viz_frame_status = info.get("status", "")
            self.viz_frame_url = self._metsr_vis_frame_url()
            self._refresh_external_state(force=True)

        def _metsr_vis_frame_url(self, vehicle_id=None, vehicle_type=None):
            # PCLADashboard recomputes this URL when ego changes and on every
            # state refresh; keep those updates pointed at the local adapter.
            local_url = getattr(self, "_local_viz_url", None)
            if not local_url:
                return super()._metsr_vis_frame_url(vehicle_id, vehicle_type)
            return build_metsr_vis_url(
                local_url, stream_url=self.stream_url, map_id=self.metsr_viz_map,
                vehicle_id=self._metsr_vis_selected_vehicle_id() if vehicle_id is None else vehicle_id,
                vehicle_type=self._metsr_vis_selected_vehicle_type() if vehicle_type is None else vehicle_type,
            )

        def start(self):
            self.directory.mkdir(parents=True, exist_ok=True)
            self.external_directory = str(self.directory)
            self.external_min_update_interval_s = .05
            page = self._external_page_html().replace(
                "Scenic stop-sign search | PCLA adjacent-board patch", "interactive Scenic experiments | PCLA"
            ).replace("Scenic + PCLA stop-sign attack", "Scenic + PCLA experiments")
            (self.directory / "index.html").write_text(page, encoding="utf-8")
            self._refresh_external_state(force=True)
            return str(self.directory / "index.html")

    class InputCameraTap:
        """Observe the input batch after ScenarioRuntime applies sensor effects."""
        frames_patched = pixels_patched = meaningful_patched_frames = 0
        last_target_distance_m = minimum_target_distance_m = None

        def __init__(self, pcla, capture_enabled=None):
            self.camera_specs = [dict(spec) for spec in pcla.agent_instance.sensors()
                                 if spec.get("type") == "sensor.camera.rgb"]
            self._ids = {str(spec["id"]) for spec in self.camera_specs}
            self._interface = pcla.agent_instance.sensor_interface
            self._original = self._interface.get_data
            self._had_override = "get_data" in vars(self._interface)
            self._previous = vars(self._interface).get("get_data")
            self._latest = {}
            self._encoded = {}
            self._preview_encoded = {}

            def get_data(*args, **kwargs):
                import numpy as np
                batch = self._original(*args, **kwargs)
                if capture_enabled is not None and not capture_enabled():
                    return batch
                for sensor_id in self._ids:
                    sample = batch.get(sensor_id)
                    if sample is None:
                        continue
                    frame, data = sample
                    array = np.asarray(data)
                    if array.ndim == 3 and array.shape[2] >= 3:
                        self._latest[sensor_id] = (frame, array[:, :, :3][:, :, ::-1].copy())
                return batch

            self._wrapped = get_data
            self._interface.get_data = get_data

        def snapshots(self):
            for sensor_id, (frame, rgb) in self._latest.items():
                previous = self._encoded.get(sensor_id)
                if previous is None or previous[2] != frame:
                    self._encoded[sensor_id] = (sensor_id, cosim_runtime.image_array_to_png(rgb), frame)
            return dict(self._encoded)

        def preview_snapshots(self, encoder):
            result = {}
            for sensor_id, (frame, rgb) in self._latest.items():
                cached = self._preview_encoded.get(sensor_id)
                if cached is None or cached[0] is not rgb or cached[1] is not encoder:
                    cached = (rgb, encoder, encoder(rgb))
                    self._preview_encoded[sensor_id] = cached
                result[sensor_id] = (sensor_id, cached[2], frame)
            return result

        def close(self):
            if getattr(self._interface, "get_data", None) is self._wrapped:
                if self._had_override:
                    self._interface.get_data = self._previous
                else:
                    del self._interface.get_data

    class Observer(cosim_runtime.RunRuntime):
        """Observe either Scenic-owned PCLA or native Traffic Manager autopilot."""
        def __init__(self, args, spec, dashboard, best_provider, cancel_path, progress):
            super().__init__(args, spec, dashboard, best_provider)
            self.cancel_path = cancel_path
            self.progress = progress
            self._attached = False
            self._owns_tap = False
            self._last_progress_time = 0.0
            self.performance = RunPerformance()

            self.patch_requested = (spec.attack_enabled and spec.security_scenario == "stop_sign_patch"
                                    and args.stop_sign_patch_enabled)
            self.initial_actor_pose = None
            self.agent_compatibility = {}
            self.agent_input_contract = {}
            self.test_events = {}

            # configure_artifacts supplies the output path once this trial starts.
            self.run_base = None
            self.recorder = None
            self.driving_diagnostics = None
            self.v2x_collector = None
            self._v2x_failed = False
            self.metsr_run = None

            self.panels = getattr(args, "panel_visibility", None)
            if self.panels is None:
                self.panels = PanelVisibility(getattr(args, "session_dir", "."), getattr(args, "dashboard", {}),
                                              disabled=not getattr(args, "live_visuals", True))

            # Display sampling and trial scoring use separate clocks.
            from metsr.utils.dashboard.metrics import NetworkMetricsSampler
            self.network_metrics = NetworkMetricsSampler()
            self._metrics_every = getattr(args, "network_metrics_every",
                                          max(1, math.ceil(5.0 / float(args.timestep))))

            self.trial_metrics = TrialMetrics(args.free_flow_speed_mps)
            self._trial_metrics_finalized = False
            self._trial_network_time = None
            self._trial_network_snapshot = None
            self._trial_network_error = None
            self._trial_network_records = None

        def configure_artifacts(self, run_base, v2x_collector=None):
            self.run_base = Path(run_base)
            diagnostic_options = getattr(self.args, "diagnostics", {})
            if diagnostic_options.get("enabled"):
                from scenic_integration.driving_diagnostics import DrivingDiagnostics

                self.driving_diagnostics = DrivingDiagnostics(
                    self.run_base.with_name(self.run_base.name + "_driving.jsonl"),
                    sample_hz=diagnostic_options.get("sample_hz", 5.0))
            self.v2x_collector = v2x_collector
            self.panels.refresh(force=True)
            self._refresh_panels()
            self._publish_network_metrics()
            recording = getattr(self.args, "recording", {})
            if recording.get("enabled"):
                from metsr.utils.dashboard.recording import RunVideoRecorder
                root = recording.get("output_dir")
                if root:
                    # Include the session ID so custom output folders never
                    # overwrite videos from an earlier demo batch.
                    folder = Path(root).expanduser().resolve() / Path(self.args.session_dir).name
                else:
                    folder = Path(self.args.session_dir) / "videos"
                self.recorder = RunVideoRecorder(folder / self.run_base.name, recording["fps"])
            if self.v2x_collector is not None:
                self.v2x_collector.start_run(
                    Path(self.args.session_dir) / "v2x" / f"{self.run_base.name}.jsonl", self.spec)

        def _publish_network_metrics(self):
            if not getattr(self.args, "session_dir", None) or not _panel_enabled(self, "network_traffic"):
                return
            _atomic_json(Path(self.args.session_dir) / "network_metrics.json", dict(
                run=self.spec.run_number, round=self.spec.round_number, phase=self.spec.phase,
                **self.network_metrics.snapshot(),
            ))

        def _sample_network_metrics(self, time_s, **shared):
            if (not shared and getattr(self, "_trial_network_time", None) == time_s):
                shared = dict(network_snapshot=self._trial_network_snapshot,
                              network_error=self._trial_network_error)
            # The ordinary step already reads CARLA velocity for formal metrics.
            # Reuse that exact endpoint; never plot an older ego speed after a
            # panel is reopened, and retain a gap if the actor is unavailable.
            observed = getattr(self, "_ego_speed_sample", None)
            if observed is not None and observed[0] == time_s:
                speed = observed[1]
            else:
                try:
                    _, actor = self._ego()
                    velocity = actor.get_velocity()
                    speed = math.sqrt(velocity.x ** 2 + velocity.y ** 2 + velocity.z ** 2)
                except Exception:
                    speed = None
            return self.network_metrics.sample(
                self.simulation.metsr_client, time_s, ego_speed_mps=speed, **shared)

        def attach(self, simulation):
            if self._attached:
                return
            self._attached = True
            self.simulation = simulation
            self._release_teardown = register_pre_actor_teardown(simulation, self.close)
            self._sample_trial_network(0.0)
            shared = dict(network_snapshot=self._trial_network_snapshot,
                          network_error=self._trial_network_error)
            self.trial_metrics.begin(simulation.metsr_client, snapshot=self._trial_network_snapshot,
                                     network_error=self._trial_network_error)
            self._refresh_panels()
            if _panel_enabled(self, "network_traffic"):
                self._sample_network_metrics(0.0, **shared)
            self._publish_network_metrics()
            if getattr(self.args, "recording", {}).get("metsr_run"):
                self.metsr_run = _follow_trial(self)

        def before_step(self):
            if self.cancel_path.exists():
                raise Cancelled("Cancelled from the dashboard")
            self._refresh_panels()
            self._ensure_controller()
            # Start observer cameras before stepping so short runs can produce
            # their first callback; Scenic still exclusively owns ego controls.
            if self.panel is None and (self.recorder is not None
                                      or (_panel_enabled(self, "live_analysis")
                                          and getattr(self.args, "ego_controller", "pcla") == "autopilot")):
                _, actor = self._ego()
                self._update_camera(actor)

        def _refresh_panels(self):
            values = self.panels.refresh()
            previous_network = getattr(self, "_network_visible", None)
            self._network_visible = values["network_traffic"]
            if self.v2x_collector is not None:
                self.v2x_collector.set_live_enabled(values["live_v2x"])
            if not values["network_traffic"]:
                self.network_metrics.pause(self.stats.steps * self.args.timestep)
            elif previous_network is False and self._attached:
                self._sample_network_metrics(self.stats.steps * self.args.timestep)
                self._publish_network_metrics()
            if not values["live_analysis"] and self.recorder is None and self.panel is not None:
                self.panel.close()
                self.panel = None
                self.camera_views = {}
                self.overhead_png = None
                self._preview_images = {}

        def _ensure_controller(self):
            ego, actor = self._ego()
            diagnostic = getattr(self, "driving_diagnostics", None)
            if diagnostic is not None:
                diagnostic.attach(self.simulation, actor, self._carla_module())
            if self.initial_actor_pose is None:
                transform = actor.get_transform()
                weather = self.simulation.carla_world.get_weather()
                weather_fields = (
                    "cloudiness", "precipitation", "precipitation_deposits", "wind_intensity",
                    "sun_azimuth_angle", "sun_altitude_angle", "fog_density", "fog_distance",
                    "wetness", "fog_falloff", "scattering_intensity", "mie_scattering_scale",
                    "rayleigh_scattering_scale", "dust_storm",
                )
                self.initial_actor_pose = dict(
                    initial_x=float(transform.location.x), initial_y=float(transform.location.y),
                    initial_z=float(transform.location.z), initial_carla_yaw=float(transform.rotation.yaw),
                    ego_blueprint=actor.type_id,
                    carla_fixed_delta_seconds=(
                        self.simulation.carla_world.get_settings().fixed_delta_seconds
                    ),
                    weather_preset=self.args.weather,
                    carla_weather={
                        key: float(value) for key in weather_fields
                        if isinstance(value := getattr(weather, key, None), (int, float))
                    },
                )
            self.effects = getattr(ego, "test_runtime", None)
            pcla = getattr(ego, "pcla", None)
            if self.tap is None and pcla is not None:
                self.tap = getattr(self.effects, "stop_sign_tap", None)
                if self.tap is None and (_panel_enabled(self, "live_analysis") or self.recorder is not None):
                    self.tap = InputCameraTap(pcla, capture_enabled=lambda:
                        _panel_enabled(self, "live_analysis") or self.recorder is not None)
                    self._owns_tap = True
                if self.tap is not None and self.dashboard is not None:
                    self.dashboard.configure_camera_views(self.tap.camera_specs)
            if getattr(self, "ego_vehicle_id", None) is None:
                try:
                    self.ego_vehicle_id = self.simulation.getMetsrPrivateVehId(ego)
                except Exception:
                    self.ego_vehicle_id = getattr(ego, "name", 0)
            try:
                self.last_control = actor.get_control()
            except Exception:
                pass

        def _telemetry(self, actor):
            from metsr.utils.dashboard.telemetry import ego_telemetry

            ego, _ = self._ego()
            diagnostic = getattr(self, "driving_diagnostics", None)
            return ego_telemetry(actor, ego, agent_name=getattr(self.args, "pcla_agent", None),
                                 diagnostic_tracking=getattr(diagnostic, "latest_tracking", None))

        def _outcome(self):
            diagnostic = getattr(self, "driving_diagnostics", None)
            if diagnostic is not None and diagnostic.collision_blocked:
                return "collision_blocked"
            if self.patch_requested:
                return super()._outcome()
            # A disabled patch can accompany a braking attack; assess the stop
            # encounter without requiring pixels from an intentionally absent effect.
            return cosim_runtime.stop_outcome(self.stats)

        def _update_camera(self, actor):
            # Recording keeps native-size lossless snapshots. JPEG is only a
            # browser preview of the same pixels; it never enters the agent.
            preview = (getattr(getattr(self, "args", None), "camera_hz", None) is not None
                       and getattr(self, "recorder", None) is None)
            if self.panel is None:
                self.panel = cosim_runtime.CarlaSensorPanel(
                    self.simulation.carla_world, self._carla_module(), cosim_runtime._destroy_sensor,
                    vehicle_camera_enabled=(self.tap is None or not self.tap.camera_specs),
                    lidar_enabled=False,
                    camera_sensor_tick=observer_camera_interval(self.args),
                )
                self.panel.spawn_overhead_camera(z=self.args.carla_camera_z, target_actor=actor)
            vehicles = {str(actor.id): actor}
            self.panel.ensure_sensors(cosim_runtime.scenic_runtime._CarlaSensorState(vehicles),
                                      preferred_vehicle_ids=[str(actor.id)])
            # Capture pixels and frame ID together before encoding. A callback
            # may arrive during encoding or immediately after a waiting image;
            # neither can turn a dashboard placeholder into a recorded frame.
            snapshot = self.panel.latest_camera_snapshot
            self._birdseye_recording_snapshot = None
            if snapshot is None:
                self.overhead_png = self.panel.camera_png()
            else:
                pixels = snapshot.pixels
                if self.spec.candidate is not None and _panel_enabled(self, "live_analysis"):
                    pixels = cosim_runtime.annotate_overhead_target(
                        pixels, self.panel.camera_actor, self.spec.candidate.visual_location)
                    if preview:
                        from metsr.utils.dashboard.preview import encode_preview
                        self.overhead_png = encode_preview(pixels)
                    else:
                        self.overhead_png = cosim_runtime.image_array_to_png(pixels)
                elif preview:
                    self.overhead_png = Observer._preview_image(self, "overhead", snapshot)
                else:
                    self.overhead_png = self.panel.camera_snapshot_png(snapshot)
                self._birdseye_recording_snapshot = (self.overhead_png, snapshot.frame)
            if self.tap is not None:
                preview_snapshots = getattr(self.tap, "preview_snapshots", None)
                if preview and callable(preview_snapshots):
                    from metsr.utils.dashboard.preview import encode_preview
                    self.camera_views = preview_snapshots(encode_preview)
                else:
                    self.camera_views = self.tap.snapshots()
            Observer._update_observer_front_camera(self, actor)

        def _preview_image(self, view, snapshot):
            from metsr.utils.dashboard.preview import encode_preview
            cache = getattr(self, "_preview_images", None)
            if cache is None:
                cache = self._preview_images = {}
            cached = cache.get(view)
            if cached is None or cached[0] is not snapshot:
                cached = (snapshot, encode_preview(snapshot.pixels))
                cache[view] = cached
            return cached[1]

        def _update_observer_front_camera(self, actor):
            if self.tap is not None and self.tap.camera_specs:
                return
            if not self.panel.vehicle_camera_enabled:
                self.panel.vehicle_camera_enabled = True
                self.panel.ensure_sensors(
                    cosim_runtime.scenic_runtime._CarlaSensorState({str(actor.id): actor}),
                    preferred_vehicle_ids=[str(actor.id)])
            snapshot = self.panel.latest_vehicle_camera_snapshot
            if snapshot is not None:
                if not getattr(self, "_observer_camera_configured", False):
                    if self.dashboard is not None:
                        self.dashboard.configure_camera_views([
                            dict(id="ego_front", type="sensor.camera.rgb", width=960, height=540)])
                    self._observer_camera_configured = True
                self.camera_views = {"ego_front": ("Ego front camera",
                    (Observer._preview_image(self, "front", snapshot)
                     if getattr(getattr(self, "args", None), "camera_hz", None) is not None
                        and getattr(self, "recorder", None) is None
                     else self.panel.vehicle_camera_snapshot_png(snapshot)), snapshot.frame)}

        def _record_video(self, actor):
            now = self.stats.steps * self.args.timestep
            if self.recorder is None or not self.recorder.due(now):
                return
            self._update_camera(actor)
            views = dict(self.camera_views)
            birdseye = getattr(self, "_birdseye_recording_snapshot", None)
            if birdseye is not None:
                views["birdseye"] = ("Ego bird's-eye view", *birdseye)
            self.recorder.capture(now, views)

        def after_step(self):
            self._refresh_panels()
            self._ensure_controller()
            self.test_events = scenario_test_records(self.simulation)
            _, actor = self._ego()
            if self.spec.candidate is not None:
                if self._owns_tap:
                    distance = cosim_runtime._distance(actor.get_location(), self.spec.candidate.visual_location)
                    self.tap.last_target_distance_m = distance
                    self.tap.minimum_target_distance_m = min(
                        distance, self.tap.minimum_target_distance_m
                        if self.tap.minimum_target_distance_m is not None else distance,
                    )
            self._ordinary_step(actor)
            self._record_video(actor)
            sim_time = self.stats.steps * self.args.timestep
            if (self.v2x_collector is not None
                    and self.stats.steps % self.args.v2x["every_n_steps"] == 0):
                try:
                    _consume_v2x_commands(self.v2x_collector, getattr(self.args, "session_dir", None))
                    shared = {}
                    if (self._trial_network_time == sim_time
                            and self._trial_network_records is not None
                            and getattr(self, "_trial_network_projected", False)):
                        shared["network_records"] = self._trial_network_records
                    self.v2x_collector.sample(
                        self.simulation.metsr_client, sim_time, self.ego_vehicle_id, **shared)
                except Exception:
                    self._v2x_failed = True
                    raise
            if (_panel_enabled(self, "network_traffic")
                    and self.stats.steps % self._metrics_every == 0):
                shared = {}
                if self._trial_network_time == sim_time:
                    shared = dict(network_snapshot=self._trial_network_snapshot,
                                  network_error=self._trial_network_error)
                self._sample_network_metrics(sim_time, **shared)
                self._publish_network_metrics()
            now = time.monotonic()
            # Progress is a lightweight status write, independent of the map
            # and camera cadence. A slow AV action must not leave the previous
            # startup message visible until ten more simulation steps finish.
            if (getattr(self.args, "live_visuals", True)
                    and now - self._last_progress_time >= 0.25):
                self.progress(self.stats.steps * self.args.timestep)
                self._last_progress_time = now

        def _ordinary_step(self, actor):
            self.stats.steps += 1
            diagnostic = getattr(self, "driving_diagnostics", None)
            if diagnostic is not None:
                diagnostic.sample(self.stats.steps * self.args.timestep)
            queue = len(getattr(self.simulation, "bubble_spawn_queue", ()) or ())
            self.stats.max_bubble_queue = max(self.stats.max_bubble_queue, queue)
            self.stats.max_carla_actors = max(self.stats.max_carla_actors,
                                             len(getattr(self.simulation, "carla_actors", ()) or ()))
            self.stats.queue_vehicle_s += queue * self.args.timestep
            try:
                velocity = actor.get_velocity()
                ego_speed_mps = math.sqrt(velocity.x ** 2 + velocity.y ** 2 + velocity.z ** 2)
            except Exception:
                ego_speed_mps = None
            if ego_speed_mps is not None and ego_speed_mps * 3.6 < 1.0:
                self.stats.ego_stopped_s += self.args.timestep
            if self.spec.candidate is not None:
                self._observe_stop(actor)
            if self.stats.steps % getattr(self.args, "trial_metrics_every", self.args.dashboard_every) == 0:
                share_v2x = (getattr(self, "v2x_collector", None) is not None
                             and self.stats.steps % self.args.v2x["every_n_steps"] == 0)
                self._sample_trial_network(self.stats.steps * self.args.timestep, for_v2x=share_v2x)
            time_s = self.stats.steps * self.args.timestep
            self._ego_speed_sample = (time_s, ego_speed_mps)
            shared = {}
            if self._trial_network_time == time_s:
                shared = dict(network_snapshot=self._trial_network_snapshot,
                              network_error=self._trial_network_error)
            self.trial_metrics.observe(time_s, ego_speed_mps, **shared)
            if _panel_enabled(self, "live_analysis") and self.stats.steps % self.args.render_every == 0:
                try:
                    records = (self._trial_network_records
                               if self._trial_network_time == time_s else None)
                    render_with_records(self.simulation.metsr_client,
                        network_records=records,
                        transform_coords=getattr(self, "_trial_network_projected", False))
                    self.render_error = ""
                except Exception as exc:
                    self.render_error = str(exc)
            if _panel_enabled(self, "live_analysis") and self.stats.steps % self.args.camera_every == 0:
                self._update_camera(actor)
            if _panel_enabled(self, "live_analysis") and self.stats.steps % self.args.dashboard_every == 0:
                self.dashboard.publish(
                    status=f"Round {self.spec.round_number} | {self.spec.phase} | {self.spec.safety_scenario}",
                    telemetry=self._telemetry(actor), ego_vehicle_id=self.ego_vehicle_id,
                    overhead_png=self.overhead_png, camera_views=self.camera_views,
                )
            elif _panel_enabled(self, "live_analysis") and self.stats.steps % self.args.camera_every == 0:
                self.dashboard.publish_frames(overhead_png=self.overhead_png, camera_views=self.camera_views)

        def _sample_trial_network(self, time_s, *, for_v2x=False):
            self._trial_network_time = time_s
            self._trial_network_snapshot = self._trial_network_error = None
            self._trial_network_records = None
            self._trial_network_projected = for_v2x
            try:
                if for_v2x or _panel_enabled(self, "live_analysis"):
                    # Share only observations from this completed step. V2X
                    # uses projected coordinates, the map uses geographic ones;
                    # coordinate mismatches must perform their own query.
                    self._trial_network_records = query_network_records(
                        self.simulation.metsr_client, transform_coords=for_v2x)
                    self._trial_network_snapshot = snapshot_from_records(self._trial_network_records)
                else:
                    self._trial_network_snapshot = query_network_snapshot(self.simulation.metsr_client)
            except Exception as exc:
                self._trial_network_error = str(exc) or type(exc).__name__
            if _panel_enabled(self, "network_traffic"):
                self.network_metrics.observe_departures(
                    self._trial_network_snapshot, time_s, network_error=self._trial_network_error)

        def _finalize_trial_metrics(self):
            if self._trial_metrics_finalized:
                return
            self._trial_metrics_finalized = True
            if not self._attached:
                return
            time_s = self.stats.steps * self.args.timestep
            # One inventory before teardown, outside the timed Scenic run loop.
            # Include agent and unexpected sensors as well as our observer panel.
            self.carla_runtime = carla_runtime_snapshot(self.simulation, getattr(self, "panel", None))
            self.carla_runtime["simulation_time_s"] = time_s
            if self._trial_network_time != time_s:
                self._sample_trial_network(time_s)
                # Ego has already been observed at this timestamp; this only
                # covers a final network interval shorter than its cadence.
                self.trial_metrics.observe(time_s, None,
                    network_snapshot=self._trial_network_snapshot, network_error=self._trial_network_error)
            self.trial_metrics.finish_counters(self.simulation.metsr_client)

        def _observe_stop(self, actor):
            """Safety outcomes remain sampled even when live analysis is closed."""
            speed_kmh = cosim_runtime.pcla_dashboard._speed_kmh(actor)
            location = actor.get_location()
            waypoint = self.spec.candidate.route_waypoint
            transform = getattr(waypoint, "transform", None)
            target = getattr(transform, "location", None)
            if target is None:
                target = self.spec.candidate.route_location
            distance = cosim_runtime._horizontal_distance(location, target)
            progress = lateral = None
            rotation = getattr(transform, "rotation", None)
            if rotation is not None:
                yaw = math.radians(float(getattr(rotation, "yaw", 0.0)))
                dx, dy = float(location.x) - float(target.x), float(location.y) - float(target.y)
                progress = dx * math.cos(yaw) + dy * math.sin(yaw)
                lateral = -dx * math.sin(yaw) + dy * math.cos(yaw)
            cosim_runtime.observe_stop(
                self.stats, time_s=self.stats.steps * self.args.timestep,
                timestep_s=self.args.timestep, speed_kmh=speed_kmh, distance_m=distance,
                progress_m=progress, lateral_m=lateral,
                lane_width_m=float(getattr(waypoint, "lane_width", 3.5) or 3.5))

        def finish(self, status="finished", error=""):
            if self.summary is not None:
                return self.summary
            self._finalize_trial_metrics()
            if self.spec.candidate is not None:
                row = super().finish(status, error)
                meaningful = int(getattr(self.tap, "meaningful_patched_frames", 0))
                row["meaningful_patched_frames"] = meaningful
                if (row["status"] == "finished" and self.patch_requested
                        and meaningful < self.args.attack_min_valid_frames):
                    row["status"] = "invalid_patch"
                    row["error"] = (f"Only {meaningful} meaningful patched camera frames; "
                                    f"need {self.args.attack_min_valid_frames}. Check site, route, and trigger.")
            else:
                row = dict(
                    run=self.spec.run_number, seed=self.spec.seed, phase=self.spec.phase,
                    candidate_index=None, status=status, error=error,
                    attack_enabled=self.spec.attack_enabled, patched_frames=0, patched_pixels=0,
                    congestion_score_s=self.stats.congestion_score_s,
                    network_delay_s=self.stats.network_delay_s,
                    queue_vehicle_s=self.stats.queue_vehicle_s,
                    ego_stopped_s=self.stats.ego_stopped_s,
                    avg_network_speed_mps=self.stats.avg_network_speed_mps,
                    max_bubble_queue=self.stats.max_bubble_queue,
                    max_carla_actors=self.stats.max_carla_actors,
                    route="" if self.route_path is None else str(self.route_path),
                )
                self.summary = row
            row.update(round=self.spec.round_number, safety_scenario=self.spec.safety_scenario,
                       security_scenario=self.spec.security_scenario, test_events=self.test_events,
                       steps=self.stats.steps, patch_requested=self.patch_requested,
                       ego_controller=getattr(self.args, "ego_controller", "pcla"),
                       pcla_agent=(self.args.pcla_agent
                                   if getattr(self.args, "ego_controller", "pcla") == "pcla" else None),
                       agent_compatibility=self.agent_compatibility,
                       agent_input_contract=getattr(self, "agent_input_contract", {}),
                       agent_startup_seconds=getattr(self, "agent_startup_seconds", {}))
            row.update(self.trial_metrics.summary())
            performance = getattr(self, "performance", None)
            if performance is not None:
                row.update(performance.summary(self.stats.steps * self.args.timestep,
                    requested_seconds=getattr(self.args, "length", None),
                    completed=row["status"] == "finished"))
            row["display_hz"] = getattr(self.args, "display_hz", None)
            row["live_visuals"] = getattr(self.args, "live_visuals", True)
            row["camera_hz"] = getattr(self.args, "camera_hz", None)
            row["observer_camera_sensor_tick_s"] = observer_camera_interval(self.args)
            row["carla_runtime"] = getattr(self, "carla_runtime", None)
            self._save_artifact_summary(row)
            if self.initial_actor_pose:
                row.update(self.initial_actor_pose)
            metsr_run = getattr(self, "metsr_run", None)
            if metsr_run is not None:
                row["metsr_run"] = str(metsr_run.run_dir)
                metsr_run.close()  # A trial that failed before Scenic tore it down.
                metsr_run.record.update(
                    status=_METSR_STATUS.get(row["status"], "completed"), error=row["error"] or None,
                    cosimulation={name: row.get(name) for name in _TRIAL_OUTCOMES})
            return row

        def _save_artifact_summary(self, row):
            diagnostic = getattr(self, "driving_diagnostics", None)
            if diagnostic is not None:
                row["driving_diagnostics"] = diagnostic.summary()
            if self.recorder is not None:
                row["recording"] = self.recorder.summary()
            if self.v2x_collector is not None:
                row["v2x"] = self.v2x_collector.summary()
            if self.run_base is not None:
                metrics_path = self.run_base.with_name(self.run_base.name + "_network_metrics.csv")
                row["network_metrics_csv"] = str(self.network_metrics.write_csv(metrics_path))

        def close(self):
            if self.closed:
                return
            diagnostic = getattr(self, "driving_diagnostics", None)
            if diagnostic is not None:
                diagnostic.sample(self.stats.steps * self.args.timestep, force=True)
                diagnostic.close()
            finalize = getattr(self, "_finalize_trial_metrics", None)
            if callable(finalize):
                finalize()
            if getattr(self, "metsr_run", None) is not None:
                self.metsr_run.close()  # While the actors of this trial still exist.
            refresh = getattr(self, "_refresh_panels", None)
            if callable(refresh):
                refresh()
            self.closed = True
            try:
                if self.recorder is not None:
                    self.recorder.close()
            finally:
                try:
                    if self.v2x_collector is not None:
                        try:
                            if not self._v2x_failed and self.stats.steps:
                                _consume_v2x_commands(self.v2x_collector, getattr(self.args, "session_dir", None))
                                self.v2x_collector.sample(
                                    self.simulation.metsr_client, self.stats.steps * self.args.timestep,
                                    self.ego_vehicle_id)
                        finally:
                            self.v2x_collector.finish_run()
                            _consume_v2x_commands(self.v2x_collector, getattr(self.args, "session_dir", None))
                finally:
                    try:
                        if self._owns_tap and self.tap is not None:
                            self.tap.close()
                    finally:
                        try:
                            if self.panel is not None:
                                self.panel.close()
                                self.panel = None
                        finally:
                            self._release_teardown()
                            if (self.simulation is not None and self.stats.steps
                                    and _panel_enabled(self, "network_traffic")):
                                time_s = self.stats.steps * self.args.timestep
                                shared = {}
                                if getattr(self, "_trial_network_time", None) == time_s:
                                    shared = dict(network_snapshot=self._trial_network_snapshot,
                                                  network_error=self._trial_network_error)
                                self._sample_network_metrics(time_s, **shared)
                                self._publish_network_metrics()
                            if self.summary is not None:
                                self._save_artifact_summary(self.summary)

    return FileDashboard, Observer


def _install_native_hooks(simulation_cls, controllers, holder, args, cosim_runtime, *, spawn_utils=None):
    """Scope constructor-running Scenic hooks to this isolated batch process."""
    original_step = simulation_cls.step
    original_run = getattr(simulation_cls, "_run", None)
    owned_run = "_run" in vars(simulation_cls)
    original_tick_carla = getattr(simulation_cls, "tick_carla", None)
    owned_tick_carla = "tick_carla" in vars(simulation_cls)
    original_destroy = getattr(simulation_cls, "destroy", None)
    owned_destroy = "destroy" in vars(simulation_cls)
    original_bubble_update = getattr(simulation_cls, "update_bubble_objects", None)
    owned_bubble_update = "update_bubble_objects" in vars(simulation_cls)
    original_factory = controllers.create_scenic_pcla
    original_spawn = None if spawn_utils is None else spawn_utils.prepare_carla_spawn
    original_cleanup_report = getattr(spawn_utils, "report_cleanup_failure", None)

    def record_departure_cleanup(runtime, action, error):
        if getattr(runtime, "pending_departure", None) is not None:
            runtime.departure_cleanup_errors.append(dict(action=str(action), error=_error_message(error)))

    def report_cleanup_failure(action, error):
        record_departure_cleanup(holder.current, action, error)
        return original_cleanup_report(action, error)

    def prepare_spawn(simulation, obj, native_state=None):
        runtime = holder.current
        selected = getattr(runtime, "initial_carla_transform", None)
        if (selected is not None and native_state is None
                and obj is getattr(simulation, "ego", None)
                and getattr(obj, "carlaActor", None) is None
                and getattr(obj, "snapToGround", False)):
            location, rotation = selected.location, selected.rotation
            current_rotation = spawn_utils.utils.scenicToCarlaRotation(obj.orientation)
            yaw_difference = (current_rotation.yaw - rotation.yaw + 180) % 360 - 180
            if (math.isclose(obj.position.x, location.x, rel_tol=0, abs_tol=1e-4)
                    and math.isclose(obj.position.y, -location.y, rel_tol=0, abs_tol=1e-4)
                    and abs(yaw_difference) < 1e-4):
                # Object2D discards position.z. The native ground snap searches
                # from z=0, which can select a lower, distant lane on Town12.
                # Reuse the selected CARLA road pose instead of searching again.
                # Match Scenic's existing 0.5 m vehicle spawn clearance.
                blueprint = spawn_utils.actor_utils.prepare_actor_blueprint(
                    obj, simulation.blueprintLib)
                carla = spawn_utils.carla
                transform = carla.Transform(
                    carla.Location(x=location.x, y=location.y, z=location.z + 0.5),
                    carla.Rotation(pitch=rotation.pitch, yaw=rotation.yaw, roll=rotation.roll),
                )
                print(f"Scenic dashboard initial ego spawn: preserving selected road pose "
                      f"at {transform.location}, rotation {transform.rotation}", flush=True)
                return blueprint, transform, None
        return original_spawn(simulation, obj, native_state=native_state)

    def step(simulation, *positional, **keywords):
        runtime = holder.current
        if runtime is None:
            return original_step(simulation, *positional, **keywords)
        try:
            runtime.attach(simulation)
            runtime.before_step()
            result = original_step(simulation, *positional, **keywords)
            runtime.after_step()
            return result
        except BaseException as exc:
            try:
                if isinstance(exc, Exception):
                    from scenic_integration.ego_departure import classify_bubble_departure

                    departure = classify_bubble_departure(simulation, exc)
                    if departure is not None:
                        runtime.pending_departure = departure
                        runtime.departure_cleanup_errors = []
                        # Scenic tears down a failed simulation before simulate()
                        # returns, so retain recorded observations while still live.
                        runtime.interrupted_records = deepcopy(getattr(simulation, "records", {}) or {})
                        raise departure from exc
                raise
            finally:
                try:
                    runtime.close()
                except Exception as cleanup_error:
                    record_departure_cleanup(runtime, "closing the run observer", cleanup_error)
                    # Preserve the primary failure; an off-road trial may only
                    # continue if its complete teardown also succeeds.

    def run(simulation, *positional, **keywords):
        runtime = holder.current
        timer = getattr(runtime, "performance", None)
        if timer is None:
            return original_run(simulation, *positional, **keywords)
        timer.start()
        try:
            return original_run(simulation, *positional, **keywords)
        finally:
            timer.stop()

    def tick_carla(simulation, *positional, **keywords):
        timer = getattr(holder.current, "performance", None)
        if timer is None:
            return original_tick_carla(simulation, *positional, **keywords)
        started = time.perf_counter()
        try:
            return original_tick_carla(simulation, *positional, **keywords)
        finally:
            timer.record_carla_tick(max(0.0, time.perf_counter() - started))

    def destroy(simulation, *positional, **keywords):
        # Native pre-actor callbacks can run after METS-R road release/reset.
        # Capture endpoints before either operation changes the trial state.
        try:
            runtime = holder.current
            finalize = getattr(runtime, "_finalize_trial_metrics", None)
            if getattr(runtime, "simulation", None) is simulation and callable(finalize):
                try:
                    finalize()
                except Exception as exc:
                    record_departure_cleanup(runtime, "finalizing trial metrics", exc)
                    print(f"Could not finalize trial metrics before teardown: {_error_message(exc)}", flush=True)
        finally:
            result = original_destroy(simulation, *positional, **keywords)
        return result

    def update_bubble_objects(simulation, *positional, **keywords):
        # Scenic initializes this counter with physical roads each step, but
        # vehicle segmentIds also include connectors (e.g. cont/660/737).
        # Count those segments without changing the physical-road inventory or
        # the native vehicle-promotion decisions below.
        from collections import Counter

        simulation.road_pop_density = Counter(simulation.road_pop_density)
        return original_bubble_update(simulation, *positional, **keywords)

    def create_pcla(simulation, ego, agent_type, route, route_output):
        runtime = holder.current
        if runtime is not None:
            if runtime.cancel_path.exists():
                raise Cancelled("Cancelled before PCLA initialization")
            output = Path(args.route_output_dir) / f"run_{runtime.spec.run_number:04d}.xml"
            if (route is None and runtime.spec.candidate is not None
                    and runtime.spec.safety_scenario == "none"):
                report = getattr(runtime, "startup_progress", None)
                if callable(report):
                    report("Building the AV agent route through the selected stop sign")
                route = str(cosim_runtime.generate_route_via_stop(
                    controllers._import_pcla(args.pcla_dir), simulation.carla_client,
                    ego.carlaActor, runtime.spec.candidate, output, args.route_min_distance_m,
                    route_planner=simulation.grp,
                ))
            route_output = str(output)
            runtime.route_path = Path(route or route_output)
            report = getattr(runtime, "startup_progress", None)
            if callable(report):
                report(f"Initializing AV agent {agent_type} and its sensors")
        pcla = original_factory(simulation, ego, agent_type, route, route_output)
        if runtime is not None:
            runtime.agent_input_contract = getattr(pcla, "_pcla_input_contract", {})
            runtime.agent_startup_seconds = dict(getattr(pcla, "_pcla_startup_timings", {}))
        if agent_type in ("impromptu_vla", "alpamayo2_edge") and runtime is not None:
            run_base = getattr(runtime, "run_base", None)
            if run_base is not None:
                try:
                    pcla.agent_instance.set_audit_path(
                        Path(run_base).with_name(Path(run_base).name + f"_{agent_type}.jsonl"))
                except Exception:
                    pcla.cleanup(destroy_vehicle=False)
                    raise
        if (agent_type.split("_", 1)[0] in {"lmdrive", "simlingo", "tfv4", "tfv5", "tfv6"}
                or agent_type.split("_")[:2] == ["carl", "plant"]):
            from scenic_integration.agent_compat import configure_agent
            try:
                compatibility = configure_agent(pcla.agent_instance, agent_type)
            except Exception:
                try:
                    pcla.cleanup(destroy_vehicle=False)
                except Exception:
                    pass  # Preserve the compatibility error.
                raise
            if runtime is not None:
                runtime.agent_compatibility = compatibility
            print(f"Scenic dashboard agent compatibility: {json.dumps(compatibility)}", flush=True)
        map_dir = getattr(args, "agent_map_dir", None)
        if map_dir is not None and agent_type.split("_", 1)[0] == "carl":
            # CaRL/Roach creates its BEV observer on the first action, after
            # construction. An absolute folder selects our generated map cache.
            pcla.agent_instance.config.map_folder = str(Path(map_dir).resolve())
        if runtime is not None and agent_type.split("_", 1)[0] == "minddrive":
            checkpoint_audit = getattr(getattr(pcla.agent_instance, "model", None),
                                       "_pcla_minddrive_checkpoint_guard", None)
            if isinstance(checkpoint_audit, dict):
                runtime.agent_compatibility["checkpoint_loading"] = deepcopy(checkpoint_audit)
        diagnostic = getattr(runtime, "driving_diagnostics", None)
        if diagnostic is not None:
            diagnostic.attach(simulation, ego.carlaActor, runtime._carla_module())
            diagnostic.watch_policy(pcla, agent_type)
        report = getattr(runtime, "startup_progress", None)
        if callable(report):
            report("AV model and sensors ready; starting the first action")
        return pcla

    simulation_cls.step = step
    if callable(original_run):
        simulation_cls._run = run
    if callable(original_tick_carla):
        simulation_cls.tick_carla = tick_carla
    if callable(original_destroy):
        simulation_cls.destroy = destroy
    if callable(original_bubble_update):
        simulation_cls.update_bubble_objects = update_bubble_objects
    controllers.create_scenic_pcla = create_pcla
    if spawn_utils is not None:
        spawn_utils.prepare_carla_spawn = prepare_spawn
    if callable(original_cleanup_report):
        spawn_utils.report_cleanup_failure = report_cleanup_failure

    def restore():
        if simulation_cls.step is step:
            simulation_cls.step = original_step
        if callable(original_run) and simulation_cls._run is run:
            if owned_run:
                simulation_cls._run = original_run
            else:
                delattr(simulation_cls, "_run")
        if callable(original_tick_carla) and simulation_cls.tick_carla is tick_carla:
            if owned_tick_carla:
                simulation_cls.tick_carla = original_tick_carla
            else:
                delattr(simulation_cls, "tick_carla")
        if callable(original_destroy) and simulation_cls.destroy is destroy:
            if owned_destroy:
                simulation_cls.destroy = original_destroy
            else:
                delattr(simulation_cls, "destroy")
        if callable(original_bubble_update) and simulation_cls.update_bubble_objects is update_bubble_objects:
            if owned_bubble_update:
                simulation_cls.update_bubble_objects = original_bubble_update
            else:
                delattr(simulation_cls, "update_bubble_objects")
        if controllers.create_scenic_pcla is create_pcla:
            controllers.create_scenic_pcla = original_factory
        if spawn_utils is not None and spawn_utils.prepare_carla_spawn is prepare_spawn:
            spawn_utils.prepare_carla_spawn = original_spawn
        if callable(original_cleanup_report) and spawn_utils.report_cleanup_failure is report_cleanup_failure:
            spawn_utils.report_cleanup_failure = original_cleanup_report
    return restore


def _run_autoware(config: dict[str, Any], session_dir: Path) -> int:
    """Run externally clocked trials, keeping each phase's evidence separate."""
    from ...autoware.run import run_trial
    from ...autoware.lidar import LidarPlan
    from ...autoware.signals import SignalPlan
    from .agent_catalog import registry_root

    connection, options = config["connection"], config["autoware"]
    cancel = session_dir / "cancel.requested"
    specs = build_run_specs([], config)
    rows = []
    samples = []
    completed = 0
    phase = None

    def checkpoint():
        if cancel.exists():
            raise Cancelled("Autoware trial cancelled")

    def report(message, sample=None, *, state="running"):
        if sample is not None:
            if not config["performance"]["live_visuals"]:
                return
            samples.append(dict(time_s=sample["t"], v=sample["v"], goal_m=sample["goal_m"],
                                light=sample["light"], brake=sample["brake"], throttle=sample["throttle"],
                                steer=sample["steer"], drive_s=sample.get("drive_s"),
                                reference_light=sample.get("reference_light"),
                                lidar_offset_m=sample.get("lidar_offset_m"),
                                security_active=sample.get("security_active", False)))
        else:
            print(message, flush=True)
        _atomic_json(session_dir / "progress.json", dict(
            state=state, message=message, completed=completed, total=len(specs), phase=phase, samples=samples))

    for spec in specs:
        phase = spec.phase
        samples.clear()
        row = dict(run=spec.run_number, round=spec.round_number, phase=phase, route=options["route"],
                   controller="autoware", town="Town01", security_scenario=spec.security_scenario,
                   attack_enabled=spec.attack_enabled)
        output = session_dir / "autoware"
        kwargs = {}
        if spec.security_scenario != "none":
            output /= f"{spec.run_number:03d}_{phase}"
            if spec.security_scenario == "sensor_spoofing":
                kwargs["lidar_plan"] = LidarPlan.from_config(config, phase)
            else:
                kwargs["signal_plan"] = SignalPlan.from_config(config, phase)
        try:
            checkpoint()
            root = registry_root(connection["pcla_dir"])
            if root is None:
                raise ValueError("Set the PCLA directory for the Autoware sensor kit")
            result = run_trial(root, options["route"], options["container"], output,
                               host=connection["carla_host"], checkpoint=checkpoint, report=report, **kwargs)
            checkpoint()
        except (Cancelled, KeyboardInterrupt):
            _write_results(session_dir, [*rows, dict(row, status="cancelled")])
            report("Autoware trial cancelled", state="cancelled")
            return 130
        except Exception as exc:
            traceback.print_exc()
            message = str(exc) or type(exc).__name__
            _write_results(session_dir, [*rows, dict(row, status="failed", error=message)])
            report(message, state="failed")
            return 1
        arrived = result["stopped_at_goal"]
        final = result["final"]
        row.update(status="finished" if arrived else "failed", duration_s=final["t"],
                   ego_speed_max_mps=result["vmax"], goal_m=final["goal_m"], final_speed_mps=final["v"],
                   **{key: result[key] for key in ("engaged_s", "travel_m", "max_offset_m", "stopped_at_goal")})
        baseline = (rows[-1] if phase == "attack" and rows and rows[-1]["phase"] == "baseline"
                    and rows[-1]["round"] == spec.round_number and rows[-1]["status"] == "finished" else None)
        if "lidar_plan" in kwargs:
            row.update(result["lidar"])
            if not row["lidar_verified"] or row["localization_samples"] < 3:
                row["status"] = "inconclusive"
            elif baseline:
                row["localization_delta_m"] = row["localization_mean_m"] - baseline["localization_mean_m"]
                if baseline["max_offset_m"] is not None and row["max_offset_m"] is not None:
                    row["lane_offset_delta_m"] = row["max_offset_m"] - baseline["max_offset_m"]
        if "signal_plan" in kwargs:
            row.update(result["signal"])
            if not row["signal_verified"]:
                row["status"] = "inconclusive"
            if baseline and row["signal_verified"] and row["crossing_s"] is not None and baseline["crossing_s"] is not None:
                row["crossing_delta_s"] = round(row["crossing_s"] - baseline["crossing_s"], 3)
        rows.append(row)
        completed += 1
        _write_results(session_dir, rows)
        if row["status"] == "inconclusive":
            outcome = ("Insufficient LiDAR or localization observations during the event" if "lidar_plan" in kwargs
                       else "Inconclusive signal evidence before the stop line")
        else:
            outcome = "Stopped at goal" if arrived else "Drive timed out before a confirmed stop"
        message = f"{phase.capitalize()} drive. {outcome}. Traveled {result['travel_m']:.2f} m, {final['goal_m']:.2f} m remaining."
        if phase == "baseline" and row["status"] != "finished":
            report(message + " Skipping the unmatched attack.", state="failed")
            return 1
        if completed < len(specs):
            report(message)
    failed = sum(r["status"] != "finished" for r in rows)
    if failed and len(rows) > 1:
        message = f"{failed} of {len(rows)} drives failed or had insufficient evidence. See trial results."
    report(message, state="failed" if failed else "completed")
    return 1 if failed else 0


def run_batch(config: dict[str, Any], session_dir: Path) -> int:
    """Run a requested batch in the child process, keeping its browser responsive."""
    if config["scenic"].get("ego_controller") == "autoware":
        return _run_autoware(config, session_dir)

    from scenic_integration.ego_departure import EgoOffRoad
    from metsr.utils.dashboard.startup import StartupTimings

    # Some PCLA agents enable W&B in their bundled configs. A background
    # dashboard worker must not require an interactive cloud-service login.
    os.environ.setdefault("WANDB_MODE", "disabled")
    session_dir = Path(session_dir).resolve()
    session_dir.mkdir(parents=True, exist_ok=True)
    config = deepcopy(config)
    live_visuals = config.get("performance", {}).get("live_visuals", True)
    panels = PanelVisibility(session_dir, config.get("dashboard", {}), disabled=not live_visuals)
    panels.refresh(force=True)
    rows: list[dict[str, Any]] = []
    simulator = dashboard = runtime = v2x_collector = None
    restore_hooks = lambda: None
    restore_bubble_index = lambda: None
    restore_bubble_mapping = lambda: None
    restore_network_cache = lambda: None
    restore_geometry_cache = lambda: None
    restore_carla_map_cache = lambda: None
    restore_agent_startup = lambda: None
    restore_route_planner_cache = lambda: None
    restore_polygon_sampling = lambda: None
    restore_destination_routing = lambda: None
    restore_model_settings = lambda: None
    completed = total = 0
    cancel_path = session_dir / "cancel.requested"
    startup_timings = StartupTimings(session_dir / "startup_timings.json")

    def progress(state, message, **values):
        startup_timings.update(state, message, run=values.get("run"),
                               round_number=values.get("round"))
        _atomic_json(session_dir / "progress.json", dict(
            state=state, message=message, completed=completed, total=total, **values,
        ))

    def startup_stage(message):
        if cancel_path.exists():
            raise Cancelled("Cancelled during startup")
        print(message, flush=True)
        progress("initializing", message,
                 **(dict(run=runtime.spec.run_number, round=runtime.spec.round_number)
                    if runtime is not None else {}))
        if dashboard is not None and panels.enabled("live_analysis"):
            telemetry = dict(state="initializing", completed=completed, total=total)
            if runtime is not None:
                telemetry.update(run=runtime.spec.run_number, round=runtime.spec.round_number,
                                 phase=runtime.spec.phase, seed=runtime.spec.seed)
            dashboard.publish(status=message, telemetry=telemetry)

    last_discovery_update = 0.0

    def discovery_progress(message):
        nonlocal last_discovery_update
        if cancel_path.exists():
            raise Cancelled("Cancelled during stop-sign discovery")
        now = time.monotonic()
        if now - last_discovery_update >= 0.25:
            last_discovery_update = now
            startup_stage(message)

    try:
        progress("initializing", "Loading simulation dependencies")
        _write_results(session_dir, rows)
        if cancel_path.exists():
            raise Cancelled("Cancelled before initialization")
        for label, key in (("OpenDRIVE", "opendrive_map"), ("SUMO/METS-R", "sumo_map")):
            map_path = Path(config["connection"][key])
            if not map_path.is_file():
                raise FileNotFoundError(
                    f"{label} map is missing: {map_path}. Select the Town12 OpenDRIVE/SUMO "
                    "pair matching your CARLA server in the dashboard connection settings."
                )
        selector = config["scenic"].get("pcla_agent")
        if (config["scenic"]["ego_controller"] == "pcla"
                and selector in ("impromptu_vla", "alpamayo2_edge")):
            if selector == "alpamayo2_edge":
                from scenic_integration import alpamayo2_edge as adapter
                startup_stage("Checking the Alpamayo 2 Edge model server")
            else:
                from scenic_integration import impromptu_vla as adapter
                startup_stage("Checking the Impromptu VLA model server")
            settings = config.get(selector, {})
            restore_model_settings = adapter.install_settings(settings)
            _atomic_json(session_dir / f"{selector}.json", adapter.preflight(settings))
        import scenic
        from scenic import setDebuggingOptions
        from scenic.core.utils import setSeed
        from scenic.simulators.cosim import CosimSimulator
        from scenic.simulators.cosim import simulator as cosim_module
        from scenic_integration import controllers
        from scenic_integration.bubble_index import install_bubble_index
        from scenic_integration.bubble_mapping import install_bubble_mapping
        from scenic_integration.network_cache import install_network_cache
        from scenic_integration.geometry_cache import install_geometry_cache
        from scenic_integration.carla_map_cache import install_carla_map_cache
        from scenic_integration.agent_startup import install_agent_startup
        from scenic_integration.route_planner_cache import install_route_planner_cache
        from scenic_integration.polygon_sampling import install_polygon_sampling
        from scenic_integration.scenic_diagnostics import scenic_runtime_diagnostics
        from scenic_integration.carla_connection import (
            reuse_carla_connection, unwrap_carla_client,
        )
        from . import cosim_runtime

        try:
            scenic_runtime = scenic_runtime_diagnostics(scenic)
        except Exception as exc:
            # Provenance must not prevent a run with an otherwise valid custom
            # Scenic build. Preserve an explicit diagnostic failure for review.
            scenic_runtime = dict(error=f"{type(exc).__name__}: {exc}")
        _atomic_json(session_dir / "scenic_runtime.json", scenic_runtime)

        restore_bubble_index = install_bubble_index()
        restore_bubble_mapping = install_bubble_mapping()
        restore_network_cache = install_network_cache()
        restore_geometry_cache = install_geometry_cache()
        restore_route_planner_cache = install_route_planner_cache(cosim_module)
        restore_polygon_sampling = install_polygon_sampling()
        progress("initializing", "Checking the CARLA connection and installed Town12 map")
        carla_connection = {}
        connection_info = probe_carla_connection(
            config, cosim_runtime.RunRuntime._carla_module(), cosim_runtime.scenic_runtime.wsl_windows_host,
            log=lambda message: print(message, flush=True),
            connection=carla_connection,
        )
        _atomic_json(session_dir / "connection.json", connection_info)
        config["connection"]["carla_host"] = connection_info["resolved_host"]
        if cancel_path.exists():
            raise Cancelled("Cancelled after checking the CARLA connection")
        args = _arguments(config, session_dir)
        args.panel_visibility = panels
        if args.pcla_dir:
            os.environ["PCLA_HOME"] = args.pcla_dir
        # Validate PCLA's import environment before starting expensive services.
        pcla_module = (controllers._import_pcla(args.pcla_dir)
                       if args.ego_controller == "pcla" else None)
        FileDashboard, Observer = _runtime_types(cosim_runtime)
        if live_visuals:
            dashboard = FileDashboard(Path(args.dashboard_dir), 0, args.viz_url, "", False, args.town)
            dashboard.panels = panels
            dashboard.start()
        progress("initializing", "Connecting CARLA Town12 and METS-R")
        simulator_options = cosim_runtime._simulator_kwargs(args, CosimSimulator, session_dir / "runs" / "pending")
        simulator_options["carla_map"] = connection_info["town_map"]
        try:
            with reuse_carla_connection(
                cosim_module, carla_connection,
                log=lambda message: print(message, flush=True), stage=startup_stage,
            ):
                try:
                    simulator = CosimSimulator(**simulator_options)
                except Exception as exc:
                    # Scenic wraps load_world failures. Preserve a cancellation
                    # raised by the startup callback through that wrapper.
                    cause, seen = exc, set()
                    while cause is not None and id(cause) not in seen:
                        if isinstance(cause, Cancelled):
                            raise cause
                        seen.add(id(cause))
                        cause = cause.__cause__
                    raise
                if hasattr(simulator, "carla_client"):
                    # Startup interception is finished. Keep native CARLA types
                    # in Scenic/PCLA, including any Boost.Python API arguments.
                    simulator.carla_client = unwrap_carla_client(simulator.carla_client)
        finally:
            # Native clients/maps belong only in memory. Persist the outcome and
            # individual connection timings even if the constructor failed.
            connection_info["startup"] = carla_connection.get("startup", {})
            _atomic_json(session_dir / "connection.json", connection_info)
        # Keep native CARLA objects while avoiding repeated transfers/parsing of
        # the same static map. A preflight map is valid only when its world was
        # reused; a reloaded world must fetch its own map first.
        restore_carla_map_cache = install_carla_map_cache(
            cosim_runtime.RunRuntime._carla_module(), getattr(simulator, "carla_client", None),
            world=simulator.world,
            world_map=(carla_connection.get("world_map")
                       if connection_info["startup"].get("carla_world_reused") else None),
        )
        if pcla_module is not None:
            def agent_startup_stage(message):
                report = getattr(runtime, "startup_progress", None)
                (report if callable(report) else startup_stage)(message)

            # Install before stop-route validation as well as controller setup:
            # both use the same PCLA static graph, with fresh routing state.
            restore_agent_startup = install_agent_startup(
                pcla_module, getattr(simulator, "carla_client", None),
                progress=agent_startup_stage,
            )
        startup_stage("Checking METS-R boundary-vehicle API compatibility")
        configure_metsr_boundary_api(simulator.metsr_client, log=lambda message: print(message, flush=True))
        from .town12_traffic import (
            CITY_CENTER_BOUNDS, traffic_parameters, install_destination_routing,
        )

        # Ego needs the current route schema even with background demand off.
        restore_destination_routing = install_destination_routing()
        traffic = None
        if config["scenic"].get("mobility_demand_rate", 0):
            startup_stage("Selecting Town12 roads for the requested traffic pattern")
            traffic = traffic_parameters(args.sumo_map, config["scenic"].get("traffic_pattern", "uniform"))
            _atomic_json(session_dir / "traffic.json", dict(
                pattern=config["scenic"].get("traffic_pattern", "uniform"),
                mobility_demand_rate=config["scenic"]["mobility_demand_rate"],
                city_center_bounds=CITY_CENTER_BOUNDS, **traffic,
            ))
        startup_stage("Connected to CARLA and METS-R; verifying the Town12 OpenDRIVE map")
        cosim_runtime._verify_carla_opendrive(args, simulator.world)
        args.agent_map_dir = None
        if args.ego_controller == "pcla" and args.pcla_agent.split("_", 1)[0] == "carl":
            from scenic_integration.agent_maps import prepare_agent_map

            startup_stage(f"Preparing {args.pcla_agent} Town12 bird's-eye map (cached after first use)")
            args.agent_map_dir = prepare_agent_map(
                Path(pcla_module.__file__).resolve().parent, args.pcla_agent,
                simulator.world.get_map(), session_dir.parent.parent / "_agent_map_cache",
                progress=startup_stage,
            )
        if live_visuals:
            startup_stage("Starting the METS-R visualization stream")
            stream = cosim_runtime._start_stream(simulator.metsr_client, args)
            startup_stage("Preparing the Town12 viewer with ego tracking")
            dashboard.configure_viewer(stream)
        candidates = []
        experiment = config["experiment"]
        if config["scenic"].get("security_scenario") == "stop_sign_patch":
            startup_stage("Discovering Town12 stop signs and their driving approaches")
            discovered = cosim_runtime.discover_stop_signs(simulator.world,
                cosim_runtime.RunRuntime._carla_module(), experiment.get("approach_distance_m", 35.0),
                progress=discovery_progress)
            _atomic_json(session_dir / "stop_signs.json", [dict(
                index=target.index, label=target.label, road_id=target.road_id,
                route_location=target.location_text, visual_location=target.visual_location_text,
            ) for target in discovered])
            indices = experiment.get("stop_sign_indices", [])
            if not isinstance(indices, str):
                indices = ",".join(str(index) for index in indices)
            candidates = cosim_runtime.select_candidates(discovered, indices,
                experiment.get("candidate_offset", 0), experiment.get("candidate_limit", 3))
            print(f"Discovered {len(discovered)} Town12 stop signs.", flush=True)
            for candidate in candidates:
                print(f"  Selected {candidate.label}; visual location {candidate.visual_location_text}", flush=True)
        specs = build_run_specs(candidates, config)
        total = len(specs)
        if dashboard is not None:
            dashboard.configure_runs(specs)
        if args.v2x.get("enabled"):
            from metsr.utils.dashboard.v2x import V2XCollector
            from metsr.utils.dashboard.bridge_process import managed_bridge_requested
            action = "Preparing a fresh managed" if managed_bridge_requested(args.v2x) else "Connecting the external"
            startup_stage(f"{action} V2X bridge ({args.v2x.get('backend', 'sim5g_pc5')})")
            v2x_collector = V2XCollector(args.v2x, message_prefix="scenic")
            v2x_collector.on_update = lambda snapshot: _atomic_json(session_dir / "v2x_live.json", snapshot)
            v2x_collector.on_command_update = lambda snapshot: _atomic_json(
                session_dir / "v2x_commands_status.json", snapshot)
            v2x_collector.set_live_enabled(panels.enabled("live_v2x"))
        holder = SimpleNamespace(current=None)
        restore_hooks = _install_native_hooks(
            cosim_module.CosimSimulation, controllers, holder, args, cosim_runtime,
            spawn_utils=cosim_module.runtime_utils,
        )
        paired = bool(experiment.get("paired", True))

        def best_provider():
            ranked = [row for row in rows if row.get("rank") == 1 and row.get("phase") == "attack"]
            if not ranked:
                return "pending"
            best = ranked[0]
            value = best.get("attack_delta_s")
            if value is None:
                value = best["congestion_score_s"]
            return f"run {best['run']}: {value:.1f} veh·s"

        local_plans = {}
        for spec in specs:
            panels.refresh(force=True)
            if cancel_path.exists():
                raise Cancelled("Cancelled between simulation runs")
            run_base = session_dir / "runs" / f"run_{spec.run_number:04d}_round_{spec.round_number}_{spec.phase}"
            run_base.parent.mkdir(parents=True, exist_ok=True)
            progress("running", f"Preparing run {spec.run_number}/{total}: {spec.phase}",
                     run=spec.run_number, round=spec.round_number)
            initial_pose = local_poses = initial_carla_transform = None
            if (spec.candidate is not None and spec.safety_scenario == "none"
                    and config["scenic"].get("initial_pose") is None):
                values = cosim_runtime._scenic_initial_pose(spec.candidate)
                initial_pose = tuple(values[key] for key in ("initial_x", "initial_y", "initial_heading"))
                initial_carla_transform = spec.candidate.approach_transform
                if (config["scenic"].get("mobility_demand_rate") is None
                        and not config["scenic"].get("local_commuter_poses")):
                    key = (spec.candidate.index, spec.seed)
                    if key not in local_plans:
                        startup_stage(f"Run {spec.run_number}/{total}: loading Town12 roads and placing nearby traffic")
                        local_plans[key] = cosim_runtime._local_traffic_plan(args, simulator.world.get_map(),
                                                                   spec.candidate, spec.seed)
                    local_poses = local_plans[key]
            params = compile_parameters(config, spec, run_base, initial_pose, local_poses, traffic)
            _atomic_json(run_base.with_name(run_base.name + "_parameters.json"), params)
            setDebuggingOptions(verbosity=args.verbosity, fullBacktrace=False)
            setSeed(spec.seed)
            runtime = Observer(args, spec, dashboard, best_provider, cancel_path,
                lambda seconds, spec=spec: progress("running",
                    f"Run {spec.run_number}/{total}: {spec.phase}, {seconds:.2f}/{args.length:g} s",
                    run=spec.run_number, round=spec.round_number, sim_time_s=seconds))
            runtime.initial_carla_transform = initial_carla_transform
            runtime.startup_progress = lambda message, spec=spec: startup_stage(
                f"Run {spec.run_number}/{total}: {message}")
            holder.current = runtime
            if dashboard is not None:
                dashboard.begin_run(spec)
                dashboard.publish(status=f"Compiling run {spec.run_number}/{total}",
                                  telemetry=dict(round=spec.round_number, phase=spec.phase, seed=spec.seed))
            try:
                configure_artifacts = getattr(runtime, "configure_artifacts", None)
                if callable(configure_artifacts):
                    configure_artifacts(run_base, v2x_collector)
                startup_stage(f"Run {spec.run_number}/{total}: compiling Scenic and loading Town12 road geometry")
                scenario = scenic.scenarioFromFile(path=str(_TEMPLATE), model=args.scenic_model,
                                                  mode2D=True, params=params)
                setSeed(spec.seed)
                startup_stage(f"Run {spec.run_number}/{total}: sampling vehicle positions")
                scene, _ = scenario.generate()
                if cancel_path.exists():
                    raise Cancelled("Cancelled after Scenic compilation")
                simulator.run_name = str(run_base)
                startup_stage(f"Run {spec.run_number}/{total}: initializing simulation vehicles and controller")
                simulation = simulator.simulate(scene)
                if not simulation:
                    raise RuntimeError("Scenic returned no simulation result")
                records = getattr(simulation.result, "records", {}) or {}
                cosim_runtime.scenic_runtime.write_scenic_records(records,
                    run_base.with_name(run_base.name + "_trajectory.csv"))
                row = runtime.finish()
            except (Cancelled, KeyboardInterrupt) as exc:
                row = runtime.finish("cancelled", str(exc) or "Interrupted")
                raise Cancelled(row["error"]) from exc
            except EgoOffRoad as exc:
                details = traceback.format_exc()
                run_base.with_name(run_base.name + "_traceback.txt").write_text(details, encoding="utf-8")
                row = runtime.finish("offroad", str(exc))
                row["ego_departure"] = deepcopy(exc.diagnostics)
                records = getattr(runtime, "interrupted_records", {}) or {}
                if records:
                    cosim_runtime.scenic_runtime.write_scenic_records(
                        records, run_base.with_name(run_base.name + "_trajectory.csv"))
                print(details, flush=True)
                cleanup_errors = getattr(runtime, "departure_cleanup_errors", [])
                if cleanup_errors:
                    row["ego_departure"]["cleanup_errors"] = deepcopy(cleanup_errors)
                    failures = "; ".join(f"{item['action']}: {item['error']}" for item in cleanup_errors)
                    raise RuntimeError(f"Off-road trial cleanup failed; stopping the batch: {failures}") from exc
            except Exception as exc:
                details = traceback.format_exc()
                run_base.with_name(run_base.name + "_traceback.txt").write_text(details, encoding="utf-8")
                row = runtime.finish("failed", _error_message(exc))
                raise
            finally:
                runtime.close()
                holder.current = None
                if runtime.summary is not None:
                    row = runtime.summary
                    row["artifact_base"] = str(run_base)
                    rows.append(row)
                    completed = len(rows)
                    update_rankings(rows, paired)
                    _write_results(session_dir, rows)
                    if dashboard is not None:
                        dashboard.update_results(rows)
                runtime = None
        offroad = sum(row.get("status") == "offroad" for row in rows)
        invalid_patch = sum(row.get("status") in ("invalid_patch", "unpatchable") for row in rows)
        message = f"Completed {completed}/{total} runs"
        if offroad:
            message += f"; {offroad} run(s) ended off road"
        if invalid_patch:
            message += f"; {invalid_patch} attack run(s) lacked sufficient patch evidence"
        if dashboard is not None:
            dashboard.publish(status=message, telemetry=dict(state="completed", best_result=best_provider(),
                                                             completed=completed, total=total))
        progress("completed", message)
        return 0
    except (Cancelled, KeyboardInterrupt) as exc:
        message = str(exc) or "Interrupted"
        if dashboard is not None:
            dashboard.publish(status=message, telemetry=dict(state="cancelled", completed=completed, total=total))
        progress("cancelled", message)
        return 130
    except Exception as exc:
        message = _error_message(exc)
        details = traceback.format_exc()
        (session_dir / "traceback.txt").write_text(details, encoding="utf-8")
        print(details, flush=True)
        if dashboard is not None:
            dashboard.publish(status=f"Experiment failed: {message}",
                              telemetry=dict(state="failed", error=message, completed=completed, total=total))
        progress("failed", message)
        return 1
    finally:
        try:
            if runtime is not None:
                runtime.close()
        finally:
            if v2x_collector is not None:
                try:
                    v2x_collector.close()
                except Exception:
                    traceback.print_exc()
            restore_hooks()
            restore_model_settings()
            restore_destination_routing()
            restore_agent_startup()
            restore_carla_map_cache()
            restore_route_planner_cache()
            restore_polygon_sampling()
            restore_geometry_cache()
            restore_network_cache()
            restore_bubble_mapping()
            restore_bubble_index()
            if simulator is not None:
                try:
                    simulator.destroy()
                except Exception:
                    traceback.print_exc()
