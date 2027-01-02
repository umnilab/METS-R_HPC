"""Optional Pyinstrument sampling and disjoint subsystem wall-time estimates.

The native session preserves sampled call stacks. Each sample's time belongs to
its deepest recognized subsystem, including time blocked in shared libraries.
Remote CPU/GPU execution and other threads are outside this worker's profile.
"""
from __future__ import annotations

from contextlib import contextmanager
import importlib
import io
import json
import os
from pathlib import Path
import re
import sys
import time


CATEGORIES = ("METS-R", "PCLA", "Scenic", "CARLA", "Dashboard", "V2X", "Other")
SAMPLE_INTERVAL_S = 0.01
ARTIFACTS = {"profile": "profile.pyisession", "text": "report.txt",
             "html": "report.html", "summary": "summary.json"}
LIMITATIONS = (
    "Times estimate elapsed wall time on the Python worker's main thread, including blocking waits; they are not CPU utilization.",
    "Each sampled stack interval is counted once, under its deepest identifiable subsystem; unrecognized library frames inherit their caller's subsystem. Inclusive call-tree times overlap and must not be added.",
    "Sampling uses a requested 0.01 s interval. Very short calls may be missed, sample intervals can vary, and sampled time can differ from batch wall time; these are estimates, not exact per-call timings or call counts.",
    "Socket/library waits are attributed to the calling subsystem. METS-R, CARLA, V2X and remote model waits do not measure the remote process's CPU time.",
    "Asynchronous GPU execution is not measured; PCLA (AV agents) includes Python work and synchronization or inference waits observed by this thread.",
    "Selected CARLA native API methods are wrapped to expose their sampled call stacks. Unwrapped native calls may inherit their Python caller's subsystem; see CARLA instrumentation coverage.",
    "Browser rendering, the launcher process, background threads and remote processes are not profiled. Dashboard means work observed in this worker thread.",
    "Unknown call paths remain Other. Profiling adds overhead; compare runs with the same setting. Large HTML reports may be resampled for viewing; the native session and subsystem summary retain all captured samples.",
)
_ACTIVE_RUN = None

# Explicit native boundaries used by simulation workers, rather than replacing CARLA
# objects with proxies (which can break Boost.Python argument type checks).
_CARLA_METHODS = {
    "Client": ("get_world", "load_world", "reload_world", "get_available_maps", "get_client_version",
               "get_server_version", "get_trafficmanager", "apply_batch", "apply_batch_sync", "set_timeout"),
    "World": ("tick", "wait_for_tick", "get_snapshot", "get_actors", "get_actor", "get_map",
              "get_settings", "apply_settings", "get_blueprint_library", "get_spectator", "get_weather",
              "set_weather", "spawn_actor", "try_spawn_actor", "get_traffic_lights_from_waypoint",
              "reset_all_traffic_lights", "freeze_all_traffic_lights"),
    "Actor": ("get_transform", "get_location", "get_velocity", "get_angular_velocity", "get_acceleration",
              "set_transform", "set_location", "set_target_velocity", "set_target_angular_velocity",
              "set_simulate_physics", "set_enable_gravity", "get_world", "destroy"),
    "Vehicle": ("apply_control", "get_control", "set_autopilot", "get_speed_limit", "is_at_traffic_light",
                "get_traffic_light", "apply_physics_control", "get_physics_control"),
    "Sensor": ("listen", "stop"),
    "Map": ("get_waypoint", "get_spawn_points", "get_topology", "to_opendrive"),
    "TrafficManager": ("set_synchronous_mode", "set_random_device_seed", "set_global_distance_to_leading_vehicle",
                       "global_percentage_speed_difference", "vehicle_percentage_speed_difference",
                       "auto_lane_change", "ignore_lights_percentage", "ignore_signs_percentage",
                       "distance_to_leading_vehicle", "update_vehicle_lights", "set_path", "set_route"),
}


def _carla_boundary(original):
    def _carla_native_call(*args, **kwargs):
        return original(*args, **kwargs)
    return _carla_native_call


@contextmanager
def _instrument_carla(state):
    coverage = dict(instrumented_methods=[], unavailable_methods={}, restore_errors=[])
    state["carla_instrumentation"] = coverage
    patches = []
    try:
        try:
            carla = importlib.import_module("carla")
        except ImportError as exc:
            coverage["unavailable_methods"]["carla"] = str(exc)
        else:
            for class_name, names in _CARLA_METHODS.items():
                cls = getattr(carla, class_name, None)
                for name in names:
                    label = f"{class_name}.{name}"
                    original = getattr(cls, name, None) if cls is not None else None
                    if not callable(original):
                        coverage["unavailable_methods"][label] = "Not available in this CARLA version"
                        continue
                    wrapper = _carla_boundary(original)
                    had_own_attribute = name in vars(cls)
                    try:
                        setattr(cls, name, wrapper)
                    except (AttributeError, TypeError) as exc:
                        coverage["unavailable_methods"][label] = str(exc)
                        continue
                    patches.append((cls, name, original, wrapper, had_own_attribute))
                    coverage["instrumented_methods"].append(label)
        yield
    finally:
        for cls, name, original, wrapper, had_own_attribute in reversed(patches):
            if getattr(cls, name, None) is wrapper:
                try:
                    if had_own_attribute:
                        setattr(cls, name, original)
                    else:
                        delattr(cls, name)
                except (AttributeError, TypeError) as exc:
                    coverage["restore_errors"].append(f"{cls.__name__}.{name}: {exc}")


def _atomic_text(path, content):
    path = Path(path)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(content, encoding="utf-8")
    temporary.replace(path)


def _atomic_json(path, data):
    _atomic_text(path, json.dumps(data, indent=2, allow_nan=False) + "\n")


def _dependencies():
    try:
        return importlib.import_module("pyinstrument")
    except ImportError as exc:
        requirements = Path(__file__).with_name("requirements-profiling.txt")
        raise RuntimeError(
            "Profiling was requested but Pyinstrument is unavailable in this worker's Python environment. "
            f'Install with "{sys.executable}" -m pip install -r "{requirements}" and restart the batch. '
            "The experiment was not started."
        ) from exc


def _category(function, pcla_roots=()):
    filename, _, name = function
    path = str(filename).replace("\\", "/").lower()
    basename = path.rsplit("/", 1)[-1]
    native = str(name).lower()
    if basename == "profiling.py" and name == "_carla_native_call":
        return "CARLA"
    if (basename == "veinsclient.py"
            or path.endswith(("/utils/dashboard/v2x.py", "/utils/dashboard/bridge_process.py"))
            or "/j2735" in path):
        return "V2X"
    if (path.endswith("/scenic/simulators/metsr/client.py")
            and (native.startswith("_viz") or native in ("render", "start_viz", "wait_for_viz", "close_viz"))):
        return "Dashboard"
    if (basename == "metsrclient.py" or path.endswith("/scenic/simulators/metsr/client.py")
            or "/models/query_apis/" in path or "/models/control_apis/" in path
            or "/models/step.py" in path):
        return "METS-R"
    if (any(path.startswith(root.rstrip("/") + "/") for root in pcla_roots)
            or basename == "pcla.py" or any(part in path for part in
                ("/pcla_agents/", "/pcla_functions/", "/pcla_bridge/", "/leaderboard_codes/"))
            or path.endswith("/scenic_integration/controllers.py")
            or path.endswith("/scenic_integration/impromptu_vla.py")
            or path.endswith("/scenic_integration/alpamayo2_edge.py")
            or basename.startswith("agent_compat") or basename.startswith("agent_setup")):
        return "PCLA"
    if "/carla/" in path or "carla.libcarla" in native or "_carla." in native:
        return "CARLA"
    if filename == "~" and re.search(
            r"of ['\"](?:carla\.)?(?:World|Client|Actor|Vehicle|Sensor|Map|Waypoint|TrafficManager|ActorList)['\"] objects", str(name)):
        return "CARLA"
    if path.endswith("/utils/dashboard/traffic.py"):
        return "Scenic"
    if "/utils/visualization/" in path or "/utils/dashboard/" in path:
        return "Dashboard"
    if basename in ("experiment_runner.py", "cosim_support.py", "pcla_demo.py"):
        if any(part in native for part in ("publish", "dashboard", "camera_png", "lidar_png", "heatmap",
                                          "_png", "_render", "_write_results", "_atomic_json", "update_results")):
            return "Dashboard"
    if "/scenic/" in path or "/scenic_integration/" in path or "/configs/scenic_config/" in path:
        return "Scenic"
    return None


def summarize_session(session, *, config=None):
    """Partition the unprocessed sampled tree by actual stack ancestry.

    Pyinstrument's self time includes synthetic self/await children. Counting
    that time once and visiting only real children partitions each recorded
    interval without adding overlapping inclusive times or weighting callers.
    """
    config = config or {}
    root = config.get("connection", {}).get("pcla_dir") or os.environ.get("PCLA_HOME")
    roots = (str(root).replace("\\", "/").lower().rstrip("/"),) if root else ()
    totals = dict.fromkeys(CATEGORIES, 0.0)
    functions = {}
    root_frame = session.root_frame(trim_stem=False)
    pending = [(root_frame, "Other")] if root_frame is not None else []
    while pending:
        frame, parent_owner = pending.pop()
        function = (frame.file_path or "", frame.line_no or 0, frame.function)
        owner = _category(function, roots) or parent_owner
        seconds = max(0.0, float(frame.total_self_time))
        totals[owner] += seconds
        if seconds:
            key = (*function, owner)
            functions[key] = functions.get(key, 0.0) + seconds
        pending.extend((child, owner) for child in frame.children if not child.is_synthetic)
    total = sum(totals.values())
    details = [dict(file=key[0], line=key[1], function=key[2], subsystem=key[3],
                    sampled_self_s=seconds) for key, seconds in functions.items()]
    return dict(
        method="sampled_stack_wall_time", profiled_elapsed_s=total,
        sample_count=session.sample_count, session_duration_s=session.duration,
        sample_interval_s=SAMPLE_INTERVAL_S,
        categories=[dict(name=name, seconds=totals[name], percent=100 * totals[name] / total if total else 0.0)
                    for name in CATEGORIES],
        top_functions=sorted(details, key=lambda row: row["sampled_self_s"], reverse=True)[:100],
        limitations=list(LIMITATIONS),
    )


def _save_session(directory, session):
    target = directory / ARTIFACTS["profile"]
    temporary = target.with_name(target.name + ".tmp")
    session.save(temporary)
    temporary.replace(target)


def _write_reports(directory, profiler, config, metadata):
    summary = dict(metadata, **summarize_session(profiler.last_session, config=config))
    coverage = metadata.get("carla_instrumentation", {})
    for row in summary["categories"]:
        if row["name"] == "CARLA":
            row["measurement_status"] = ("selected_api_boundaries" if coverage.get("instrumented_methods")
                                         else "unavailable" if row["seconds"] == 0 else "incomplete_native_coverage")
    summary["artifacts"] = dict(ARTIFACTS)
    _atomic_json(directory / ARTIFACTS["summary"], summary)
    output = io.StringIO()
    output.write(f"{metadata.get('label', 'Dashboard')} - Pyinstrument sampling profile\n"
                 "Sampled subsystem wall-time estimates\n\n")
    output.write(f"Batch: {metadata['batch_status']}; wall time: {metadata['elapsed_s']:.6f} s\n")
    output.write(f"Samples: {summary['sample_count']}; requested interval: {SAMPLE_INTERVAL_S:.3f} s\n")
    output.write(f"CARLA API boundaries instrumented: {len(coverage.get('instrumented_methods', []))}; "
                 f"unavailable: {len(coverage.get('unavailable_methods', {}))}\n")
    for row in summary["categories"]:
        if row.get("measurement_status") == "unavailable":
            output.write("CARLA        Native timing unavailable (no instrumented boundaries or recognized samples)\n")
        else:
            output.write(f"{row['name']:12s} {row['seconds']:12.6f} s  {row['percent']:6.2f}%\n")
    output.write("\n" + "\n".join("- " + note for note in LIMITATIONS) + "\n\n")
    if not summary["sample_count"]:
        output.write("No samples were captured; the batch may have finished before the first sampling interval.\n\n")
    output.write("Call tree below: inclusive times overlap; do not sum them.\n")
    output.write(profiler.output_text(unicode=False, color=False, show_all=True))
    _atomic_text(directory / ARTIFACTS["text"], output.getvalue())
    _atomic_text(directory / ARTIFACTS["html"], profiler.output_html())
    return summary


def run_profiled_batch(config, session_dir, callback, *, label="Dashboard"):
    """Profile a callback once, labeling its reports for the calling application.

    ``config['profiling']['enabled']`` controls sampling. Failed and cancelled
    runs retain reports and preserve the callback's original result or exception.
    """
    if not config.get("profiling", {}).get("enabled", False):
        return callback()
    global _ACTIVE_RUN
    if _ACTIVE_RUN is not None:
        raise RuntimeError("A dashboard profiling run is already active in this worker")
    directory = Path(session_dir).resolve() / "profiling"
    directory.mkdir(parents=True, exist_ok=True)
    manifest = dict(status="preparing", engine="pyinstrument", sample_interval_s=SAMPLE_INTERVAL_S,
                    label=label)
    _atomic_json(directory / "status.json", manifest)
    state = dict(executed=False)
    _ACTIVE_RUN = state
    try:
        engine = _dependencies()
        profiler = engine.Profiler(interval=SAMPLE_INTERVAL_S, async_mode="disabled")
        manifest.update(status="running", engine_version=engine.__version__)
        _atomic_json(directory / "status.json", manifest)
        # Instrument before starting sampling, and restore even after a callback
        # exception or profiler failure. No simulator callback runs if start fails.
        with _instrument_carla(state):
            profiler.start(target_description=f"{label} experiment batch")
            started = time.perf_counter()
            try:
                state["executed"] = True
                state["result"] = callback()
            except BaseException as exc:
                state["exception"] = exc
                state["traceback"] = exc.__traceback__
            finally:
                state["elapsed_s"] = time.perf_counter() - started
                session = profiler.stop()
        exception = state.get("exception")
        result = state.get("result")
        code = 130 if isinstance(exception, KeyboardInterrupt) else (1 if exception else result or 0)
        metadata = dict(engine="pyinstrument", engine_version=engine.__version__, label=label,
                        elapsed_s=state["elapsed_s"], batch_exit_code=code,
                        batch_status="cancelled" if code == 130 else "failed" if code else "completed",
                        sample_interval_s=SAMPLE_INTERVAL_S,
                        carla_instrumentation=state.get("carla_instrumentation", {}))
        # Save the reloadable native data first, so it survives report failures.
        _save_session(directory, session)
        summary = _write_reports(directory, profiler, config, metadata)
        manifest.update(metadata, status="completed", artifacts=dict(ARTIFACTS),
                        sample_count=summary["sample_count"])
        _atomic_json(directory / "status.json", manifest)
    except BaseException as exc:
        manifest.update(status="failed", error=str(exc) or type(exc).__name__)
        if state.get("elapsed_s") is not None:
            manifest["elapsed_s"] = state["elapsed_s"]
        try:
            _atomic_json(directory / "status.json", manifest)
        except Exception as status_error:
            # A full/read-only disk can also prevent the failure manifest. It
            # must not replace the original experiment error or cancellation.
            print(f"Could not save profiling failure status: {status_error}", file=sys.stderr, flush=True)
        if state.get("exception") is not None:
            raise state["exception"].with_traceback(state["traceback"]) from exc
        if state["executed"] and state.get("result") not in (None, 0):
            print(f"Profiling failed: {manifest['error']}", file=sys.stderr, flush=True)
            return state["result"]
        raise
    finally:
        _ACTIVE_RUN = None
    if state.get("exception") is not None:
        raise state["exception"].with_traceback(state["traceback"])
    return state["result"]
