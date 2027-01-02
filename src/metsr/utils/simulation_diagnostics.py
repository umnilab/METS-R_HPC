"""Read simulator log diagnostics independently of client connection state."""

import json
import os
import subprocess
import threading

from .simulation_handles import _read_metsr_container_id


STARTUP_LOG_TIMEOUT_S = 300
STARTUP_LOG_MAX_BYTES = 1024 * 1024
DOCKER_PROBE_TIMEOUT_S = 2
LOG_TAIL_BYTES = 64 * 1024


def _startup_log(sim_folder, container_id):
    return os.path.join(sim_folder, "logs", f"startup_{container_id[:12]}.log")


def capture_docker_startup(handle):
    """Keep uncaught Java errors that disappear when Docker auto-removes the container."""
    sim_folder = handle.sim_dir
    container_id = _read_metsr_container_id(sim_folder)
    if not container_id:
        return
    command = [handle.docker_executable, *handle.docker_cli_args, "logs", "--follow", container_id]

    def follow():
        try:
            with open(_startup_log(sim_folder, container_id), "wb", buffering=0) as log, subprocess.Popen(
                command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            ) as reader:
                # Stop only the log reader. Older images may never print the listening marker.
                limit = threading.Timer(STARTUP_LOG_TIMEOUT_S, reader.kill)
                limit.start()
                try:
                    for line in reader.stdout:
                        log.write(line)
                        if b"WebSocket listening on port" in line or log.tell() >= STARTUP_LOG_MAX_BYTES:
                            break
                finally:
                    limit.cancel()
                    if reader.poll() is None:
                        reader.kill()
        except OSError:
            # Diagnostics are best effort. The normal simulator log remains available.
            return

    threading.Thread(target=follow, name=f"metsr-startup-{container_id[:12]}", daemon=True).start()


def _docker_diagnostics(container_id, startup_path, launch):
    """Return a confirmed exit reason and recent console output, if available."""
    command = ([launch.docker_executable, *launch.docker_cli_args] if launch else
               [os.environ.get("METSR_DOCKER_EXECUTABLE", "docker")])

    def run(*args):
        return subprocess.run(
            [*command, *args, container_id], capture_output=True, text=True,
            errors="replace", timeout=DOCKER_PROBE_TIMEOUT_S, check=False,
        )

    reason = None
    try:
        result = run("container", "inspect", "--format", "{{json .State}}")
        if result.returncode:
            # Missing permissions, an unavailable daemon or a timeout do not prove exit.
            if "no such container" in result.stderr.lower() or "no such object" in result.stderr.lower():
                return "was removed", _log_tail(startup_path)
        else:
            state = json.loads(result.stdout)
            if state.get("Running") and os.path.isfile(startup_path):
                # During startup the log follower already supplies the console.
                startup = _log_tail(startup_path)
                if "WebSocket listening on port" not in startup:
                    return None, startup
            if state.get("Status") in ("exited", "dead"):
                reason = f"exited with code {state.get('ExitCode')}"
                if state.get("OOMKilled"):
                    reason += " (out of memory)"
                if state.get("Error"):
                    reason += f" ({state['Error']})"
        logs = run("logs", "--tail", "160")
        if logs.returncode == 0:
            return reason, (logs.stdout + "\n" + logs.stderr).strip()
    except (OSError, subprocess.SubprocessError, ValueError):
        pass
    return reason, _log_tail(startup_path)


def _log_tail(log_path):
    try:
        with open(log_path, "rb") as log_file:
            log_file.seek(0, os.SEEK_END)
            size = log_file.tell()
            log_file.seek(max(0, size - LOG_TAIL_BYTES))
            return log_file.read().decode("utf-8", errors="replace")
    except OSError:
        return ""


def read_fatal_simulator_error(sim_folder, *, launch=None):
    """Return a fatal JVM log excerpt or confirmed container exit, or None."""
    if launch is not None:
        sim_folder = launch.sim_dir
    if not sim_folder:
        return None
    log_path = os.path.join(sim_folder, "logs", "mets_r.log")
    container_id = launch.container_id if launch else _read_metsr_container_id(sim_folder)
    reason, console_tail = None, ""
    if container_id:
        startup_path = _startup_log(sim_folder, container_id)
        reason, console_tail = _docker_diagnostics(container_id, startup_path, launch)
    file_tail = _log_tail(log_path)
    tail = file_tail
    if console_tail:
        tail = tail + "\n" + console_tail
    fatal_markers = (
        "FATAL JVM ERROR",
        "Unresolved compilation problem",
        'Exception in thread "main"',
        "ExceptionInInitializerError",
    )
    if not any(marker in tail for marker in fatal_markers):
        if not reason:
            return None
        excerpt = "\n".join(tail.strip().splitlines()[-10:])
        return (
            f"METS-R Docker container {container_id[:12]} {reason}. "
            f"Check {log_path} and {startup_path}, then relaunch the simulation.\n{excerpt}"
        )
    file_has_fatal = any(marker in file_tail for marker in fatal_markers)
    console_has_fatal = any(
        marker in console_tail for marker in fatal_markers
    )
    if console_has_fatal and not file_has_fatal:
        fatal_source = (
            f"Docker console for simulation folder {sim_folder}"
        )
    elif console_has_fatal:
        fatal_source = (
            f"{log_path} and the scoped Docker console"
        )
    else:
        fatal_source = log_path

    lines = tail.splitlines()
    marker_index = 0
    for index, line in enumerate(lines):
        if any(marker in line for marker in fatal_markers):
            marker_index = index

    excerpt = "\n".join(lines[marker_index:marker_index + 14])
    guidance = ""
    if "maxWaitingTime cannot be resolved or is not a field" in tail:
        guidance = (
            "\n\nThis matches a METS-R_SIM build issue in the maxWaitingTime "
            "Control API change. Add an Integer maxWaitingTime field to "
            "MessageClass.ZoneIDOrigDestRouteNameNum and rebuild METS-R_SIM."
        )
    elif (
            "validateNetworkConfiguration() is undefined for the type "
            "GlobalVariables" in tail):
        guidance = (
            "\n\nThe current upstream fbce204 Docker image contains "
            "inconsistent compiled classes. Rebuild METS-R_SIM after "
            "defining GlobalVariables.validateNetworkConfiguration(), or "
            "use a corrected upstream image."
        )
    return (
        f"METS-R simulator reported a fatal JVM error in {fatal_source}:\n"
        f"{excerpt}{guidance}"
    )


def read_simulator_startup_timings(sim_folder):
    """Read network and fleet startup durations from the latest simulator run."""
    timings = {
        "network_load_seconds": None,
        "fleet_spawn_seconds": None,
    }
    if not sim_folder:
        return timings
    log_path = os.path.join(sim_folder, "logs", "mets_r.log")
    try:
        with open(log_path, "r", encoding="utf-8", errors="replace") as log_file:
            lines = log_file.readlines()
    except OSError:
        return timings

    build_ms = None
    vehicle_ms = None
    fleet_end_ms = None
    for line in lines:
        first_token = line.lstrip().split(None, 1)
        if not first_token:
            continue
        token = first_token[0].strip("[]")
        if not token.isdigit():
            continue
        relative_ms = int(token)
        if "Building subcontexts" in line:
            build_ms = relative_ms
            vehicle_ms = None
            fleet_end_ms = None
        elif build_ms is not None and "VehicleContext creation" in line:
            vehicle_ms = relative_ms
        elif vehicle_ms is not None and (
            "Total EV taxis generated" in line or "Total EV buses generated" in line
        ):
            fleet_end_ms = relative_ms

    if build_ms is not None and vehicle_ms is not None and vehicle_ms >= build_ms:
        timings["network_load_seconds"] = (vehicle_ms - build_ms) / 1000.0
    if vehicle_ms is not None and fleet_end_ms is not None and fleet_end_ms >= vehicle_ms:
        timings["fleet_spawn_seconds"] = (fleet_end_ms - vehicle_ms) / 1000.0
    return timings
