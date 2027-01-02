"""Owned, per-trial OMNeT++ processes; never stop an externally owned sidecar."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import time


def managed_bridge_requested(options, *, injected_client=False):
    mode = options.get("process_mode", "external")
    return mode == "managed" or (mode == "auto" and not injected_client)


def _find_directory(variable, candidates, required):
    explicit = os.environ.get(variable)
    paths = [Path(explicit).expanduser()] if explicit else candidates
    for path in paths:
        if all((path / item).exists() for item in required):
            return path.resolve()
    raise RuntimeError(f"Managed V2X launch needs a built {variable} directory. Set {variable}; "
                       f"required files: {', '.join(required)}")


def _locate(options):
    """Find the built bridge library and the programs that it needs. Writes nothing."""
    # A checkout keeps the bridge sources beside src/. An installed wheel has none,
    # so v2x.bridge_dir or METSR_BRIDGE_DIR must name a folder with sources and build.
    workspace_bridge = Path(__file__).resolve().parents[4] / "omnetpp_bridge"
    selector = options.get("backend", "sim5g_pc5")
    libraries = {"abstract": "metsr_veins_bridge", "veins": "metsr_veins_bridge_80211p",
                 "sim5g_uu": "metsr_veins_bridge_simu5g", "sim5g_pc5": "metsr_veins_bridge_simu5g"}
    if selector not in libraries:
        raise ValueError(f"Unknown managed V2X backend: {selector!r}")
    library_name = libraries[selector]
    explicit = (options.get("bridge_dir") or os.environ.get("METSR_BRIDGE_DIR")
                or (os.environ.get("METSR_SIMU5G_BRIDGE_DIR") if selector.startswith("sim5g_") else None))
    candidates = ([Path(explicit).expanduser()] if explicit else
                  [workspace_bridge, Path.home() / "src/METS-R_HPC/omnetpp_bridge"])
    library = None
    for candidate in candidates:
        built = sorted((candidate / "out").glob(f"**/lib{library_name}.so"))
        if built:
            library = built[0].resolve()
            bridge = candidate.resolve()
            break
    if library is None:
        build_script = "build_sim5g.sh" if selector.startswith("sim5g_") else "build_veins.sh" if selector == "veins" else "build.sh"
        raise RuntimeError(f"Managed {selector} launch could not find lib{library_name}.so. "
                           "Set v2x.bridge_dir to the built omnetpp_bridge checkout "
                           f"(for example ~/src/METS-R_HPC/omnetpp_bridge), then run {build_script}.")
    templates = next((folder for folder in (workspace_bridge, bridge) if (folder / "MetsrVeinsBridge.ned").is_file()), None)
    if templates is None:
        raise RuntimeError(f"{bridge} has the built library but not the sources of the bridge. Set v2x.bridge_dir or "
                           "METSR_BRIDGE_DIR to the whole omnetpp_bridge folder of a checkout")
    src = Path.home() / "src"
    found = {"selector": selector, "library": library, "library_name": library_name,
             "omnet": _find_directory("OMNETPP_HOME", [src / "omnetpp-6.1"], ["bin/opp_run", "lib"]),
             "templates": templates}
    if selector.startswith("sim5g_"):
        found["inet"] = _find_directory("INET_HOME", [src / "inet4.5"], ["src/libINET.so"])
        found["simu5g"] = _find_directory("SIMU5G_HOME", [src / "Simu5G", src / "Simu5G-1.4.4"], ["src/libsimu5g.so"])
        version_file = found["simu5g"] / "Version"
        if version_file.is_file() and version_file.read_text().strip() != "1.4.4":
            raise RuntimeError("The built-in Simu5G launcher requires version 1.4.4; select its SIMU5G_HOME.")
    elif selector == "veins":
        found["veins"] = _find_directory("VEINS_HOME", [src / "veins-veins-5.3.1", src / "veins-5.3.1"], ["src/libveins.so"])
    return found


def launch_problem(options):
    """Say why a managed bridge cannot start on this machine, or return None. Starts nothing."""
    if options.get("managed_command"):
        return None
    if os.name == "posix":
        try:
            _locate(options)
        except (RuntimeError, ValueError) as exc:
            return str(exc)
        return None
    if shutil.which("wsl.exe") is None:
        return "The bridge needs Linux, or WSL on Windows"
    if not (options.get("bridge_dir") or os.environ.get("METSR_BRIDGE_DIR")):
        return ("The bridge runs inside WSL. Build it there and set METSR_BRIDGE_DIR to its folder in WSL, "
                "for example ~/src/METS-R_HPC/omnetpp_bridge")
    return None


def wsl_launch_command(options, directory, port, seed):
    """Start this file inside WSL, where it launches the bridge. WSLENV translates the paths."""
    settings = {**options, "bridge_dir": options.get("bridge_dir") or os.environ.get("METSR_BRIDGE_DIR"),
                "port": port, "seed": seed}
    values = {"METSR_BRIDGE_SCRIPT/p": str(Path(__file__).resolve()), "METSR_BRIDGE_RUN/p": str(directory),
              "METSR_BRIDGE_LAUNCH": json.dumps(settings)}
    env = dict(os.environ)
    env.update({name.split("/")[0]: value for name, value in values.items()})
    env["WSLENV"] = ":".join([*filter(None, [env.get("WSLENV")]), *values])
    return ["wsl.exe", "-e", "bash", "-lc", 'exec python3 "$METSR_BRIDGE_SCRIPT" --serve'], env


def builtin_launch_command(options, directory, port, seed):
    """Materialize current templates beside results; read built libraries only."""
    if os.name != "posix":
        raise RuntimeError("Built-in managed V2X launch runs in Linux/WSL. Start the worker in its WSL "
                           "PCLA environment, or configure a managed_command for this worker OS.")
    found = _locate(options)
    selector, library, library_name = found["selector"], found["library"], found["library_name"]
    omnet, templates = found["omnet"], found["templates"]
    generated = directory / "generated"
    generated.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(templates / "MetsrVeinsBridge.ned", generated / "MetsrVeinsBridge.ned")
    config = generated / "omnetpp.ini"
    ned_paths, shared_libraries, library_paths = [generated], [], [omnet / "lib"]
    overrides = []
    env = dict(os.environ)
    env["OMNETPP_HOME"] = str(omnet)
    if selector.startswith("sim5g_"):
        inet, simu5g = found["inet"], found["simu5g"]
        apps = generated / "metsr/veinsbridge/sim5g"
        apps.mkdir(parents=True, exist_ok=True)
        (generated / "sim5g").mkdir(exist_ok=True)
        for name in ("MetsrBsmUuApp", "MetsrBsmPc5App", "MetsrExternalMobility"):
            (apps / (name + ".ned")).write_text((templates / f"sim5g/{name}.ned.template").read_text())
        pc5 = selector == "sim5g_pc5"
        name = "Sim5gCv2xPc5BridgeNetwork" if pc5 else "Sim5gCellularUuBridgeNetwork"
        (generated / (name + ".ned")).write_text((templates / f"sim5g/{name}.ned.template").read_text())
        profile, xml, infrastructure = ("pc5", "pc5.xml", "enb") if pc5 else ("uu", "demo.xml", "gnb")
        config.write_text((templates / f"sim5g/omnetpp-sim5g-{profile}.ini.template").read_text())
        shutil.copyfile(templates / "sim5g" / xml, generated / "sim5g" / xml)
        configuration = "General"
        ned_paths += [simu5g / "src", simu5g / "simulations", inet / "src", inet / "examples"]
        shared_libraries += [inet / "src/INET", simu5g / "src/simu5g"]
        library_paths += [inet / "src", simu5g / "src"]
        env.update(INET_HOME=str(inet), SIMU5G_HOME=str(simu5g))
        overrides += [f"--*.numVehicles={options.get('managed_num_vehicles', 64)}",
                      f"--*.{infrastructure}.mobility.initFromDisplayString=false"]
        for axis, value in zip("XYZ", options.get("enb_position_m", (450, -4500, 395))):
            overrides.append(f"--*.{infrastructure}.mobility.initial{axis}={float(value):.12g}m")
    else:
        config.write_text((templates / "omnetpp.ini").read_text())
        if selector == "veins":
            veins = found["veins"]
            for name in ("MetsrVeins80211pNetwork", "MetsrVeinsApp", "MetsrVeinsExternalMobility", "MetsrVeinsVehicle"):
                (generated / (name + ".ned")).write_text((templates / f"veins/{name}.ned.template").read_text())
            (generated / "veins").mkdir(exist_ok=True)
            shutil.copyfile(templates / "veins/phy80211p.xml", generated / "veins/phy80211p.xml")
            configuration = "Veins80211p"
            ned_paths.append(veins / "src/veins")
            shared_libraries.append(veins / "src/veins")
            library_paths.append(veins / "src")
            env["VEINS_HOME"] = str(veins)
        else:
            shutil.copyfile(templates / "MetsrVeinsBridgeNetwork.ned", generated / "MetsrVeinsBridgeNetwork.ned")
            configuration = "AbstractOmnetpp"
    if not options.get("native_results", True):
        # Simu5G does not start without statistic-recording. The files then hold names without values.
        overrides += [f"--**.{kind}-recording=false" for kind in ("scalar", "vector", "param")]
    # XML references resolve relative to the INI; all native result output is
    # rooted in this process's working directory, never the installed checkout.
    command = [str(omnet / "bin/opp_run"), "-u", "Cmdenv", "-n", ":".join(map(str, ned_paths))]
    for shared_library in shared_libraries + [library.parent / library_name]:
        command += ["-l", str(shared_library)]
    command += ["-c", configuration,
        f"--*.bridge.bridgePort={port}", '--*.bridge.bridgeHost="127.0.0.1"',
        f"--seed-set={seed}", *overrides, str(config)]
    env["PATH"] = str(omnet / "bin") + os.pathsep + env.get("PATH", "")
    env["LD_LIBRARY_PATH"] = ":".join(map(str, library_paths)) + ":" + env.get("LD_LIBRARY_PATH", "")
    return command, env


class ManagedBridgeProcess:
    def __init__(self, options, *, client_factory=None):
        if client_factory is None:
            from metsr.clients.VeinsClient import VeinsClient
            client_factory = VeinsClient
        self.options, self.client_factory = dict(options), client_factory
        self.process = self.client = self._log = self._directory = None
        self._in_wsl = False
        self.metadata = {}

    def _save(self):
        if self._directory is not None:
            path = self._directory / "process.json"
            temporary = path.with_suffix(".json.tmp")
            temporary.write_text(json.dumps(self.metadata, indent=2) + "\n", encoding="utf-8")
            os.replace(temporary, path)

    def start(self, directory, *, seed=0):
        self.stop()
        self._directory = Path(directory).resolve()
        self._directory.mkdir(parents=True, exist_ok=False)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        log_path = self._directory / "native.log"
        self.metadata = dict(mode="managed", network_state="fresh_per_trial", host="127.0.0.1", port=port,
            log_path=str(log_path), manifest_path=str(self._directory / "process.json"),
            seed=seed, state="starting", started_utc=datetime.now(timezone.utc).isoformat())
        self._save()
        try:
            custom = self.options.get("managed_command")
            if custom:
                command = [part.replace("{port}", str(port)).replace("{seed}", str(seed))
                           .replace("{run_dir}", str(self._directory)) for part in custom]
                env = dict(os.environ)
            elif os.name != "posix" and launch_problem(self.options) is None:
                self._in_wsl = True
                command, env = wsl_launch_command(self.options, self._directory, port, seed)
            else:
                command, env = builtin_launch_command(self.options, self._directory, port, seed)
            env.update(METSR_BRIDGE_PORT=str(port), METSR_BRIDGE_SEED=str(seed),
                       METSR_SIMU5G_NUM_VEHICLES=str(self.options.get("managed_num_vehicles", 64)),
                       GENERATED_NED_ROOT=str(self._directory / "generated"))
            for axis, value in zip("XYZ", self.options.get("enb_position_m", (450, -4500, 395))):
                env[f"METSR_SIMU5G_ENB_{axis}_M"] = str(value)
            self._log = log_path.open("w", encoding="utf-8")
            process_options = dict(start_new_session=True) if os.name == "posix" else dict(
                creationflags=subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW)
            launch = ([sys.executable, "-u", str(Path(__file__).resolve()), "--supervise",
                       str(self.options.get("shutdown_timeout_s", 5)), *command]
                      if os.name == "posix" else command)
            self.process = subprocess.Popen(launch, cwd=self._directory, env=env, stdout=self._log,
                                            stdin=subprocess.PIPE, stderr=subprocess.STDOUT, **process_options)
            self.metadata.update(command=command, pid=self.process.pid)
            self._save()
            self.client = self.client_factory(host="127.0.0.1", port=port,
                connect_timeout=self.options["connect_timeout_s"], request_timeout=self.options["request_timeout_s"],
                auto_launch=False)
            self._connect()
            if self.process.poll() is not None:
                raise RuntimeError(f"Owned bridge exited with code {self.process.returncode} during startup")
            self.metadata["state"] = "running"
            self._save()
            return self.client
        except BaseException as exc:
            self.metadata.update(state="failed", error=str(exc))
            self.stop()
            if not isinstance(exc, Exception):
                raise
            raise RuntimeError(f"Managed V2X bridge could not start: {exc}. Native log: {log_path}") from exc

    def _connect(self):
        """Wait for the bridge, but not for one that has already ended."""
        from metsr.clients.VeinsClient import VeinsConnectionError
        limit = self.options["connect_timeout_s"]
        deadline = time.monotonic() + limit
        self.client.connect_timeout = min(2.0, limit)  # Look at the process after each round.
        while True:
            try:
                self.client.connect()
                break
            except VeinsConnectionError:
                if self.process.poll() is not None:
                    raise RuntimeError(self._last_words()) from None
                if time.monotonic() >= deadline:
                    raise
        self.client.connect_timeout = limit

    def _last_words(self):
        """Quote the line of the native log that tells why the process ended."""
        log = Path(self.metadata["log_path"]).read_text(encoding="utf-8", errors="replace")
        lines = [line.strip() for line in log.splitlines() if line.strip()] or ["It wrote nothing"]
        reason = next((line for line in reversed(lines) if "error" in line.lower()), lines[-1])
        return f"it ended with exit code {self.process.returncode}. {reason}"

    def stop(self):
        try:
            if self.client is not None:
                self.client.close()
                self.client = None
        finally:
            process = self.process
            if process is not None:
                timeout = float(self.options.get("shutdown_timeout_s", 5))
                try:
                    if process.stdin is not None:
                        process.stdin.close()
                    if self._in_wsl:  # The supervisor inside WSL stops the bridge when its input ends.
                        try:
                            process.wait(timeout=timeout)
                        except subprocess.TimeoutExpired:
                            pass
                    if os.name == "posix":
                        try:
                            os.killpg(process.pid, signal.SIGTERM)
                        except ProcessLookupError:
                            pass
                    elif process.poll() is None:
                        subprocess.run(["taskkill", "/PID", str(process.pid), "/T"],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
                        # A restricted Windows token may deny taskkill's process
                        # lookup while our own Popen handle still grants termination.
                        if process.poll() is None:
                            process.terminate()
                    try:
                        process.wait(timeout=timeout)
                    except subprocess.TimeoutExpired:
                        if os.name == "posix":
                            try:
                                os.killpg(process.pid, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                        else:
                            subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"],
                                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
                            if process.poll() is None:
                                process.kill()
                        process.wait(timeout=timeout)
                finally:
                    self.metadata["exit_code"] = process.poll()
                    if process.poll() is not None:
                        self.process = None
            if self._log is not None:
                self._log.close()
                self._log = None
                if not (self.options.get("native_results", True) or self.options.get("managed_command")):
                    shutil.rmtree(self._directory / "generated/results", ignore_errors=True)
            if self.metadata:
                if self.metadata.get("state") != "failed":
                    self.metadata["state"] = "stopped"
                self.metadata["stopped_utc"] = datetime.now(timezone.utc).isoformat()
                self._save()


def _supervise(command, timeout):
    """Exit with the worker's pipe, including when the worker is force-killed.

    This interpreter and native descendants share the new process group owned
    by ManagedBridgeProcess. No existing service can belong to that group.
    """
    import select
    # Adopt launcher-created children on Linux so a shell/custom launcher
    # exiting first cannot leave its native descendants running indefinitely.
    if sys.platform.startswith("linux"):
        import ctypes
        if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
            raise OSError(ctypes.get_errno(), "Cannot establish managed bridge child ownership")
    stopping = False

    def stop_requested(signum, frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop_requested)
    signal.signal(signal.SIGINT, stop_requested)
    child = subprocess.Popen(command, stdin=subprocess.DEVNULL)
    try:
        while child.poll() is None and not stopping:
            readable, _, _ = select.select([sys.stdin.buffer], [], [], .2)
            if readable and not os.read(sys.stdin.fileno(), 1024):
                stopping = True
        if stopping:
            os.killpg(os.getpgrp(), signal.SIGTERM)
            try:
                child.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                os.killpg(os.getpgrp(), signal.SIGKILL)
        return child.wait()
    finally:
        # Always clean the owned group, including when the launcher exited
        # normally before a descendant. The supervisor handles TERM itself.
        os.killpg(os.getpgrp(), signal.SIGTERM)
        deadline = time.monotonic() + timeout
        while True:
            try:
                remaining, _ = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                break
            if remaining == 0:
                if time.monotonic() >= deadline:
                    os.killpg(os.getpgrp(), signal.SIGKILL)
                time.sleep(.02)


def _serve():
    """Launch the bridge inside WSL for :func:`wsl_launch_command`."""
    settings = json.loads(os.environ["METSR_BRIDGE_LAUNCH"])
    command, env = builtin_launch_command(settings, Path(os.environ["METSR_BRIDGE_RUN"]), settings["port"], settings["seed"])
    os.environ.update(env)
    if os.getpgrp() != os.getpid():
        os.setpgid(0, 0)  # The supervisor signals its whole group.
    return _supervise(command, float(settings.get("shutdown_timeout_s", 5)))


if __name__ == "__main__":
    if sys.argv[1:] == ["--serve"]:
        code = _serve()
        raise SystemExit(code if code >= 0 else 128 - code)
    if len(sys.argv) >= 4 and sys.argv[1] == "--supervise":
        code = _supervise(sys.argv[3:], float(sys.argv[2]))
        raise SystemExit(code if code >= 0 else 128 - code)
    raise SystemExit("This module is launched by the managed V2X lifecycle.")
