"""Start or attach to METS-R SIM and advance its clock."""

import atexit
from contextlib import contextmanager
import datetime
import os
from pathlib import Path
import secrets
import shutil
import signal
import sys
import threading
import time
import weakref

from . import recording
from .config import RunConfig, build_part, resolve_config
from .control import RunControl
from .errors import (
    ConfigurationError, LaunchError, MetsrError, SessionClosedError, SimulationError, SimulationTimeout,
)
from .ports import free_port
from .scheduler import Schedule, to_ticks
from .state import WGS84, SnapshotCache
from .utils.simulation_commands import DEFAULT_METSR_SIM_IMAGE as TESTED_IMAGE

BACKENDS = ("docker", "java", "apptainer")
_LOOPBACK = ("localhost", "127.0.0.1", "::1", "0.0.0.0")
_open_sessions = weakref.WeakSet()
_IDLE_WORK_S = 5  # How long close() waits for work inside idle().


def _ending(exc):
    """Return the status and the error of a run that ends with this exception, or with None."""
    if exc is None:
        return "completed", None
    if isinstance(exc, KeyboardInterrupt):
        return "interrupted", "Interrupted from the keyboard"
    return "failed", f"{type(exc).__name__}: {exc}"


@atexit.register
def _close_open_sessions():
    # A script that ended with an exception did not complete its run. In a notebook, the last exception can be any older one.
    script = hasattr(sys.modules.get("__main__"), "__file__")
    status, error = _ending(getattr(sys, "last_value", None) if script else None)
    for session in list(_open_sessions):
        try:
            session.close(status, error)
        except Exception:
            pass  # The interpreter is exiting. Startup logs keep the details.


# Launch
# ------

def _new_run_dir(output_dir, config):
    """Create a run directory that no other process can get."""
    stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    parent = Path(output_dir or os.environ.get("METSR_OUTPUT") or "output").resolve()
    for _ in range(20):
        path = parent / f"{config.get('name', 'run')}_{stamp}_seed_{config.seed}_{secrets.token_hex(2)}"
        try:
            path.mkdir(parents=True)
            return path
        except FileExistsError:
            continue
        except OSError as exc:
            raise LaunchError(f"Cannot create a run directory in {parent}: {exc}") from exc
    raise LaunchError(f"Cannot create a unique run directory in {parent}")


def _start_server(config, run_dir, backend, port, telemetry=None):
    """Write properties and start the simulator. Returns launch options and handles."""
    from .utils import simulation_launch as launcher
    from .utils.simulation_setup import prepare_sim_dirs
    options = config.launch_options(run_dir, backend)
    options.metsr_port = [port]
    if telemetry is not None:
        options.simulator_env = telemetry.environment()
    prepare_sim_dirs(options)
    if backend == "docker":
        if not getattr(options, "docker_image", None):
            options.docker_image = os.environ.get("METSR_DOCKER_IMAGE") or TESTED_IMAGE
        return options, launcher.run_simulation_in_docker(options)
    if backend == "apptainer":
        if not getattr(options, "appcontainer_image", None) and not getattr(options, "docker_image", None):
            options.docker_image = os.environ.get("METSR_DOCKER_IMAGE") or TESTED_IMAGE
        return options, launcher.run_simulation_in_appcontainer(options)
    options.thin_run = False
    if getattr(options, "simulator_jar", None) or os.environ.get("METSR_SIMULATOR_JAR"):
        # The run configurations still name a Java 8 folder for the old Repast build.
        options.java_executable = getattr(options, "java_executable", None) or shutil.which("java") or "java"
    elif not Path(str(getattr(options, "sim_dir", ""))).is_dir():
        raise LaunchError("backend='java' needs the simulator's JAR file. Set METSR_SIMULATOR_JAR or simulator_jar= to its path.")
    return options, launcher.run_simulations_in_background(options)


def _open_client(options, port, run_dir, timeout, startup_timeout):
    from .clients.METSRClient import METSRClient
    host = getattr(options, "metsr_host", None) or "localhost"
    return METSRClient(
        "127.0.0.1" if host in _LOOPBACK else host, port, sim_folder=str(run_dir), config=options,
        timeout=timeout, max_connection_wait=startup_timeout, connection_retry_interval=0.2, connection_open_timeout=5)


def _telemetry_for(value, config):
    """Accept what :func:`build_part` accepts, True, or ``"v2x": true`` from an older configuration."""
    if value is False or (value is None and not config.get("v2x")):
        return None
    from .telemetry import Telemetry
    return build_part(Telemetry, {} if value is None or value is True else value)


def _radio_for(value):
    from .v2x import V2X
    if isinstance(value, bool):
        raise ConfigurationError("v2x= takes a radio, for example metsr.V2X('builtin'). The Boolean in older configurations "
                                 "switches on Kafka telemetry instead. Use telemetry=metsr.Telemetry() for that.")
    return None if value is None else build_part(V2X, value)


def launch(config="town05", *, seed=None, port=None, output_dir=None, backend="docker", data_root=None,
           timeout=30, startup_timeout=180, record=None, dashboard=False, telemetry=None, v2x=None, cosimulator=None,
           run_id=None, **overrides):
    """Start a simulator and return a :class:`Simulation` that owns it.

    ``config`` is a scenario name, a JSON file, a mapping, a map with a road
    network or a resolved ``RunConfig``. Keyword overrides win over all of them.

    ``record`` is a sampling interval in seconds, or True for one second. It
    writes metrics, events and trajectories to the run directory.
    ``telemetry`` is a :class:`metsr.Telemetry` for the simulator's Kafka
    records and ``v2x`` a :class:`metsr.V2X` radio. Both can also be a
    dictionary with the options, or only the first one: ``v2x="veins"``.
    ``cosimulator`` is another simulator that shares the clock, for example
    :class:`metsr.carla.Carla`. ``timeout`` bounds each request in wall-clock
    seconds, and ``startup_timeout`` bounds the wait for the simulator. If
    anything fails, everything that was started is stopped before the exception
    reaches you.
    """
    from .maps import Map
    v2x = _radio_for(v2x)
    if backend not in BACKENDS:
        raise ConfigurationError(f"backend must be one of {', '.join(BACKENDS)}, got {backend!r}")
    if isinstance(config, Map):
        config = config.scenario()
    if seed is not None:
        overrides["seed"] = seed
    resolved = resolve_config(config, overrides=overrides, data_root=data_root)
    if record:
        resolved = resolved.updated(**{"enable_trajectory_binary_write": True, "enable_data_collection": True})
    if telemetry is False:
        resolved = resolved.updated(v2x=False)
    resolved.validate()
    telemetry = _telemetry_for(telemetry, resolved)
    requested = port if port is not None else (resolved.get("metsr_port") or [None])[0]
    if port is None and resolved.origins.get("metsr_port") != "override":
        requested = None  # Bundled configurations name port 4000, which allows one run at a time.
    chosen = free_port(requested)
    record_file = handles = client = session = None
    try:
        if telemetry is not None:
            resolved = telemetry.prepare(resolved)
        run_dir = _new_run_dir(output_dir, resolved)
        run_id = run_id or run_dir.name
        record_file = recording.RunRecord.create(run_dir, resolved, run_id=run_id, backend=backend)
        options, handles = _start_server(resolved, run_dir, backend, chosen, telemetry)
        handles.stop_on_crash()
        client = _open_client(options, chosen, run_dir, timeout, startup_timeout)
        session = Simulation(client, resolved, run_dir, handles=handles, record=record_file, backend=backend,
                             launch_arguments={"backend": backend, "output_dir": output_dir, "timeout": timeout,
                                               "startup_timeout": startup_timeout, "record": record})
        session._prepare()
        if telemetry is not None:
            session.telemetry = telemetry
            telemetry.start(session)
        if record:
            session.recorder = recording.Recorder(session, 1.0 if record is True else record)
        if cosimulator is not None:
            session.attach_cosimulator(cosimulator)
        if v2x is not None:
            session.attach_radio(v2x)
        if dashboard:
            session.open_dashboard(None if dashboard is True else dashboard)
        return session
    except BaseException as exc:
        if session is not None and session.cosimulator is not None:
            _roll_back(session.cosimulator.adapter, None)
        _roll_back(client, handles, telemetry)
        if record_file is not None:
            status, error = _ending(exc)
            record_file.finish(status, error=error if status == "interrupted" else str(exc) or type(exc).__name__)
        explained = isinstance(exc, MetsrError) and not isinstance(exc, SimulationError)
        if record_file is None or explained or not isinstance(exc, Exception):
            raise
        raise LaunchError(f"The simulator did not start: {_too_deep(exc, run_dir) or exc}\nLogs are in {run_dir / 'logs'}") from exc


def _too_deep(exc, run_dir):
    """Explain an error of Docker Desktop for Windows, which cannot read folders far below the drive."""
    levels = len(run_dir.parts) - 1
    if "Input/output error" in str(exc) and levels > 16:
        return (f"Docker cannot read its run directory. Docker Desktop for Windows fails for folders that are more than 16 levels "
                f"below the drive, and this one is at level {levels}. Choose a shorter output_dir")


def _roll_back(client, handles, telemetry=None):
    for resource in (client and client.close, handles and handles.cleanup, telemetry and telemetry.close):
        if resource:
            try:
                resource()
            except Exception:
                pass  # Report the original failure instead.


def connect(host="localhost", port=4000, *, config=None, run_dir=None, timeout=30, connect_timeout=10,
            step_size=None, dashboard=False, interactive=False):
    """Attach to a simulator that someone else started.

    Closing the returned session leaves the server running. Give ``config``,
    ``run_dir`` or ``step_size`` to work in seconds, because the server does
    not report the length of a tick.
    """
    from .clients.METSRClient import METSRClient
    from .utils.configuration import _read_property_values
    resolved = None if config is None else resolve_config(config)
    if step_size is None and resolved is not None:
        step_size = resolved.step_size
    if step_size is None and run_dir is not None:
        value = _read_property_values(Path(run_dir) / "data" / "Data.properties").get("SIMULATION_STEP_SIZE")
        step_size = float(value) if value else None
    try:
        client = METSRClient("127.0.0.1" if host in _LOOPBACK else host, port, timeout=timeout,
                             sim_folder=None if run_dir is None else str(run_dir),
                             max_connection_wait=connect_timeout, connection_retry_interval=0.2, connection_open_timeout=5)
        client.query_tick()  # A greeting does not say how far the simulation is.
    except (RuntimeError, TimeoutError) as exc:
        raise SimulationError(f"No METS-R simulator answered at {host}:{port}: {exc}") from exc
    session = Simulation(client, resolved, None if run_dir is None else Path(run_dir), step_size=step_size,
                         interactive=interactive)
    if dashboard:
        try:
            session.open_dashboard(None if dashboard is True else dashboard)
        except BaseException:
            session.close()
            raise
    return session


# Session
# -------

class Simulation:
    """One simulation session with its clock, schedule and shared state.

    Use it as a context manager. ``client`` is the full :class:`METSRClient`,
    and its ``query_*`` and control methods also work directly on the session.
    A session from ``launch`` owns its server and stops it on ``close``. A
    session from ``connect`` only disconnects.
    """

    def __init__(self, client, config, run_dir, *, handles=None, record=None, backend=None, step_size=None,
                 interactive=False, launch_arguments=None):
        self.client, self.config, self.run_dir = client, config, run_dir
        self.handles, self.record, self.backend = handles, record, backend
        self._step_size = step_size or (config.step_size if config else None)
        self._launch_arguments = launch_arguments or {}
        self.run_id = record.manifest["run_id"] if record else f"attached-{client.port}-{secrets.token_hex(3)}"
        self.epoch = 0
        self.closed = self._closing = self._cut = False
        self._stride = 200  # Ticks per request.
        self._clock = threading.RLock()  # Held while the clock moves, so that idle() finds a tick that stays.
        self.zones, self.stations = {}, {}
        self.control = RunControl(self.run_id, interactive=interactive, step_size=self._step_size or 1.0)
        self.schedule = Schedule(self._step_size or 1.0, client.current_tick or 0)
        self._snapshots = SnapshotCache(self)
        self._on_reset, self._on_event, self._on_decision, self._attachments = [], [], [], []
        self.episode = {}  # What a learning task says about its current episode.
        self.panels = []  # What extensions show on the page, see metsr.panels.
        self.recorder = self.radio = self.dashboard = self.traffic = self.telemetry = self.cosimulator = None
        _open_sessions.add(self)

    def _prepare(self):
        self._add_facilities()
        if self.traffic is not None:  # A relaunch reads the settings again.
            self.schedule.remove(self.traffic.event)
            self._on_reset.remove(self.traffic.restart)
            self.traffic = None
        if self.config.get("traffic"):
            from .traffic import RandomTraffic
            self.traffic = RandomTraffic(self, **self.config.get("traffic"))
            self.on_reset(self.traffic.restart)
        if self.record:
            self.record.update(status="running", ticks={"first": self.current_tick, "last": self.current_tick},
                               software={"simulator_image": recording.image_digest(self.handles[0])},
                               startup_seconds=self.startup_timings)

    # Clock
    # -----

    @property
    def owns_server(self):
        """True when closing this session also stops the simulator."""
        return self.handles is not None

    @property
    def current_tick(self):
        """Ticks since tick zero."""
        return int(self.client.current_tick or 0)

    @property
    def step_size(self):
        """Simulated seconds per tick."""
        if self._step_size is None:
            raise ConfigurationError("The length of a tick is unknown for this attached server. "
                                     "Pass step_size=, config= or run_dir= to metsr.connect().")
        return self._step_size

    @property
    def time(self):
        """Simulated seconds since tick zero."""
        return self.current_tick * self.step_size

    @property
    def startup_timings(self):
        """Seconds spent in each startup phase, where known."""
        timings = dict(self.handles[0].timings) if self.handles else {}
        return {key: value for key, value in {**self.client.startup_timings, **timings}.items() if value is not None}

    def tick(self, count=1):
        """Advance by an exact number of ticks and return the new tick."""
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise ConfigurationError(f"tick() needs a positive integer, got {count!r}")
        self.advance(count)
        return self.current_tick

    def advance_seconds(self, seconds):
        """Advance by simulated seconds, which have to be a whole number of ticks."""
        return self.tick(to_ticks(seconds, self.step_size, "advance_seconds"))

    def advance(self, ticks, events=None):
        """Advance ``ticks``, running scheduled work at each tick where it is due.

        ``events`` is an optional :class:`~metsr.state.RideHailingEvents`. Its
        events for the whole interval are returned.
        """
        with self._clock:
            return self._advance(ticks, events)

    def _advance(self, ticks, events):
        self._require_open()
        self.schedule.ensure_started(self.current_tick)
        target, collected = self.current_tick + ticks, []
        while (tick := self.current_tick) < target:
            due = self.schedule.next_due(tick)
            count = self.control.grant((target if due is None else min(due, target)) - tick, tick)
            if not count:
                break  # A reset was requested. The owner of the loop handles it.

            def move(ticks):
                if events is not None:
                    with self._errors():
                        return events.advance(ticks)
                for part in self._parts(ticks):
                    with self._errors():
                        self.client.tick(part, wait_forever=True, max_stalled_seconds=self.client.timeout)
                return []
            collected += move(count) if self.cosimulator is None else self.cosimulator.advance(count, move)
            if self.current_tick != tick + count:
                raise SimulationError(f"Expected tick {tick + count} but the server is at {self.current_tick}. "
                                      "Another client may be advancing it.")
            self.schedule.run_due(self.current_tick)
            self.control.consumed(count, self.current_tick)  # A step is done when the work of its last tick is.
        return collected

    def _parts(self, ticks):
        """Split a long wait into requests of about a second, because Ctrl+C takes effect between two requests."""
        while ticks > 0:
            part, began = min(ticks, self._stride), time.monotonic()
            yield part
            ticks -= part
            if part == self._stride:
                self._stride = max(1, round(part * min(4.0, 1 / max(time.monotonic() - began, 0.001))))

    @contextmanager
    def idle(self):
        """Let another thread read the simulator between two calls of the script.

        Yields False without waiting while the clock moves or the session closes.
        """
        free = self._clock.acquire(blocking=False)
        try:
            yield free and not self.closed and not self._closing
        finally:
            if free:
                self._clock.release()

    def _errors(self):
        return _Request(self)

    def _require_open(self):
        if self.closed:
            raise SessionClosedError("This simulation session is closed")
        if self._cut:
            raise SimulationError("A request of this session was cut off by Ctrl+C, so its replies can no longer be told apart. "
                                  "Close the session and start another one.")

    # State
    # -----

    def snapshot(self, coordinates=WGS84):
        """Return the fleet at the current tick. Consumers on one tick share one query."""
        self._require_open()
        with self._errors():
            return self._snapshots.get(coordinates)

    def totals(self):
        """Return running totals and current counts for the whole network."""
        self._require_open()
        client = self.client
        with self._errors():
            summary = client.send_receive_msg({"messageType": "stepStatus", "includeFrameSummary": True},
                                              ignore_heartbeats=True)
            # The summary's own vehicle count leaves out vehicles inside junctions.
            # The list of active roads can name a junction connector twice, so each segment counts once.
            vehicles = sum({segment["segmentId"]: segment["vehicleCount"]
                            for segment in client.query_active_roads()["data"]}.values())
            # Zone demand is refreshed periodically. The queue also reflects
            # requests added or dispatched since the last refresh, even on this tick.
            waiting_requests = len(client.query_pending_requests()["data"])
            zone_ids = client.query_zone()["zoneIds"]
            zones = client.query_zone(zone_ids)["data"] if zone_ids else []
            station_ids = client.query_chargingStation()["chargingStationIds"]
            stations = client.query_chargingStation(station_ids)["data"] if station_ids else []
        return {
            "vehicles": vehicles, "mean_speed_mps": summary.get("meanSpeed") if vehicles else None,
            "completed_trips": sum(zone["arrivedPrivateEV"] + zone["arrivedPrivateGV"] for zone in zones),
            "waiting_requests": waiting_requests,
            "picked_up": summary.get("pickupRequests"), "dropped_off": summary.get("dropoffRequests"),
            "abandoned": summary.get("leftRequests"), "energy_kwh": summary.get("energyConsumed"),
            "charging_vehicles": sum(station["chargingLevel2Count"] + station["chargingLevel3Count"]
                                     + station["chargingBusCount"] for station in stations),
        }

    @property
    def stats(self):
        """Return cumulative request counts, wait times and server ticks."""
        return {**self.client.get_rpc_profile(), "fleet_queries": self._snapshots.queries,
                "events": {event.name: event.count for event in self.schedule.events}}

    def __getattr__(self, name):
        # Reached only for names that the session itself does not define.
        if name.startswith("_") or "client" not in self.__dict__:
            raise AttributeError(name)
        value = getattr(self.client, name)
        if not callable(value):
            return value

        def call(*args, **kwargs):
            self._require_open()
            with self._errors():
                return value(*args, **kwargs)
        call.__name__, call.__doc__ = name, value.__doc__
        return call

    def _add_facilities(self):
        """Create the zones and charging stations that the scenario lists."""
        facilities = (self.config.get("facilities") if self.config else None) or {}
        zones, stations = facilities.get("zones") or [], facilities.get("charging_stations") or []
        with self._errors():
            if zones:
                reply = self.client.add_zone(
                    [zone["x"] for zone in zones], [zone["y"] for zone in zones],
                    [zone.get("capacity", 20) for zone in zones], [zone.get("type", 0) for zone in zones],
                    transform_coord=[not zone.get("degrees", False) for zone in zones])
                self.zones = _named(reply, zones, "zoneId", "zone")
            if stations:
                reply = self.client.add_charging_station(
                    [item["x"] for item in stations], [item["y"] for item in stations],
                    [item.get("l2", 0) for item in stations], [item.get("dcfc", 0) for item in stations],
                    [item.get("bus", 0) for item in stations], [item.get("price_l2", 0.2) for item in stations],
                    [item.get("price_dcfc", 0.5) for item in stations],
                    transform_coord=[not item.get("degrees", False) for item in stations])
                self.stations = _named(reply, stations, "chargingStationId", "charging station")

    # Reset and saved states
    # ----------------------

    def on_reset(self, callback):
        """Call ``callback(session)`` after each reset or load."""
        self._on_reset.append(callback)

    def on_event(self, callback):
        """Call ``callback(kind, fields)`` for each event that ``log`` writes."""
        self._on_event.append(callback)

    def log(self, kind, **fields):
        """Write an event at the current tick to the run directory and to the dashboard."""
        if self.recorder:
            self.recorder.log(kind, **fields)
        for callback in self._on_event:
            callback(kind, fields)

    def decided(self, reward, info):
        """Tell the dashboard about a decision of a learning task."""
        for callback in self._on_decision:
            callback(reward, info)

    def _new_epoch(self):
        self.epoch += 1
        self._snapshots.clear()
        self.schedule.restart()
        self.control.begin_epoch(self.epoch, self.current_tick)
        if self.recorder:
            self.recorder.log("reset")
        for callback in list(self._on_reset):
            callback(self)

    def reset(self, *, seed=None, **overrides):
        """Return to tick zero.

        The same seed and settings reuse the running process. Another seed or
        any changed setting needs a new process: the replacement starts first,
        so a failed launch leaves the current run usable.
        """
        with self._clock:
            return self._reset({key: value for key, value in {"seed": seed, **overrides}.items() if value is not None})

    def _reset(self, changes):
        self._require_open()
        if changes and self.config is None:
            raise ConfigurationError("Cannot change the seed or settings of a server that this session did not start. "
                                     "Use metsr.launch() for a new run.")
        config = self.config.updated(**changes) if changes else self.config
        if changes and config.fingerprint() != self.config.fingerprint():
            if not self.owns_server:
                raise ConfigurationError("A new seed or setting needs a relaunch, and this session does not own "
                                         "the server. Use metsr.launch() for a new run.")
            self._relaunch(config)
            return self
        with self._errors():
            self.client.reset()
        self._add_facilities()
        self._new_epoch()
        return self

    def _relaunch(self, config):
        port = free_port()
        arguments = self._launch_arguments
        run_dir = _new_run_dir(arguments.get("output_dir"), config)
        record = recording.RunRecord.create(run_dir, config, run_id=run_dir.name, backend=self.backend)
        handles = client = None
        try:
            options, handles = _start_server(config, run_dir, self.backend, port, self.telemetry)
            handles.stop_on_crash()
            client = _open_client(options, port, run_dir, arguments["timeout"], arguments["startup_timeout"])
        except BaseException as exc:
            _roll_back(client, handles)
            record.finish("failed", error=str(exc) or type(exc).__name__)
            if not isinstance(exc, Exception):
                raise
            raise LaunchError(f"The replacement simulator did not start, so the current run continues: {exc}") from exc
        if self.recorder:
            self.recorder.close()
        self._stop_server("completed")
        self.client, self.handles, self.record = client, handles, record
        self.config, self.run_dir, self.run_id = config, run_dir, run_dir.name
        self._step_size = self.schedule.step_size = self.control.step_size = config.step_size
        self.control.run_id = self.run_id
        self._prepare()
        if self.telemetry:
            self.telemetry.start(self)
        if self.recorder:
            self.recorder = recording.Recorder(self, self.recorder.event.interval * config.step_size)
        self._new_epoch()

    def save(self, name="state"):
        """Save the simulator state inside the run directory. Returns the name for ``load``."""
        self._require_open()
        if not self.owns_server:
            raise SimulationError("save() needs a session from metsr.launch(). For another server, "
                                  "call client.save() with a path on that machine.")
        if not name.replace("-", "").replace("_", "").isalnum():
            raise ConfigurationError("State names use letters, digits, dashes and underscores")
        (self.run_dir / "states").mkdir(exist_ok=True)
        with self._errors():
            self.client.save(f"states/{name}.zip")
        return name

    def load(self, name="state", reload_network=False):
        """Restore a state from ``save`` and start a new epoch."""
        self._require_open()
        if self.run_dir is None or not (self.run_dir / "states" / f"{name}.zip").is_file():
            raise ConfigurationError(f"No saved state named {name!r} in this run")
        with self._clock:
            with self._errors():
                self.client.load(f"states/{name}.zip", reload_network=reload_network)
            self._new_epoch()
        return self

    # Optional parts
    # --------------

    def attach(self, resource):
        """Close ``resource`` together with this session."""
        self._attachments.append(resource)
        return resource

    def attach_radio(self, radio):
        """Run a :class:`metsr.V2X` radio on this session's clock."""
        self.radio = _radio_for(radio)
        self.radio.start(self)
        return self.radio

    def attach_cosimulator(self, adapter, **options):
        """Move another simulator in lock-step with this session, see :mod:`metsr.cosim`.

        ``adapter`` is a :class:`metsr.cosim.CoSimulator`, for example
        :class:`metsr.carla.Carla`. The options go to
        :class:`metsr.cosim.CoSimulation`, which is returned.
        """
        from .cosim import CoSimulation
        if self.cosimulator is not None:
            raise ConfigurationError(f"{self.cosimulator.name} already shares the clock of this session")
        link = CoSimulation(self, adapter, **options)
        link.start()
        self.cosimulator = link
        return link

    def attach_telemetry(self, telemetry):
        """Read the Kafka records of a running simulator that already publishes them."""
        if telemetry.service or self.telemetry is not None:
            raise ConfigurationError("This simulator already has its broker. Pass metsr.Telemetry(servers=...) once, "
                                     "or launch the simulator with telemetry=...")
        telemetry.open(self.config.get("kafka_bootstrap_servers") if self.config else None)
        self.telemetry = telemetry
        telemetry.start(self)
        return telemetry

    def open_dashboard(self, dashboard=None, interactive=None):
        """Show this session in a browser dashboard.

        ``interactive`` lets the page pause, step and stop the run. By default
        that holds for sessions from ``launch`` and not for attached servers.
        """
        from .dashboard import Dashboard
        owned = dashboard is None
        dashboard = dashboard or Dashboard()
        if interactive is not None or self.owns_server:
            self.control.interactive = True if interactive is None else interactive
        dashboard.attach(self)
        self.dashboard = dashboard
        if owned:
            self.attach(dashboard)
        return dashboard

    # Shutdown
    # --------

    def resources(self):
        """List what this session owns and will release on ``close``."""
        owned = [{"kind": "socket", "id": self.client.uri}]
        for handle in self.handles or ():
            owned.append({"kind": handle.backend, "id": handle.identifier, "port": self.client.port})
        if self.record:
            owned.append({"kind": "run directory", "id": str(self.run_dir)})
        return owned

    def _stop_server(self, status, error=None):
        last_tick = self.client.current_tick
        problem = None
        if self.handles is not None:
            try:
                if self.client.ws is not None and self.client.state == "connected":
                    self.client.send_receive_msg({"messageType": "end"}, ignore_heartbeats=True, max_attempts=1,
                                                 timeout=min(10, self.client.timeout), return_errors=True)
            except Exception:
                pass  # The process may be gone already. The handles below settle it.
        try:
            self.client.close()
        finally:
            if self.handles is not None:
                try:
                    self.handles.cleanup()
                except RuntimeError as exc:
                    problem = exc
            if self.telemetry:
                try:
                    self.telemetry.finish(self.record)  # The simulator delivered its last records while stopping.
                except Exception as exc:
                    problem = problem or exc
            if self.record:
                self.record.finish(status, last_tick=last_tick, error=error)
        if problem:
            raise SimulationError(f"The shutdown failed: {problem}") from problem

    def close(self, status=None, error=None):
        """Release everything this session owns. Safe to call more than once."""
        if self.closed or self._closing:
            return
        if status is None:  # In a finally clause, the reason may be Ctrl+C.
            reason = sys.exc_info()[1]
            status, error = _ending(reason if isinstance(reason, KeyboardInterrupt) else None)
        self._closing = True
        if not self._clock.acquire(timeout=_IDLE_WORK_S):
            self.client.ws.close()  # Another thread waits for a simulator that does not answer.
            self._clock.acquire()
        try:
            self._close(status, error)
        finally:
            self._clock.release()

    def _close(self, status, error):
        _open_sessions.discard(self)
        failures = []
        tick = self.client.current_tick

        def finish_schedule():
            # The last samples still read the simulator, so the session stays open for them.
            try:
                if status == "completed" and tick is not None:
                    self.schedule.finish(tick)
            finally:
                self.closed = True

        for action in (finish_schedule,
                       self.radio.stop if self.radio else None,
                       self.cosimulator.finish if self.cosimulator else None,
                       self.recorder.close if self.recorder else None,
                       lambda: self.control.close(tick),
                       *(item.close for item in reversed(self._attachments)),
                       lambda: self.dashboard.detach(self) if self.dashboard else None):
            if action is None:
                continue
            try:
                action()
            except Exception as exc:
                failures.append(exc)
        try:
            self._stop_server("failed" if error and status == "completed" else status, error)
        finally:
            if self.telemetry:
                self.telemetry.close()
        if failures and error is None:
            raise SimulationError(f"The simulator stopped, but part of the shutdown failed: {failures[0]}") from failures[0]

    def terminate(self):
        """Stop the simulator, including one that this session only attached to."""
        if self.closed:
            return
        if not self.owns_server:
            with self._errors():
                self.client.send_receive_msg({"messageType": "end"}, ignore_heartbeats=True, max_attempts=1)
        self.close()

    def __enter__(self):
        self._require_open()
        return self

    def __exit__(self, exc_type, exc, traceback):
        from .control import RunStopped
        stopped = isinstance(exc, RunStopped)
        self.close(*(("stopped", None) if stopped else _ending(exc)))
        return stopped

    def __repr__(self):
        state = "closed" if self.closed else f"tick {self.current_tick}"
        kind = f"{self.backend} server" if self.owns_server else "attached server"
        return f"<metsr.Simulation {self.run_id}, {kind}, {state}>"


class _Request:
    """One call of the client. Its errors become the package's exception types, and Ctrl+C waits for the reply.

    A reply that nobody reads would be taken for the answer to the next
    request. A second Ctrl+C does not wait, and the session cannot go on.
    """

    def __init__(self, session):
        self._session, self._before, self._presses = session, None, 0

    def __enter__(self):
        if threading.current_thread() is threading.main_thread() and signal.getsignal(signal.SIGINT) is signal.default_int_handler:
            self._before = signal.signal(signal.SIGINT, self._interrupt)
        return self

    def _interrupt(self, *_):
        self._presses += 1
        if self._presses > 1:
            raise KeyboardInterrupt

    def __exit__(self, exc_type, exc, traceback):
        if self._before is not None:
            signal.signal(signal.SIGINT, self._before)
        if self._presses:
            self._session._cut = self._presses > 1
            raise KeyboardInterrupt from None
        if exc is None or not isinstance(exc, (TimeoutError, AssertionError, RuntimeError)) \
                or isinstance(exc, SimulationError):
            return False
        if isinstance(exc, TimeoutError):
            raise SimulationTimeout(str(exc)) from exc
        raise SimulationError(_refusal(exc) or str(exc) or "The simulator returned an unexpected reply") from exc


def _refusal(exc):
    """Explain a failed ``assert res["status"] ...`` of a client method by the reply that it looked at."""
    trace = exc.__traceback__
    while trace.tb_next:
        trace = trace.tb_next
    reply = trace.tb_frame.f_locals.get("res")
    if not isinstance(exc, AssertionError) or not isinstance(reply, dict) or reply.get("status") != "error":
        return None
    records = [reply, *(item for item in reply.get("data") or () if isinstance(item, dict))]
    reasons = [item[key] for key in ("message", "errorCode") for item in records if item.get(key)]
    return f"The simulator refused {reply.get('messageType')}: {reasons[0] if reasons else 'it gave no reason'}"


def _named(reply, records, key, label):
    """Match created IDs with the names in the scenario."""
    result = {}
    for index, (item, record) in enumerate(zip(reply["data"], records)):
        if item.get("status") == "error" or key not in item:
            raise SimulationError(f"The simulator could not add {label} {record.get('name', index)}: "
                                  f"{item.get('message', item)}")
        result[str(record.get("name", index))] = item[key]
    if len(result) != len(records):
        raise ConfigurationError(f"Each {label} needs a different name")
    return result


__all__ = ["Simulation", "RunConfig", "launch", "connect", "TESTED_IMAGE"]
