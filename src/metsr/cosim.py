"""Run METS-R together with another simulator on one clock.

There are two arrangements. An adapter can follow the session: it takes one
step for every METS-R tick, so scripts, environments and the dashboard keep the
clock (:meth:`metsr.Simulation.attach_cosimulator`). Or another program, such
as Scenic, runs its own loop and keeps the clock. :func:`follow` then puts a
session behind that program's client, and nothing else can advance it.

Both start with a comparison of time steps, maps, coordinates and leftover
vehicles. A mismatch stops the run at once, because later it would only show as
odd traffic.
"""

from contextlib import contextmanager
import csv
import math
from pathlib import Path

from .errors import ConfigurationError, CoSimulationError, MetsrError
from .panels import Choice, Panel
from .scheduler import METRICS

SAMPLE_S, TOLERANCE_M = 0.5, 3.0
_ROAD_POINTS = 40
EGO_COLUMNS = ("epoch", "tick", "time_s", "vehicle", "x_m", "y_m", "speed_mps", "other_x_m", "other_y_m", "gap_m")


class CoSimulator:
    """Adapter to one other simulator. Override what it can do and what it can tell.

    A vehicle is a ``(number, private)`` pair, because private and public
    vehicles have separate numbers. Positions are front bumpers in network
    meters, which METS-R uses with ``transform_coords=True``.
    """

    name = "co-simulator"
    telemetry_columns = ()  # What telemetry() adds to METS-R's values.
    pictures, choices = (), ()  # For the dashboard, see metsr.panels.

    def start(self, link):
        """Connect and prepare the shared roads. ``link.session`` is the METS-R session."""

    def step(self, move):
        """Advance by one METS-R tick. Call ``move()`` once, at the point where METS-R has to advance."""
        raise NotImplementedError

    def clock(self):
        """Return ``step_s``, ``time_s`` and ``waits``, which is True if the simulator moves only when told to."""
        return {}

    def compare_map(self, network):
        """Compare the map with a SUMO network file. Returns ``(True, False or None, explanation)``."""
        return None, f"{self.name} does not describe its map"

    def locate(self, points):
        """Return the nearest point on this simulator's roads for each point, or None."""
        return None

    def leftovers(self):
        """Describe vehicles that already exist before the run."""
        return []

    def actors(self):
        """Return the position of every vehicle that both simulators know, by vehicle."""
        return {}

    def watch(self, vehicle):
        """Follow this vehicle with cameras. None ends it."""

    def telemetry(self, vehicle):
        """Return the values of ``telemetry_columns`` for one vehicle."""
        return {}

    def facts(self):
        """Return ``(label, value)`` pairs for the dashboard."""
        return []

    def outcome(self):
        """Return what happened, for ``run.json``."""
        return {}

    def restart(self):
        """Remove the vehicles after METS-R was reset."""

    def close(self):
        """Remove everything that this adapter created, and leave the simulator as it was."""


class CoSimulation:
    """The link between a session and another simulator.

    ``ego`` is the vehicle that the cameras and ``cosimulation/ego.csv``
    follow: a number for a private vehicle, or a ``(number, private)`` pair.
    Without it, the first shared vehicle takes that part. ``owner`` names the
    program that keeps the clock, if that is not the session.
    """

    def __init__(self, session, adapter, *, ego=None, sample_s=None, tolerance_m=TOLERANCE_M, owner=None):
        self.session, self.adapter, self.name, self.owner = session, adapter, adapter.name, owner
        self.tolerance_m = float(tolerance_m)
        self._wanted = None if ego is None else (ego, True) if isinstance(ego, int) else (int(ego[0]), bool(ego[1]))
        self.ego, self.checks, self.steps, self.shared = None, [], 0, {}
        self.most_shared, self.worst_gap_m, self._gaps = 0, None, [0, 0.0]
        self._unmatched, self._reported, self._turn, self._table = set(), set(), False, None
        ticks = max(1, round((sample_s or SAMPLE_S) / session.step_size))
        self._event = session.schedule.every(self._sample, ticks=ticks, name="co-simulation", priority=METRICS)
        self._event.anchor = session.current_tick
        self.panel = Panel("cosimulation", self.name, self._facts, adapter.pictures,
                           [Choice("ego", "Follow", lambda: [_label(key) for key in sorted(self.shared)], self._choose), *adapter.choices])

    # Start and end
    # -------------

    def start(self):
        """Connect, compare both simulators and claim the clock."""
        try:
            with self._answers("did not start"):
                self.adapter.start(self)
                self.checks = self.check()
            failed = [item for item in self.checks if item["ok"] is False]
            if failed:
                raise CoSimulationError(f"METS-R and {self.name} do not fit together:\n" + "\n".join(f"- {item['name']}: {item['detail']}" for item in failed))
        except BaseException:
            self.session.schedule.remove(self._event)
            try:
                self.adapter.close()
            except Exception:
                pass  # The first problem is the one to report.
            raise
        self.session.on_reset(self._restarted)
        self.session.panels.append(self.panel)
        self._describe()

    def _describe(self):
        if self.session.record:
            now = self.adapter.clock().get("time_s")
            self.session.record.update(cosimulation=self.summary(), clocks={
                "owner": self.owner or "METS-R session",
                **({} if now is None else {"cosimulator_offset_s": round(now - self.session.time, 6)})})

    def _restarted(self, session):
        self.shared, self.ego, self._unmatched, self._reported = {}, None, set(), set()
        with self._answers("failed during the reset"):
            self.adapter.restart()
        self._describe()

    def finish(self):
        """Write the outcome and release the other simulator."""
        self.session.schedule.remove(self._event)
        try:
            self.panel.refresh()  # The page keeps the last values.
            if self.session.record:
                self.session.record.update(cosimulation=self.summary())
        finally:
            if self._table is not None:
                self._table.close()
            self.adapter.close()

    # Clock
    # -----

    @contextmanager
    def turn(self):
        """Let the program that owns the clock advance the session."""
        self._turn = True
        try:
            yield
        finally:
            self._turn = False

    def advance(self, ticks, move):
        """Take ``ticks`` steps together. ``move(n)`` advances METS-R and returns its events."""
        if self.owner:
            if not self._turn:
                raise CoSimulationError(f"{self.owner} keeps the clock of this session. Advance it there.")
            self.steps += ticks
            return move(ticks)
        collected = []
        for _ in range(ticks):
            moved = []

            def once():
                if moved:
                    raise CoSimulationError(f"{self.name} tried to advance METS-R twice in one step")
                moved.append(move(1))
            with self._answers(f"failed at tick {self.session.current_tick}"):
                self.adapter.step(once)
            if not moved:
                raise CoSimulationError(f"{self.name} finished a step without advancing METS-R")
            collected += moved[0]
            self.steps += 1
        return collected

    @contextmanager
    def _answers(self, what):
        try:
            yield
        except MetsrError:
            raise
        except (RuntimeError, OSError, TimeoutError, ImportError) as exc:
            raise CoSimulationError(f"{self.name} {what}: {exc}") from exc

    # Comparison
    # ----------

    def check(self):
        """Compare both simulators. ``ok`` is None where the other one cannot tell."""
        session, adapter, rows = self.session, self.adapter, []

        def add(name, ok, detail):
            rows.append({"name": name, "ok": ok, "detail": detail})
        clock, step = adapter.clock(), session.step_size
        other = clock.get("step_s")
        add("time step", None if other is None else math.isclose(other, step, rel_tol=1e-6),
            f"METS-R takes {step:g} s per tick" + ("" if other is None else f" and {self.name} {other:g} s per step"))
        waits = clock.get("waits")
        add("one clock", waits, f"{self.name} " + ("does not tell whether it waits for each step" if waits is None else "moves only when told to" if waits
                                                   else "runs freely. It has to wait for each step."))
        network = session.config.input_files().get("network_file") if session.config else None
        add("map", *(adapter.compare_map(Path(network)) if network else (None, "the network file of this server is unknown")))
        add("coordinates", *self._compare_coordinates())
        leftovers = adapter.leftovers()
        add("no leftover vehicles", not leftovers, f"{len(leftovers)} already in {self.name}: {', '.join(map(str, leftovers[:5]))}" if leftovers else "none")
        if self._wanted:
            add("ego vehicle", *self._find_ego())
        return rows

    def _compare_coordinates(self):
        client = self.session.client
        roads = client.query_road()["roadIds"]
        roads = roads[::max(1, len(roads) // _ROAD_POINTS)]
        lines = [row["centerline"] for row in client.query_centerline(roads, lane_index=0, transform_coords=True)["data"] if row.get("centerline")]
        points = [tuple(line[len(line) // 2][:2]) for line in lines]
        found = self.adapter.locate(points)
        if not found:
            return None, f"{self.name} cannot look up points on its roads"
        distances = sorted(math.dist(a, b) for a, b in zip(points, found))
        median, most = distances[len(distances) // 2], distances[int(0.9 * (len(distances) - 1))]
        detail = f"{len(points)} road points lie {median:.2f} m apart in the median and {most:.2f} m or less for 90%"
        if most <= self.tolerance_m:
            return True, detail
        span = max(max(axis) - min(axis) for axis in zip(*points))
        if span > 360 and all(abs(x) <= 180 and abs(y) <= 90 for x, y in found):
            detail += f". {self.name} seems to answer in degrees instead of network meters"
        return False, detail

    def _find_ego(self):
        number, private = self._wanted
        kinds = {True: "private vehicle", False: "taxi or bus"}
        exists = {kind: self.session.client.query_vehicle([number], private_veh=[kind])["data"][0].get("status") != "error" for kind in kinds}
        if exists[private]:
            return True, f"{kinds[private]} {number} exists"
        if exists[not private]:
            return False, f"{number} is a {kinds[not private]}, not a {kinds[private]}. Use ego=({number}, {not private})"
        return None, f"{kinds[private]} {number} has not been generated yet"

    def _sample(self, tick):
        """Compare the positions and find vehicles that only one simulator has."""
        session, client = self.session, self.session.client
        keys = [(row["vehicleId"], row["isPrivate"]) for row in client.query_cosim_vehicle()["data"]]
        poses = client.query_vehicle([key[0] for key in keys], private_veh=[key[1] for key in keys], transform_coords=True)["data"] if keys else []
        poses = {key: pose for key, pose in zip(keys, poses) if "x" in pose}
        with self._answers(f"failed at tick {tick}"):
            actors = self.adapter.actors()
        self.shared = {key: math.dist((poses[key]["x"], poses[key]["y"]), actors[key]) for key in poses.keys() & actors.keys()}
        self.most_shared = max(self.most_shared, len(self.shared))
        if self.shared:
            self.worst_gap_m = max(self.worst_gap_m or 0.0, *self.shared.values())
            self._gaps = [self._gaps[0] + len(self.shared), self._gaps[1] + sum(self.shared.values())]
        unmatched = {(key, "only METS-R") for key in poses.keys() - actors.keys()} | {(key, f"only {self.name}") for key in actors.keys() - poses.keys()}
        for key, where in sorted(unmatched & self._unmatched - self._reported):  # A handoff may take one sample.
            self.session.log("unmatched vehicle", vehicle=_label(key), where=where)
            self._reported.add((key, where))
        self._unmatched = unmatched
        self._follow_ego(tick, poses, actors)

    def _follow_ego(self, tick, poses, actors):
        before = self.ego
        self.ego = self._wanted if self._wanted in self.shared else before if before in self.shared and not self._wanted else (
            None if self._wanted else min(self.shared, default=None))
        if self.ego != before:
            self.adapter.watch(self.ego)
            self.session.log("ego", vehicle=_label(self.ego) if self.ego else None)
        if self.ego is None or self.session.run_dir is None or not self.session.record:
            return
        if self._table is None:
            folder = self.session.run_dir / "cosimulation"
            folder.mkdir(exist_ok=True)
            self._table = open(folder / "ego.csv", "w", newline="", encoding="utf-8")
            self._rows = csv.writer(self._table)
            self._rows.writerow([*EGO_COLUMNS, *self.adapter.telemetry_columns])
        pose, other, extra = poses[self.ego], actors[self.ego], self.adapter.telemetry(self.ego)
        self._rows.writerow([self.session.epoch, tick, round(self.session.time, 6), _label(self.ego), *(round(pose[name], 3) for name in ("x", "y", "speed")),
                             *(round(value, 3) for value in other), round(self.shared[self.ego], 3), *(extra.get(name) for name in self.adapter.telemetry_columns)])
        self._table.flush()

    def _choose(self, label):
        self._wanted = next((key for key in self.shared if _label(key) == label), None)

    # Reports
    # -------

    def summary(self):
        """Return the comparison and what happened so far."""
        count, total = self._gaps
        return {"name": self.name, "clock_owner": self.owner or "METS-R session", "steps": self.steps, "checks": self.checks, "most_shared_vehicles": self.most_shared,
                "largest_distance_m": None if self.worst_gap_m is None else round(self.worst_gap_m, 4), "mean_distance_m": round(total / count, 4) if count else None,
                "unmatched_vehicles": len(self._reported), **self.adapter.outcome()}

    def _facts(self):
        words = {True: "passed", False: "failed", None: "not possible"}
        now = f", now {max(self.shared.values()):.2f} m" if self.shared else ""
        return [("Clock", f"kept by {self.owner}" if self.owner else "kept by METS-R. Both simulators step together."), ("Shared vehicles", len(self.shared)),
                ("Largest distance between the simulators", "no shared vehicle yet" if self.worst_gap_m is None else f"{self.worst_gap_m:.2f} m{now}"),
                ("Vehicles in only one simulator", len(self._reported)), ("Ego vehicle", _label(self.ego) if self.ego else "none yet"), *self.adapter.facts(),
                *((f"Check of the {item['name']}" if item["name"] != "no leftover vehicles" else "Check for leftover vehicles", f"{words[item['ok']]}: {item['detail']}")
                  for item in self.checks)]


def _label(vehicle):
    return f"{'private' if vehicle[1] else 'public'} {vehicle[0]}"


# Programs that keep the clock
# ----------------------------

class _Borrowed:
    """The client of another program. The session uses it but never closes it."""

    def __init__(self, client):
        self._client, self._own = client, {name: getattr(client, name) for name in ("tick", "reset", "load", "close") if hasattr(client, name)}
        self.tick, self.reset, self.load = self._own["tick"], self._own["reset"], self._own.get("load")

    def __getattr__(self, name):
        return getattr(self._client, name)

    def lend(self, **replacements):
        for name, function in replacements.items():
            setattr(self._client, name, function)

    def close(self):
        """Give the client back as it was."""
        for name in self._own:
            self._client.__dict__.pop(name, None)


def follow(client, name="another program", *, config=None, step_size=None, output_dir=None, record=None, dashboard=False, adapter=None, **options):
    """Return a session for a program that keeps the clock, such as Scenic.

    Every ``client.tick()`` of that program also runs the session's recording,
    metrics, radio and dashboard, and its ``client.reset()`` starts a new
    epoch. Pausing the run on the page holds the program at its next tick.
    Closing the session gives the client back unchanged. If the program closes
    its client first, the session ends with it.

    ``config`` names the scenario, or give ``step_size`` in seconds. With
    ``record``, a run directory below ``output_dir`` gets the metrics and
    events. An ``adapter``, such as :class:`metsr.carla.CarlaWorld`, adds the
    comparison of positions and maps. ``options`` go to :class:`CoSimulation`.
    """
    from . import recording
    from .config import resolve_config
    from .simulation import Simulation, _new_run_dir
    resolved = None if config is None else resolve_config(config)
    if step_size is None and resolved is None:
        raise ConfigurationError("follow() needs config= or step_size= to know the length of a tick")
    if record and resolved is None:
        raise ConfigurationError("follow() needs config= to record a run")
    borrowed, run_dir, manifest = _Borrowed(client), None, None
    if record:
        run_dir = _new_run_dir(output_dir, resolved)
        manifest = recording.RunRecord.create(run_dir, resolved, run_id=run_dir.name, backend=name, attached=True)
        manifest.update(status="running", ticks={"first": client.current_tick, "last": client.current_tick})
    session = Simulation(borrowed, resolved, run_dir, record=manifest, step_size=step_size)
    if adapter is None:
        adapter = CoSimulator()
        adapter.name = name

    def tick(step_num=1, **_):
        with link.turn():
            session.advance(step_num)

    def replaced(method):
        def call(*arguments, **keywords):
            reply = method(*arguments, **keywords)
            session._new_epoch()
            return reply
        return call

    def close():
        session.close()
        client.close()
    try:
        if record:
            session.recorder = recording.Recorder(session, 1.0 if record is True else record)
        link = session.attach_cosimulator(adapter, owner=name, **options)
        borrowed.lend(tick=tick, reset=replaced(borrowed.reset), close=close, **({"load": replaced(borrowed.load)} if borrowed.load else {}))
        if dashboard:
            session.open_dashboard(None if dashboard is True else dashboard, interactive=True)
    except BaseException as exc:
        session.close("failed", str(exc) or type(exc).__name__)
        raise
    return session
