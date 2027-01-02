"""What the dashboard knows about each run, training or recording.

The thread that owns a run's clock writes here, and while a script pauses, one
display thread. Web requests only read, so a browser can never delay or change
a simulation.
"""

from collections import deque
import itertools
from pathlib import Path
import threading
import time

from ..errors import CommandRejectedError, MetsrError
from ..live import LiveMap, map_reference
from ..recording import Recorder
from ..reports import METRICS
from ..scheduler import DISPLAY

HISTORY = 7200
METRIC_PANELS = {"traffic", "ride_hailing", "energy"}
_SAMPLE_GAP_S, _FRAME_GAP_S, _MEASURE_GAP_S = 0.1, 0.05, 0.5  # Wall-clock limits for display work.
_QUIET_S, _RETRY_S = 0.15, 5.0


class Feed:
    """The latest records, which readers follow by position."""

    def __init__(self, size=HISTORY):
        self._first, self._items, self._lock = 0, deque(maxlen=size), threading.Lock()

    def add(self, item):
        with self._lock:
            self._first += len(self._items) == self._items.maxlen
            self._items.append(item)

    def after(self, position=0, limit=2000):
        """Return up to ``limit`` records from ``position`` on, and the next position."""
        with self._lock:
            start = max(int(position), self._first)
            items = list(itertools.islice(self._items, start - self._first, start - self._first + limit))
        return {"next": start + len(items), "items": items}


class Monitor:
    """Common parts of everything that the page can open."""

    kind = "run"

    def __init__(self, hub, key, title):
        self.hub, self.key, self.title = hub, key, title
        self.state, self.error, self.created = "starting", None, time.time()
        self.feeds = {"events": Feed(500)}

    def note(self, kind, text, **fields):
        """Add a line to the event list."""
        self.feeds["events"].add({"kind": kind, "text": text, "wall": time.time(), **fields})
        self.hub.notify()

    def summary(self):
        return {"key": self.key, "kind": self.kind, "title": self.title, "state": self.state, "error": self.error,
                "created": self.created}

    def detail(self):
        return self.summary()

    def command(self, action, **fields):
        raise CommandRejectedError("This view has no controls")

    def close(self):
        """Release what the monitor holds. The run itself is not touched."""


class RunMonitor(Monitor):
    """One live session.

    ``driver`` tells who advances the clock: the ``dashboard``, a Python
    ``script``, or nobody yet for an ``attached`` server.
    """

    def __init__(self, hub, key, title, driver="script", experiment=None):
        super().__init__(hub, key, title)
        self.driver, self.experiment = driver, experiment
        self.session = self.live = self._event = None
        self.interval_s, self._wanted_interval = hub.interval, None
        self.feeds.update(metrics=Feed(), performance=Feed(), decisions=Feed(), radio=Feed())
        self.rejected = None
        self._row_key = self._sampled = self._measured = self._radio = self._radio_at = self._panels_at = None
        self._last_sample = self._last_radio = self._last_panels = 0.0
        self._gap = self._cancelled = False
        self._final = {}
        self._quiet_since, self._over = 0.0, threading.Event()

    # On the clock's thread
    # ---------------------

    def attach(self, session):
        """Follow a session. Call on the thread that advances it."""
        self.session, self.live = session, LiveMap(session, host=self.hub.host)
        self._schedule()
        session.on_reset(self._restarted)
        session.on_event(self._logged)
        session._on_decision.append(self.decided)
        session.control.while_paused.append(self._refresh)
        self.state = "running"
        try:
            self.live.open()
        except Exception as exc:
            self._display_failed("map", exc)
        self.note("start", f"Run {session.run_id} is ready")
        if self._cancelled:
            session.control.submit("stop", run_id=session.run_id)
        threading.Thread(target=self._catch_up, name="metsr-display", daemon=True).start()

    def _schedule(self):
        session = self.session
        if self._event is not None:
            session.schedule.remove(self._event)
        ticks = max(1, round(self.interval_s / session.step_size)) if session._step_size else 1
        self._event = session.schedule.every(self._update, ticks=ticks, name="dashboard", priority=DISPLAY,
                                             at_start=True, at_end=True)
        self._event.anchor = session.current_tick

    def _restarted(self, session):
        self._row_key = self._sampled = self._measured = self._radio = None
        self.note("reset", f"Reset to tick {session.current_tick}")
        self._frame(force=True)

    def _logged(self, kind, fields):
        self.note(kind, ", ".join(f"{name.replace('_', ' ')} {value}" for name, value in fields.items() if value is not None),
                  time_s=self.session.time)

    def _update(self, tick):
        """Refresh what somebody is looking at."""
        if self._wanted_interval is not None:
            self.interval_s, self._wanted_interval = self._wanted_interval, None
            self._schedule()
        self._measure(tick)
        self._sample(tick)
        self._look_at_radio()
        self._look_at_panels()
        self._frame()
        self._quiet_since = time.monotonic()
        self.hub.notify()

    def _catch_up(self):
        """Show the last tick of a script that has stopped for a moment, as between two notebook cells.

        The wall-clock limits above skip most ticks of a fast script, and nobody knows which one is the last.
        """
        while not self._over.wait(_QUIET_S):
            if time.monotonic() - self._quiet_since < _QUIET_S or not self._is_behind():
                continue
            with self.session.idle() as idle:
                if idle:
                    self._refresh(self.session.current_tick)

    def _is_behind(self):
        panels, now = self.hub.open_panels(self.key), (self.session.epoch, self.session.current_tick)
        extensions = self.session.panels
        return bool("map" in panels and self.live.port is not None and self.live.shown != now
                    or panels & METRIC_PANELS and self._row_key != now
                    or "radio" in panels and self.session.radio is not None and self._radio_at != now
                    or any(item.waiting or item.name in panels and self._panels_at != now for item in extensions))

    def _refresh(self, tick):
        """Runs a few times per second while the run is paused."""
        self._sample(tick)
        self._look_at_radio()
        self._look_at_panels()
        self._frame(force=self.live is not None and self.live.shown != (self.session.epoch, tick))
        self.hub.notify()

    def _sample(self, tick):
        session = self.session
        key = session.epoch, tick
        if key == self._row_key:
            return
        recorded = session.recorder.rows[-1] if session.recorder and session.recorder.rows else None
        if recorded is None or (recorded["epoch"], recorded["tick"]) != key:
            if not self.hub.open_panels(self.key) & METRIC_PANELS:
                self._gap = True
                return
            if time.monotonic() - self._last_sample < _SAMPLE_GAP_S:
                return
            try:
                recorded = {"epoch": session.epoch, "tick": tick, "time_s": round(session.time, 6), **session.totals()}
            except Exception as exc:
                self._display_failed("metrics", exc)
                return
            self._last_sample = time.monotonic()
            if self._gap and self._sampled is not None and session.recorder is None:
                # Nobody watched for a while. Leave a gap instead of a line across it.
                self.feeds["metrics"].add([session.epoch, tick, recorded["time_s"]] + [None] * len(METRICS))
        self._gap, self._row_key, self._sampled = False, key, recorded
        self.feeds["metrics"].add([recorded.get(name) for name in Recorder.COLUMNS])

    def _look_at_radio(self, last=False):
        """Copy the radio's state while somebody looks. The radio records everything in any case."""
        radio, now = self.session.radio, time.monotonic()
        if radio is None or not last and (now - self._last_radio < _SAMPLE_GAP_S
                                          or "radio" not in self.hub.open_panels(self.key)):
            return
        before, self._radio, self._last_radio = self._radio, radio.snapshot(), now
        self._radio_at = self.session.epoch, self.session.current_tick
        received, dropped = (self._radio[name] - (before[name] if before else 0) for name in ("received", "dropped"))
        if received + dropped:
            self.feeds["radio"].add({"epoch": self.session.epoch, "time_s": round(self.session.time, 6),
                                     "delivery_rate": received / (received + dropped),
                                     "latency_p50_ms": self._radio["latency_p50_ms"],
                                     "latency_p95_ms": self._radio["latency_p95_ms"]})

    def _look_at_panels(self):
        """Apply what the page chose in an extension's panel, and read the panels that somebody looks at."""
        shown, now = self.hub.open_panels(self.key), time.monotonic()
        due = now - self._last_panels >= _SAMPLE_GAP_S
        for panel in self.session.panels:
            try:
                panel.work()
                if due and panel.name in shown:
                    panel.refresh()
                    self._last_panels, self._panels_at = now, (self.session.epoch, self.session.current_tick)
            except Exception as exc:
                self._display_failed(panel.name, exc)

    def _measure(self, tick):
        now, session = time.monotonic(), self.session
        stats = session.client.get_rpc_profile()
        before = self._measured
        if before is None or tick < before[1]:
            self._measured = now, tick, stats
            return
        elapsed = now - before[0]
        if elapsed < _MEASURE_GAP_S:
            return
        self._measured = now, tick, stats
        ticks, requests = tick - before[1], stats["rpc_count"] - before[2]["rpc_count"]
        self.feeds["performance"].add({
            "epoch": session.epoch, "time_s": round(session.time, 6), "wall": time.time(),
            "speed": ticks * session.step_size / elapsed, "ticks_per_s": ticks / elapsed, "requests_per_s": requests / elapsed,
            "waiting_share": (stats["socket_wait_time"] - before[2]["socket_wait_time"]) / elapsed})

    def _frame(self, force=False):
        if self.live is None or self.live.port is None:
            return
        # A large fleet takes long to draw. Spend at most a quarter of the time on it.
        if not force and time.monotonic() - self.live.drawn_at < max(_FRAME_GAP_S, 3 * self.live.cost_s):
            return
        if not force and "map" not in self.hub.open_panels(self.key):
            return
        try:
            self.live.frame(force)
        except Exception as exc:
            self._display_failed("map", exc)

    def _display_failed(self, what, exc):
        # A display problem must not stop the run. A lost simulator fails at the next tick.
        self._quiet_since = time.monotonic() + _RETRY_S
        if self.rejected != (what, str(exc)):
            self.rejected = what, str(exc)
            self.note("warning", f"The {what} display could not be updated: {exc}")

    def decided(self, reward, info):
        """Record one decision of a task."""
        self.feeds["decisions"].add({"epoch": self.session.epoch, "decision": info["decision"], "time_s": info["time_s"],
                                     "reward": reward, "terms": info["reward_terms"], "metrics": info["metrics"]})
        self.hub.notify()

    def finish(self, state="completed", error=None):
        """Show how the run ended. The last values stay visible."""
        self._over.set()
        if self.session is not None and self.state not in ("completed", "stopped", "failed"):
            self._final = self._position()
            self._look_at_radio(last=True)
        self.state, self.error = state, error
        words = {"completed": "The run is complete", "stopped": "The run was stopped"}
        self.note("end", f"The run failed: {error}" if error else words.get(state, f"The run is {state}"))

    # On web request threads
    # ----------------------

    def _position(self):
        session, control = self.session, self.session.control
        seconds = session.time if session._step_size else None
        return {"run_id": session.run_id, "epoch": session.epoch, "tick": session.current_tick, "time_s": seconds,
                "step_s": session._step_size, "interactive": control.interactive, "can_reset": control.can_reset,
                "speed": control.speed, "commands": control.recent(5),
                "seed": session.config.seed if session.config else None,
                "scenario": session.config.scenario if session.config else None, "backend": session.backend,
                "owns_server": session.owns_server, "recording": session.recorder is not None,
                "run_dir": str(session.run_dir) if session.run_dir else None, "map": map_reference(session)}

    def summary(self):
        value = super().summary()
        value["driver"] = self.driver
        if self.session is not None:
            value.update(self._final or {**self._position(), "stream": self.live.url if self.live else None})
            if self.state == "running":  # A stopped clock is not the end. The simulator still has to go.
                value["state"] = "stopping" if self.session.control.stopped else self.session.control.state
        if self.experiment is not None:
            value["horizon_s"], value["task"], value["policy"] = (
                self.experiment.horizon_s, self.experiment.task, self.experiment.policy)
        elif self.session is not None and self.session.episode:
            value["task"], value["policy"] = self.session.episode["task"], self.session.episode["policy"] or "Python script"
        return value

    def detail(self):
        return {**self.summary(), "interval_s": self._wanted_interval or self.interval_s,
                "columns": list(Recorder.COLUMNS), "telemetry": self._telemetry(),
                "panels": [panel.describe() for panel in self.session.panels] if self.session is not None else [],
                "radio": self._radio or ({"backend": self.session.radio.backend}
                                         if self.session is not None and self.session.radio else None)}

    def _telemetry(self):
        """Counters of the Kafka reader and its newest records. They cost no request to the simulator."""
        telemetry = self.session.telemetry if self.session is not None else None
        if telemetry is None:
            return None
        shown = "telemetry" in self.hub.open_panels(self.key)
        return {**telemetry.summary(), "on_failure": telemetry.on_failure, "sensor": telemetry.sensor,
                "recent": telemetry.records(limit=15)[::-1] if shown else []}

    def command(self, action, **fields):
        if action == "interval":  # Display only, so it is allowed for read-only sessions too.
            value = fields.get("value")
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value <= 86_400:
                raise CommandRejectedError("The update interval has to be a positive number of seconds.")
            self._wanted_interval = float(value)
            return {"action": action, "status": "applied"}
        if self.session is None:
            if action != "stop" or self.driver != "dashboard":
                raise CommandRejectedError("The run is still starting.")
            self._cancelled = True
            return {"action": action, "status": "queued"}
        if action == "detach":
            if self.driver != "attached":
                raise CommandRejectedError("Only attached servers can be detached.")
            self.session.control.close(self.session.current_tick)
            return {"action": action, "status": "applied"}
        return self.session.control.submit(action, **{key: value for key, value in fields.items()
                                                      if key in ("run_id", "epoch", "ticks", "speed", "command_id")})

    def panel(self, name):
        """Return an extension's panel, or None."""
        return next((item for item in self.session.panels if item.name == name), None) if self.session is not None else None

    def choose(self, name, choice, value, run_id):
        """Pass a choice in an extension's panel to the clock's thread."""
        panel, session = self.panel(name), self.session
        if panel is None:
            raise CommandRejectedError("This run has no such panel.")
        if run_id != session.run_id:
            raise CommandRejectedError("This command names another run. Reload the page to see the current one.")
        if session.closed or session.control.stopped:
            raise CommandRejectedError("The run has stopped.")
        if not session.control.interactive:
            raise CommandRejectedError("This session is read-only. Its Python program controls the clock.")
        panel.choose(choice, value)
        return {"status": "queued"}

    def close(self):
        self._over.set()
        if self.live is not None and self.session is not None and not self.session.closed:
            self.live.close()


class TrainingMonitor(Monitor):
    """Training progress from :class:`metsr.training.DashboardCallback`."""

    kind = "training"

    def __init__(self, hub, key, title, run_dir=None, details=None):
        super().__init__(hub, key, title)
        self.state, self.run_dir, self.details = "running", Path(run_dir) if run_dir else None, details or {}
        self.feeds.update(updates=Feed(), episodes=Feed(), evaluations=Feed())
        self.workers, self.stream, self.map = [], None, None
        self.selected = self.wanted = None  # Worker whose map is shown, and the one that was asked for.

    def add(self, kind, row):
        """Store one record: update, episode, evaluation, workers or end."""
        if kind == "workers":
            self.workers = row
        elif kind == "end":
            self.state, self.error = row["status"], row.get("error")
            self.stream = None
            self.note("end", f"Training is {self.state}" + (f": {self.error}" if self.error else ""))
        else:
            self.feeds[f"{kind}s"].add(row)
        self.hub.notify()

    def show_worker(self, index, stream):
        """Report the map stream of the worker that was asked for."""
        self.selected, self.stream = index, stream
        self.hub.notify()

    def summary(self):
        return {**super().summary(), "driver": "training", "interactive": False,
                "run_dir": str(self.run_dir) if self.run_dir else None, **self.details}

    def detail(self):
        # Totals name their denominator, so a missing worker is visible.
        active = [worker for worker in self.workers if not worker.get("error")]
        return {**self.summary(), "workers": self.workers, "reporting_workers": len(active), "selected": self.selected,
                "stream": self.stream, "map": self.map}

    def command(self, action, **fields):
        if action != "worker":
            raise CommandRejectedError("Training runs are read-only. The Python program controls them.")
        index = fields.get("value")
        if index is not None and (isinstance(index, bool) or index not in range(len(self.workers))):
            raise CommandRejectedError(f"There is no worker {index}")
        self.wanted = -1 if index is None else index
        return {"action": action, "status": "queued"}


def recorded_panels(manifest):
    """Describe what radio, telemetry and co-simulation left in ``run.json``."""
    panels = []
    for name, title in (("cosimulation", None), ("radio", "Radio"), ("telemetry", "Kafka telemetry")):
        data = manifest.get(name)
        if not isinstance(data, dict):
            continue
        facts = [(key.replace("_", " "), f"{value:.4g}" if isinstance(value, float) else value)
                 for key, value in {**(data.get("options") or {}), **data}.items() if isinstance(value, (str, int, float)) and key != "name"]
        facts += [(f"check: {item['name']}", f"{ {True: 'passed', False: 'failed'}.get(item['ok'], 'not possible')}: {item['detail']}") for item in data.get("checks", ())]
        panels.append({"name": f"recorded-{name}", "title": title or data.get("name", name), "facts": facts, "problem": None, "pictures": [], "choices": []})
    return panels


class ReplayMonitor(Monitor):
    """A recorded run. Everything comes from its files."""

    kind = "replay"

    def __init__(self, hub, key, run):
        super().__init__(hub, key, run.id)
        self.run, self.state = run, "recorded"
        self.feeds["metrics"] = Feed(max(1, len(run.metrics)))
        for row in run.rows():
            self.feeds["metrics"].add([row.get(name) for name in Recorder.COLUMNS])
        self.epoch = run.metrics[-1]["epoch"] if run.metrics else 0
        for event in run.events:
            if event.get("epoch", 0) == self.epoch:
                self.feeds["events"].add({"kind": event.get("kind"), "time_s": event.get("time_s"), "tick": event.get("tick"),
                                          "text": ", ".join(f"{key} {value}" for key, value in event.items()
                                                            if key not in ("epoch", "tick", "time_s", "kind"))})

    def summary(self):
        manifest = self.run.manifest
        return {**super().summary(), "driver": "recording", "interactive": False, "run_id": self.run.id,
                "seed": (manifest.get("seeds") or {}).get("simulator"), "scenario": manifest.get("scenario"),
                "step_s": self.run.step_size, "status": self.run.status, "epoch": self.epoch,
                "created_at": manifest.get("created_at"), "run_dir": str(self.run.path)}

    def detail(self):
        problems, trajectory = self.run.problems(), None
        try:
            trajectory = self.run.trajectory()
        except MetsrError:
            pass  # problems() has the reason.
        clocks = self.run.manifest.get("clocks") or {}
        starts, common = clocks.get("videos", {}), {"epoch": self.epoch, "start_s": clocks.get("video_start_s", 0.0)}
        videos = sorted((self.run.path / "video").glob("*.mp4")) if (self.run.path / "video").is_dir() else []
        videos = [(path.name, starts.get(path.name, common)) for path in videos]
        reference = self.run.manifest.get("map") or {}
        return {**self.summary(), "columns": list(Recorder.COLUMNS), "problems": problems, "panels": recorded_panels(self.run.manifest),
                "trajectory": f"{trajectory['metsr']['folder']}/manifest.json" if trajectory and trajectory["chunks"] else None,
                "last_valid_tick": trajectory["metsr"]["last_valid_tick"] if trajectory else None,
                "video": [{"file": f"video/{name}", "start_s": start["start_s"]} for name, start in videos if start["epoch"] == self.epoch],
                "map": {"name": reference.get("name"), "version": reference.get("version"), "roads": self.run.has_roads}
                if (self.run.path / "map.json").is_file() else None}
