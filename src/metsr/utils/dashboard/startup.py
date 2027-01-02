"""Small, always-on startup timings without profiling the simulation loop."""
from __future__ import annotations

import json
from pathlib import Path
import time


class StartupTimings:
    """Time consecutive initialization stages; close a stage on any other state.

    These are worker wall times, including native calls and waits. They do not
    measure remote server CPU/GPU time. A killed worker leaves its active stage
    explicitly unfinished instead of reporting a fabricated duration.
    """

    def __init__(self, path, *, clock=time.perf_counter):
        self.path = Path(path)
        self.clock = clock
        self._started = clock()
        self._active = None
        self._phases = []

    def update(self, state, message, *, run=None, round_number=None):
        label = str(message)
        if self._active is None and state != "initializing":
            return
        if (self._active is not None and state == "initializing"
                and (self._active["message"], self._active["run"], self._active["round"])
                == (label, run, round_number)):
            return
        now = self.clock() - self._started
        if self._active is not None:
            phase = dict(self._active)
            phase.update(elapsed_s=max(0.0, now - phase["start_offset_s"]), ended_by=state)
            self._phases.append(phase)
        self._active = (dict(message=label, run=run, round=round_number, start_offset_s=now)
                        if state == "initializing" else None)
        payload = dict(schema_version=1, clock="worker_wall_seconds",
                       measured_startup_s=sum(phase["elapsed_s"] for phase in self._phases),
                       phases=self._phases, active_stage=self._active,
                       note="Initialization progress intervals, including native calls and waits; stages end on the next progress transition. Failure unwinding or work before the first running update may be included. These are not remote server CPU/GPU times.")
        temporary = self.path.with_name(self.path.name + ".tmp")
        temporary.write_text(json.dumps(payload, indent=2, allow_nan=False) + "\n", encoding="utf-8")
        temporary.replace(self.path)
