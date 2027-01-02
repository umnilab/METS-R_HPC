"""Measure simulation throughput separately from map and controller setup."""
from __future__ import annotations

import math
import time


def observer_camera_interval(args):
    """Capture observer images only as fast as preview or recording needs them.

    Recording rates round toward faster capture on whole simulation ticks. This
    configures only the dashboard's sensors; agent-owned sensors are untouched.
    """
    timestep = getattr(args, "timestep", None)
    if timestep is None:  # Older embedded callers retain capture on every tick.
        return 0.0
    interval_steps = max(1, int(getattr(args, "camera_every", 1)))
    recording = getattr(args, "recording", {})
    if recording.get("enabled"):
        required_steps = max(1, math.floor(1.0 / (float(recording["fps"]) * timestep) + 1e-9))
        interval_steps = min(interval_steps, required_steps)
    return interval_steps * timestep


class RunPerformance:
    """Time the complete Scenic run loop, including behaviors and observers.

    Setup, compilation, teardown, and artifact export are outside this interval.
    Aggregate CARLA tick waits separately without a sampling profiler.
    """

    def __init__(self, *, clock=time.perf_counter):
        self.clock = clock
        self._started = None
        self._elapsed = None
        self._carla_tick_calls = 0
        self._carla_tick_seconds = 0.0
        self._carla_tick_max = 0.0

    def start(self):
        self._started = self.clock()
        self._elapsed = None
        self._carla_tick_calls = 0
        self._carla_tick_seconds = 0.0
        self._carla_tick_max = 0.0

    def stop(self):
        if self._started is not None and self._elapsed is None:
            self._elapsed = max(0.0, self.clock() - self._started)

    def record_carla_tick(self, seconds):
        self._carla_tick_calls += 1
        self._carla_tick_seconds += seconds
        self._carla_tick_max = max(self._carla_tick_max, seconds)

    def summary(self, simulation_seconds, *, requested_seconds=None, completed=True):
        elapsed = self._elapsed
        ratio = simulation_seconds / elapsed if elapsed is not None and elapsed > 0 else None
        full_interval = requested_seconds is None or simulation_seconds + 1e-9 >= requested_seconds
        return dict(
            simulation_wall_time_s=elapsed,
            simulation_real_time_factor=ratio,
            simulation_real_time_target_met=(bool(completed and full_interval and ratio >= 1.0)
                                             if ratio is not None else None),
            carla_tick_wall_time_s=self._carla_tick_seconds,
            carla_tick_calls=self._carla_tick_calls,
            carla_tick_mean_s=(self._carla_tick_seconds / self._carla_tick_calls
                               if self._carla_tick_calls else None),
            carla_tick_max_s=(self._carla_tick_max if self._carla_tick_calls else None),
        )
