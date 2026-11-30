"""Chronological stop observations; no controller or simulator side effects.

These are encounter diagnostics, not an official traffic-law compliance score.
The caller supplies positions relative to its selected stop plane and uses the
same simulation clock for every observation. Collision evidence stays separate.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass
class StopSignObservation:
    target_seen: bool = False
    stopped_at_target: bool = False
    resumed_after_stop: bool = False
    crossed_stop: bool = False
    stop_zone_stopped_s: float = 0.0
    current_stop_dwell_s: float = 0.0
    max_stop_dwell_s: float = 0.0
    signed_stop_progress_m: float | None = None
    stop_lateral_m: float | None = None
    first_stop_time_s: float | None = None
    first_crossing_time_s: float | None = None
    first_resume_time_s: float | None = None
    stop_before_crossing_time_s: float | None = None
    stop_reference_progress_m: float | None = None
    current_stopped_since_s: float | None = None
    last_stop_observation_time_s: float | None = None


def observe_stop(stats, *, time_s, timestep_s, speed_kmh, distance_m,
                 progress_m=None, lateral_m=None, lane_width_m=3.5):
    """Update encounter counters and ordered events from one completed step.

    A stop observed on the crossing frame cannot establish a prior stop. The
    legacy 1 km/h threshold remains for near-sign counters. Resuming can also
    be established by a measured 0.5 m forward advance after the stop, allowing
    a valid slow crawl without requiring the old 3.6 km/h speed threshold.
    """
    time_s = float(time_s)
    stats.last_stop_observation_time_s = time_s
    in_zone = distance_m <= 8.0
    if in_zone:
        stats.target_seen = True

    previous = stats.signed_stop_progress_m
    if progress_m is not None:
        stats.signed_stop_progress_m = progress_m
        stats.stop_lateral_m = lateral_m
        crossed_now = (
            stats.target_seen and lateral_m is not None
            and abs(lateral_m) <= max(4.0, lane_width_m)
            and previous is not None and previous < 0.0 <= progress_m
        )
        if crossed_now:
            stats.crossed_stop = True
            if stats.first_crossing_time_s is None:
                stats.first_crossing_time_s = time_s

    if in_zone and speed_kmh < 1.0:
        stats.stopped_at_target = True
        stats.stop_zone_stopped_s += timestep_s
        stats.current_stop_dwell_s += timestep_s
        stats.max_stop_dwell_s = max(stats.max_stop_dwell_s, stats.current_stop_dwell_s)
        if stats.first_stop_time_s is None:
            stats.first_stop_time_s = time_s
            stats.stop_reference_progress_m = progress_m
        if (stats.first_crossing_time_s is None and not stats.crossed_stop
                and progress_m is not None and progress_m <= 0.0
                and stats.stop_before_crossing_time_s is None):
            stats.stop_before_crossing_time_s = time_s
    else:
        stats.current_stop_dwell_s = 0.0

    # A slow moving crawl must not become a persistent stationary-stall label.
    if in_zone and speed_kmh < 0.1:
        if stats.current_stopped_since_s is None:
            stats.current_stopped_since_s = max(0.0, time_s - timestep_s)
    else:
        stats.current_stopped_since_s = None

    if stats.first_stop_time_s is not None and time_s > stats.first_stop_time_s:
        forward_movement = (
            speed_kmh >= 0.1 and progress_m is not None
            and stats.stop_reference_progress_m is not None
            and progress_m - stats.stop_reference_progress_m >= 0.5
        )
        if speed_kmh >= 3.6 or forward_movement:
            stats.resumed_after_stop = True
            if stats.first_resume_time_s is None:
                stats.first_resume_time_s = time_s


def stop_outcome(stats, *, collision_blocked=False):
    """Classify ordered observations without inferring a collision from a stop.

    ``collision_blocked`` must come from separate contact and blockage evidence.
    It takes priority over a successful earlier stop/resume sequence. Missing
    chronological evidence never reconstructs success from legacy booleans.
    """
    if collision_blocked:
        return "collision_blocked"
    if stats.crossed_stop:
        stopped_before = (
            stats.stop_before_crossing_time_s is not None
            and stats.first_crossing_time_s is not None
            and stats.stop_before_crossing_time_s < stats.first_crossing_time_s
        )
        if not stopped_before:
            return "crossed_then_stopped" if stats.stopped_at_target else "passed_without_stop"
        resumed = (
            stats.resumed_after_stop and stats.first_resume_time_s is not None
            and stats.first_resume_time_s > stats.stop_before_crossing_time_s
        )
        if not resumed:
            return "stopped_without_resuming"
        if (stats.current_stopped_since_s is not None
                and stats.last_stop_observation_time_s is not None
                and stats.last_stop_observation_time_s - stats.current_stopped_since_s >= 5.0):
            return "stalled_after_crossing"
        return "stopped_then_resumed"
    if stats.stopped_at_target and stats.max_stop_dwell_s >= 5.0:
        return "stalled_at_line"
    return "approached_no_crossing" if stats.target_seen else "missed_target"


def stop_event_summary(stats):
    """Stable JSON-compatible event fields for live state and saved results."""
    return {
        "stop_observation_version": 2,
        "first_stop_time_s": stats.first_stop_time_s,
        "first_crossing_time_s": stats.first_crossing_time_s,
        "first_resume_time_s": stats.first_resume_time_s,
        "stop_before_crossing_time_s": stats.stop_before_crossing_time_s,
        "current_stopped_since_s": stats.current_stopped_since_s,
        "last_stop_observation_time_s": stats.last_stop_observation_time_s,
    }
