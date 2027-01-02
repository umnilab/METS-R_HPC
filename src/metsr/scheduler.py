"""Integer tick schedules, so that no consumer drifts from the simulation clock.

Order within one tick: new traffic, radio exchange, metrics, recording, decision, display.
"""

from dataclasses import dataclass, field
import itertools
import math

from .errors import ScheduleError

TRAFFIC, RADIO, METRICS, RECORDING, DECISION, DISPLAY = 5, 10, 20, 30, 40, 50


def to_ticks(seconds, step_size, name="interval"):
    """Convert seconds to ticks. The interval has to be a whole number of ticks."""
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not math.isfinite(seconds) or seconds <= 0:
        raise ScheduleError(f"{name} must be a positive number of seconds, got {seconds!r}")
    ticks = round(seconds / step_size)
    if ticks < 1 or abs(ticks * step_size - seconds) > 1e-9 * max(1.0, seconds):
        lower = max(1, math.floor(seconds / step_size))
        raise ScheduleError(
            f"{name} of {seconds:g} s is not a whole number of {step_size:g} s ticks. "
            f"Use {lower * step_size:g} or {(lower + 1) * step_size:g} s, or change sim_step_size."
        )
    return ticks


@dataclass(order=True)
class Event:
    """One recurring consumer. It runs at ``anchor + k * interval`` for whole ``k >= 1``."""

    priority: int
    order: int
    name: str = field(compare=False)
    interval: int = field(compare=False)
    callback: object = field(compare=False)
    at_start: bool = field(compare=False, default=False)
    at_end: bool = field(compare=False, default=False)
    anchor: int = field(compare=False, default=0)
    last: int = field(compare=False, default=None)
    count: int = field(compare=False, default=0)

    def next_after(self, tick):
        return self.anchor + ((tick - self.anchor) // self.interval + 1) * self.interval

    def due(self, tick):
        return tick > self.anchor and (tick - self.anchor) % self.interval == 0


class Schedule:
    """Recurring work on one simulation clock.

    A callback receives the current tick. ``at_start`` also runs it once when
    the schedule starts. ``at_end`` also runs it when ``finish()`` falls between
    two due ticks, which gives a shorter final interval. Neither changes the
    regular cadence.
    """

    def __init__(self, step_size, tick=0):
        self.step_size = float(step_size)
        self._events = []
        self._order = itertools.count()
        self._start = tick
        self._started = False

    def every(self, callback, *, seconds=None, ticks=None, name=None, priority=METRICS,
              at_start=False, at_end=False):
        """Run ``callback(tick)`` at a fixed interval, in seconds or in ticks."""
        name = name or getattr(callback, "__name__", "event")
        if (seconds is None) == (ticks is None):
            raise ScheduleError(f"{name}: give either seconds or ticks")
        if ticks is None:
            ticks = to_ticks(seconds, self.step_size, name)
        elif isinstance(ticks, bool) or not isinstance(ticks, int) or ticks < 1:
            raise ScheduleError(f"{name}: ticks must be a positive integer, got {ticks!r}")
        event = Event(priority, next(self._order), name, ticks, callback, at_start, at_end, self._start)
        self._events.append(event)
        self._events.sort()
        return event

    def remove(self, event):
        """Stop running an event."""
        self._events = [item for item in self._events if item is not event]

    @property
    def events(self):
        return tuple(self._events)

    def start(self, tick):
        """Anchor every interval at ``tick`` and run the ``at_start`` consumers."""
        self._start, self._started = tick, True
        for event in self._events:
            event.anchor, event.last, event.count = tick, None, 0
        self._run([event for event in self._events if event.at_start], tick)

    def ensure_started(self, tick):
        """Start at ``tick`` unless the schedule is running."""
        if not self._started:
            self.start(tick)

    def restart(self):
        """Forget the anchor. The next advance starts the schedule again."""
        self._started = False

    def next_due(self, tick):
        """Return the first tick after ``tick`` that has work, or None."""
        return min((event.next_after(tick) for event in self._events), default=None)

    def run_due(self, tick):
        """Run everything due at ``tick``, in priority order."""
        self._run([event for event in self._events if event.due(tick)], tick)

    def finish(self, tick):
        """Run ``at_end`` consumers for a final interval that was cut short."""
        if self._started:
            self._run([event for event in self._events if event.at_end
                       and event.last != tick and tick > event.anchor], tick)

    def _run(self, events, tick):
        for event in events:
            if event.last == tick:
                continue
            event.last = tick
            event.count += 1
            event.callback(tick)
