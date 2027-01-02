"""Pause, step, slow down and stop a run from another thread.

Commands wait in a queue. The thread that owns the clock applies them between
two advances and then acknowledges them, so a command never lands mid-tick.
"""

from collections import OrderedDict
import itertools
import threading
import time

from .errors import CommandRejectedError, MetsrError

ACTIONS = ("pause", "resume", "step", "speed", "reset", "stop")
_HISTORY = 200
_SLICE_S = 0.1  # Wall-clock time that one advance covers when the speed is limited.


class RunStopped(MetsrError):
    """The run was stopped from the dashboard."""


class RunControl:
    """Commands for one session.

    ``interactive`` sessions accept commands. Others are read-only, which is
    the default for training runs and for servers that you attached to.
    ``can_reset`` is False when a script owns the loop, because a reset in the
    middle of its loop would confuse it.
    """

    def __init__(self, run_id, interactive=False, can_reset=False, step_size=1.0):
        self.run_id, self.interactive, self.can_reset = run_id, interactive, can_reset
        self.step_size, self.speed, self._pace = step_size, None, None
        self.epoch = 0
        self.paused = self.stopped = self.reset_requested = False
        self._budget, self._step = 0, None
        self._changed = threading.Condition()
        self._commands, self._numbers = OrderedDict(), itertools.count(1)
        self._queue = []
        self.while_paused = []  # Called on the clock's thread during a pause, for example to redraw a map.

    def submit(self, action, *, run_id, epoch=None, ticks=None, speed=None, command_id=None):
        """Queue a command. The same ``command_id`` is accepted once.

        ``speed`` is in simulated seconds per second. None removes the limit.
        """
        with self._changed:
            if command_id is not None and command_id in self._commands:
                return dict(self._commands[command_id])
            problem = self._problem(action, run_id, epoch, ticks, speed)
            if problem:
                raise CommandRejectedError(problem)
            command = {"id": command_id or f"{run_id}-{next(self._numbers)}", "action": action, "ticks": ticks,
                       "speed": speed, "epoch": self.epoch, "status": "queued", "submitted_at": time.time()}
            self._commands[command["id"]] = command
            while len(self._commands) > _HISTORY:
                self._commands.popitem(last=False)
            self._queue.append(command)
            self._changed.notify_all()
            return dict(command)

    def _problem(self, action, run_id, epoch, ticks, speed):
        if action not in ACTIONS:
            return f"Unknown command {action!r}. Use one of {', '.join(ACTIONS)}."
        if run_id != self.run_id:
            return "This command names another run. Reload the page to see the current one."
        if epoch is not None and epoch != self.epoch:
            return "The run was reset after this command was prepared. Try again."
        if not self.interactive:
            return "This session is read-only. Its Python program controls the clock."
        if self.stopped:
            return "The run has stopped."
        if action == "reset" and not self.can_reset:
            return "A Python script drives this run, so only the script can reset it."
        if action == "step" and (isinstance(ticks, bool) or not isinstance(ticks, int) or ticks < 1):
            return "A step needs a positive number of ticks."
        if action == "step" and not (self.paused or any(item["action"] == "pause" for item in self._queue)):
            return "Pause the run before stepping."
        if speed is not None and (isinstance(speed, bool) or not isinstance(speed, (int, float)) or not 0 < speed <= 1e6):
            return "The speed has to be a positive number of simulated seconds per second."
        return None

    def status(self, command_id):
        with self._changed:
            command = self._commands.get(command_id)
            return dict(command) if command else None

    def recent(self, count=5):
        """Return the latest commands, newest first."""
        with self._changed:
            return [dict(command) for command in list(self._commands.values())[:-count - 1:-1]]

    @property
    def state(self):
        return "stopped" if self.stopped else "paused" if self.paused else "running"

    def _finish(self, command, tick, status="applied"):
        command.update(status=status, tick=tick, finished_at=time.time())

    def _apply(self, tick):
        while self._queue and not self.reset_requested:
            command = self._queue[0]
            action = command["action"]
            if action == "step" and self._step is not None:
                return  # One step at a time.
            self._queue.pop(0)
            if action == "pause":
                self.paused = True
            elif action == "speed":
                self.speed, self._pace = command["speed"], None
            elif action == "resume":
                self.paused, self._pace = False, None
                if self._step is not None:
                    self._finish(self._step, tick, "superseded")
                self._budget, self._step = 0, None
            elif action == "step":
                self._budget, self._step = command["ticks"], command
                command.update(status="running", start_tick=tick)
                continue
            elif action == "reset":
                self.reset_requested = command
                return
            else:
                self.stopped = True
            self._finish(command, tick)

    def _wait_s(self, tick):
        """Return how long the clock has to wait to keep the chosen speed."""
        now = time.monotonic()
        if self._pace is None or tick < self._pace[1]:
            self._pace = now, tick
        started, first = self._pace
        ahead = started + (tick - first) * self.step_size / self.speed - now
        if ahead < -1:  # The simulator is slower than asked. Do not rush to catch up.
            self._pace = now, tick
        return ahead

    def grant(self, ticks, tick):
        """Return how many of ``ticks`` may run now. Blocks while the run is paused."""
        while True:
            with self._changed:
                self._apply(tick)
                if self.stopped:
                    raise RunStopped("The run was stopped from the dashboard")
                if self.reset_requested:
                    return 0
                if not self.paused:
                    if self.speed is None:
                        return ticks
                    wait = self._wait_s(tick)
                    if wait <= 0:
                        return min(ticks, max(1, int(self.speed * _SLICE_S / self.step_size)))
                    self._changed.wait(min(wait, 0.2))
                    continue
                if self._budget:
                    return min(ticks, self._budget)
                self._changed.wait(0.2)
            for callback in list(self.while_paused):
                callback(tick)

    def consumed(self, ticks, tick):
        """Report ticks that ran, which completes a pending step."""
        with self._changed:
            if self._step is not None:
                self._budget -= ticks
                if self._budget <= 0:
                    self._finish(self._step, tick)
                    self._budget, self._step = 0, None

    def begin_epoch(self, epoch, tick=0):
        """Start a new epoch after a reset. Commands from the old one are rejected."""
        with self._changed:
            self.epoch, self._pace = epoch, None
            if self.reset_requested:
                self._finish(self.reset_requested, tick)
                self.reset_requested = False
            if self._step is not None:
                self._finish(self._step, tick, "cancelled")
            self._budget, self._step = 0, None
            for command in self._queue:
                self._finish(command, tick, "cancelled")
            self._queue.clear()

    def close(self, tick=None):
        """Refuse further commands and wake a waiting clock."""
        with self._changed:
            self.stopped = True
            for command in self._queue:
                self._finish(command, tick, "cancelled")
            self._queue.clear()
            self._changed.notify_all()
