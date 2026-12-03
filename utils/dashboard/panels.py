"""Bounded-cadence worker reads of the dashboard's atomic visibility controls."""
from __future__ import annotations

import json
from pathlib import Path
import time

PANEL_KEYS = ("live_analysis", "network_traffic", "live_v2x")


class PanelVisibility:
    """Read an application's complete panel state, retaining the last valid state.

    Supply ``keys`` for a different set of panels. ``path`` selects an exact
    controls file; otherwise ``filename`` is resolved inside ``session_dir``.
    The historical keys and filename remain the defaults for existing callers.
    """

    def __init__(self, session_dir=None, defaults=None, *, keys=PANEL_KEYS, path=None,
                 filename="dashboard_panels.json", clock=time.monotonic, interval_s=0.25,
                 disabled=False):
        if isinstance(keys, (str, bytes)):
            raise ValueError("Panel keys must be a sequence of unique nonempty strings")
        self.keys = tuple(keys)
        if (not self.keys or any(not isinstance(key, str) or not key for key in self.keys)
                or len(set(self.keys)) != len(self.keys)):
            raise ValueError("Panel keys must be unique nonempty strings")
        if path is None and session_dir is None:
            raise ValueError("Provide a session directory or an explicit panel controls path")
        self.path = Path(path) if path is not None else Path(session_dir) / filename
        defaults = defaults or {}
        self.values = {key: defaults.get(key, True) for key in self.keys}
        if not all(isinstance(value, bool) for value in self.values.values()):
            raise ValueError("Panel defaults must be booleans")
        self.clock, self.interval_s = clock, interval_s
        self._next_read = float("-inf")
        self.disabled = bool(disabled)
        if self.disabled:
            self.values = dict.fromkeys(self.keys, False)

    def refresh(self, *, force=False):
        if self.disabled:
            return dict(self.values)
        now = self.clock()
        if force or now >= self._next_read:
            self._next_read = now + self.interval_s
            try:
                # Reject malformed/oversized controls without changing the last
                # good state; the writer normally replaces one complete file.
                if self.path.stat().st_size > 4096:
                    return dict(self.values)
                value = json.loads(self.path.read_text(encoding="utf-8"))
                if (isinstance(value, dict) and set(value) == set(self.keys)
                        and all(isinstance(value[key], bool) for key in self.keys)):
                    self.values = value
            except (OSError, ValueError):
                pass
        return dict(self.values)

    def enabled(self, key):
        return self.refresh()[key]
