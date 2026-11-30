"""Small, simulator-independent payloads for live ego controls.

CARLA's ``steer`` is a normalized command, not a measured wheel angle. Only
explicitly retained model completions are displayed; navigation instructions,
prompts, audit records, and arbitrary agent objects are never serialized.
"""
from __future__ import annotations

from collections.abc import Mapping
import math
from typing import Any


CONTROL_KEYS = (
    "requested_throttle", "requested_brake", "requested_steer",
    "applied_throttle", "applied_brake", "applied_steer",
)
MAX_GENERATED_TEXT_CHARS = 65_536
_MISSING = object()


def _member(value: Any, name: str, default: Any = None) -> Any:
    """Read one known field; an unavailable diagnostic cannot stop a run."""
    try:
        return value.get(name, default) if isinstance(value, Mapping) else getattr(value, name, default)
    except Exception:
        return default


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def filter_ego_telemetry(values: Any) -> dict[str, Any]:
    """Keep only control values and bounded generated output in live state.

    Requested controls are accepted only when a caller has a real pre-attack
    snapshot. The native Scenic observer currently publishes applied controls
    only, since its previous ``last_control`` is also an applied-state sample.
    """
    if not isinstance(values, Mapping):
        return {}
    result = {key: _finite(values[key]) for key in CONTROL_KEYS if key in values}
    text = values.get("generated_text")
    if isinstance(text, str) and text.strip():
        if len(text) > MAX_GENERATED_TEXT_CHARS:
            text = text[:MAX_GENERATED_TEXT_CHARS] + "\n[Generated text preview truncated]"
        result["generated_text"] = text
        source = values.get("generated_text_source")
        if isinstance(source, str) and source.strip():
            result["generated_text_source"] = source[:120]
    return result


def ego_telemetry(actor: Any, ego: Any = None, *, agent_name: str | None = None) -> dict[str, Any]:
    """Read current applied controls and existing output without model work.

    ``get_control`` is the only actor read. No wheel physics, network metrics,
    inference calls, tensor transfers, or historical audit files are needed.
    """
    try:
        applied = actor.get_control()
    except Exception:
        applied = None
    result = {f"applied_{name}": _member(applied, name) for name in ("throttle", "brake", "steer")}

    agent = _member(_member(ego, "pcla"), "agent_instance")
    text = _member(agent, "latest_generated_text", _MISSING)
    # Older Impromptu adapters already retain their successful completion. If a
    # newer adapter explicitly cleared its latest output, do not revive it here.
    if text is _MISSING:
        text = _member(_member(agent, "last_prediction"), "response")
    if isinstance(text, str) and text.strip():
        result["generated_text"] = text
        source = _member(agent, "latest_generated_text_source")
        result["generated_text_source"] = source if isinstance(source, str) else agent_name
    return filter_ego_telemetry(result)
