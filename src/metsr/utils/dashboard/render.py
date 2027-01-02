"""Share one completed-step fleet observation with a live map renderer.

The caller owns observation freshness: supply records only before the next
simulation advance, and identify their coordinate mode. No observations are
retained after ``render_with_records`` returns. Native render implementations
still own tick, link/facility queries, encoding, and delivery errors.
"""
from __future__ import annotations

from contextlib import contextmanager
from functools import wraps
import inspect
import threading

from metsr.utils.dashboard.fleet import _identity, _response
from metsr.utils.visualization.protocol import _viz_stream_record, _viz_vehicle_id


_QUERY_PARAMETERS = frozenset((
    "transform_coords", "include_public", "include_private", "vehicle_ids",
    "private_veh", "public_vehicle_ids", "private_vehicle_ids", "batch_size", "road_ids",
))


def _visualization_records(client, records):
    """Apply the existing renderer's namespace and attack-marker conventions."""
    if not isinstance(records, (list, tuple)):
        raise ValueError("Shared rendering requires complete full-network records")
    seen, public_keys = set(), set()
    for record in records:
        _response(record, "shared vehicle state")
        if not isinstance(record.get("isPrivate"), bool):
            raise ValueError("Shared vehicle state is missing its ownership namespace")
        key = (record["isPrivate"], _identity(record.get("vehicleId"), "vehicle identity"))
        if key in seen:
            raise ValueError("Duplicate vehicle in shared full-network records")
        seen.add(key)
        if not key[0]:
            public_keys.add(key)
    # Match automatic full-fleet visualization: stale public attack markers are
    # discarded, while private markers remain for trips not yet on the network.
    with client.viz_stream_lock:
        client._attack_vehicle_keys = {
            key for key in client._attack_vehicle_keys if key[0] or key in public_keys
        }
        attacked = set(client._attack_vehicle_keys)
    result = []
    for source in records:
        record = dict(source)
        if _viz_stream_record(record):
            private = record["isPrivate"]
            record["_viz_private_veh"] = private
            record["_viz_attack_vehicle"] = (private, str(_viz_vehicle_id(record))) in attacked
            result.append(record)
    return result


@contextmanager
def _share_render_records(client, records, transform_coords):
    if records is None or type(transform_coords) is not bool:
        yield
        return
    if (not hasattr(client, "__dict__") or not hasattr(client, "viz_stream_lock")
            or not isinstance(getattr(client, "_attack_vehicle_keys", None), set)):
        yield
        return
    owner_thread = threading.get_ident()
    installed = []

    def replacement_for(original, signature):
        @wraps(original)
        def replacement(*args, **kwargs):
            if threading.get_ident() != owner_thread:
                return original(*args, **kwargs)
            bound = signature.bind(*args, **kwargs)
            bound.apply_defaults()
            values = bound.arguments
            # Only the renderer's standard all-fleet request can consume this
            # observation. road_ids is render's internally collected active-road
            # hint; the complete observation also includes detached co-sim actors.
            if (values["transform_coords"] is not transform_coords
                    or values["include_public"] is not True
                    or values["include_private"] is not True
                    or any(values[name] is not None for name in (
                        "vehicle_ids", "public_vehicle_ids", "private_vehicle_ids"))):
                return original(*args, **kwargs)
            return _visualization_records(client, records)
        return replacement

    try:
        # Scenic's bundled client and this repo's VisualizationMixin use these
        # two names for the same operation. Do not patch generic vehicle RPCs.
        for name in ("_query_viz_stream_vehicle_records", "query_visualization_vehicles"):
            original = getattr(client, name, None)
            if not callable(original):
                continue
            try:
                signature = inspect.signature(original)
            except (ValueError, TypeError):
                continue
            if set(signature.parameters) != _QUERY_PARAMETERS:
                continue
            had_override = name in vars(client)
            previous = vars(client).get(name)
            replacement = replacement_for(original, signature)
            setattr(client, name, replacement)
            installed.append((name, replacement, had_override, previous))
        yield
    finally:
        for name, replacement, had_override, previous in reversed(installed):
            if vars(client).get(name) is replacement:
                if had_override:
                    setattr(client, name, previous)
                else:
                    delattr(client, name)


def render_with_records(client, *, network_records=None, transform_coords=False,
                        client_wait_timeout=0.0):
    """Render now, optionally sharing strict same-step full-network records.

    ``None`` means unavailable and uses native queries; ``[]`` is a valid empty
    fleet. Unsupported client APIs and coordinate/selection mismatches retain
    native querying. A render error is propagated once, with hooks restored.
    """
    render = client.render
    try:
        parameters = inspect.signature(render).parameters
    except (ValueError, TypeError):
        parameters = None
    accepts_timeout = parameters is None or "client_wait_timeout" in parameters or any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )
    with _share_render_records(client, network_records, transform_coords):
        if accepts_timeout:
            return render(client_wait_timeout=client_wait_timeout)
        return render()
