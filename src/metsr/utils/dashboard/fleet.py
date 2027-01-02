"""Strict, uncached full-network vehicle observations for dashboard consumers.

The caller may share a returned observation among consumers in one post-step
phase. This module never retains it across simulation steps, actor ownership
changes, or trials. Projected coordinates are requested explicitly for V2X.
"""
from __future__ import annotations

from collections.abc import Mapping
import inspect
import math


def _identity(value, label):
    if isinstance(value, bool) or not isinstance(value, (str, int)) or str(value) == "":
        raise ValueError(f"Missing or invalid {label}")
    return str(value)


def _nonnegative(value, label, *, integer=False):
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or value < 0
            or (integer and int(value) != value)):
        raise ValueError(f"Missing or invalid {label}")
    return int(value) if integer else float(value)


def _response(value, label, *, data=False):
    if (not isinstance(value, Mapping) or value.get("status") == "error"
            or value.get("messageType") == "error"):
        raise ValueError(f"{label} query failed")
    if data and not isinstance(value.get("data"), list):
        raise ValueError(f"{label} query did not return complete records")
    return value


def _supports_mixed_batches(client):
    """Recognize the inspected native API; custom adapters may opt in/out.

    A generic ``query_vehicle`` signature does not establish support for a
    per-ID ownership list. Keep scalar requests for unrecognized adapters.
    """
    capability = getattr(client, "supports_mixed_vehicle_queries", None)
    if type(capability) is bool:
        return capability
    method = getattr(client, "query_vehicle", None)
    function = inspect.unwrap(getattr(method, "__func__", method))
    return (getattr(function, "__module__", None), getattr(function, "__qualname__", None)) in {
        ("metsr.models.query_APIs.query_vehicles", "QueryVehiclesMixin.query_vehicle"),
        ("scenic.simulators.metsr.client", "METSRClient.query_vehicle"),
    }


def _vehicle_batches(groups, mixed):
    """Pack up to 1,000 requests while keeping returned IDs unambiguous.

    Some server versions omit isPrivate in responses. Never put the same ID
    from both namespaces in one request, even when mixed queries are supported.
    """
    batch, identities = [], set()
    for private, indexed in groups.items():
        if batch and not mixed:
            yield batch
            batch, identities = [], set()
        for identity in sorted(indexed):
            if len(batch) == 1000 or identity in identities:
                yield batch
                batch, identities = [], set()
            batch.append((private, identity, indexed[identity]))
            identities.add(identity)
    if batch:
        yield batch


def query_network_records(client, *, transform_coords):
    """Return complete states with public/private identity and coverage checked.

    On-road and co-simulation indexes are unioned without conflating public and
    private IDs. Missing, duplicate, unexpected, or wrong-owner state records
    reject the observation; an explicitly empty complete index is valid. Native
    clients pack public/private requests into shared batches where unambiguous,
    saving a state RPC without changing observation cadence or field coverage.
    """
    fleet = _response(client.query_on_road_vehicles(), "on-road vehicles")
    groups = {True: {}, False: {}}
    ownership_keys = ("privateVehicleIds", "publicVehicleIds")
    blocks = [fleet] if any(key in fleet for key in ownership_keys) else []
    if "data" in fleet:
        if not isinstance(fleet["data"], list):
            raise ValueError("Invalid full-network vehicle index")
        blocks.extend(fleet["data"])
    elif not blocks:
        raise ValueError("Missing full-network vehicle index")
    for block in blocks:
        _response(block, "on-road vehicle index")
        if not all(key in block for key in ownership_keys):
            raise ValueError("Incomplete full-network index: both public and private vehicle arrays are required")
        for private, key in ((True, "privateVehicleIds"), (False, "publicVehicleIds")):
            ids = block[key]
            if not isinstance(ids, list):
                raise ValueError(f"Invalid {key}")
            for value in ids:
                groups[private][_identity(value, "vehicle identity")] = value
    cosim = _response(client.query_cosim_vehicle(), "co-sim vehicles", data=True)
    for record in cosim["data"]:
        _response(record, "co-sim vehicle")
        if not isinstance(record.get("isPrivate"), bool):
            raise ValueError("Incomplete co-sim ownership record")
        identity = _identity(record.get("vehicleId"), "co-sim vehicle identity")
        groups[record["isPrivate"]][identity] = record["vehicleId"]
    records = []
    for batch in _vehicle_batches(groups, _supports_mixed_batches(client)):
        expected = {identity: private for private, identity, _ in batch}
        flags = [private for private, _, _ in batch]
        private_flags = flags[0] if all(flag is flags[0] for flag in flags) else flags
        response = _response(client.query_vehicle(
            id=[raw_id for _, _, raw_id in batch], private_veh=private_flags,
            transform_coords=transform_coords), "vehicle states", data=True)
        received = {}
        for record in response["data"]:
            _response(record, "vehicle state")
            identity = _identity(record.get("vehicleId"), "vehicle state identity")
            if identity not in expected or identity in received:
                raise ValueError("Unexpected or duplicate vehicle in full-network state response")
            private = expected[identity]
            if "isPrivate" in record and record["isPrivate"] is not private:
                raise ValueError("Vehicle state ownership does not match its requested namespace")
            received[identity] = dict(record, private_veh=private, isPrivate=private)
        if received.keys() != expected.keys():
            raise ValueError("Incomplete vehicle states; full-network observation unavailable")
        # A server may reorder a mixed response. Keep canonical private/public
        # order for downstream deterministic sampling and moment accumulation.
        records.extend(received[identity] for _, identity, _ in batch)
    return records
