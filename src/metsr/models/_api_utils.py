"""Batch validation shared by query and control APIs."""

import math
from collections.abc import Mapping

from metsr.utils.primitives import _is_sequence


def _batch_field_values(value, count, name, batch_name="vehID"):
    """Broadcast a scalar batch field or validate an explicit sequence."""
    if _is_sequence(value):
        values = list(value)
        if len(values) != count:
            raise ValueError(f"{name} must have the same length as {batch_name}")
        return values
    return [value] * count


def _query_by_id(client, message_type, ids):
    """Omit data for an index query. An explicit empty list is an empty batch."""
    msg = {"messageType": message_type}
    if ids is not None:
        msg["data"] = list(ids) if isinstance(ids, list) else [ids]
    res = client.send_receive_msg(msg, ignore_heartbeats=True)
    assert res["messageType"] == message_type, res["messageType"]
    return res


def _zone_request_records(zone_ids, dest, num, max_waiting_time):
    """Build the passenger records shared by the bus and taxi request queues."""
    if not isinstance(zone_ids, list):
        zone_ids = [zone_ids]
    count = len(zone_ids)
    destinations = dest if isinstance(dest, list) else [dest] * count
    counts = num if isinstance(num, list) else [num] * count
    waits = max_waiting_time if isinstance(max_waiting_time, list) else [max_waiting_time] * count
    assert count == len(destinations) == len(counts) == len(waits), \
        "zoneID, dest, num, and max_waiting_time must have the same length"

    records = []
    for origin, destination, passengers, wait in zip(zone_ids, destinations, counts, waits):
        record = {"originZoneId": origin, "destinationZoneId": destination, "passengerCount": passengers}
        if wait is not None:
            record["maxWaitTicks"] = wait
        records.append(record)
    return records


def _validate_pos_ref(value, count=None):
    """Validate a single reference or a parallel list for an explicit ID batch."""
    if count is not None and _is_sequence(value):
        return [_validate_pos_ref(ref) for ref in _batch_field_values(value, count, "pos_ref", "IDs")]
    if value not in (None, "frontBumper", "center", "rearBumper"):
        raise ValueError("pos_ref must be frontBumper, center, or rearBumper")
    return value


def _set_pos_ref(message, pos_ref, count=None):
    """Flat ID and fleet requests put pos_ref alongside their other options."""
    if pos_ref not in (None, "frontBumper"):
        message["pos_ref"] = _validate_pos_ref(pos_ref, count)


def _set_vehicle_pos_refs(records, pos_ref):
    """Attach one reference per vehicle in an object batch."""
    refs = _validate_pos_ref(pos_ref, len(records))
    if refs is None:
        return
    for i, record in enumerate(records):
        ref = refs[i] if isinstance(refs, list) else refs
        if ref is not None:
            record["pos_ref"] = ref


def _optional_vehicle_lengths(value, count, batch_name):
    """Broadcast and validate optional vehicle lengths in meters."""
    values = _batch_field_values(value, count, "length", batch_name=batch_name)
    normalized = []
    for index, item in enumerate(values):
        if item is None:
            normalized.append(None)
            continue
        if isinstance(item, bool):
            raise ValueError(
                f"length[{index}] must be a finite positive value in meters"
            )
        try:
            item = float(item)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"length[{index}] must be a finite positive value in meters"
            ) from exc
        if not math.isfinite(item) or item <= 0.0:
            raise ValueError(
                f"length[{index}] must be a finite positive value in meters"
            )
        normalized.append(item)
    return normalized


def _optional_vehicle_parameters(count, batch_name, *, vehicle_mass=None,
                                 battery_capacity=None, initial_soc=None,
                                 meters_per_kwh=None, energy_parameters=None):
    """Validate creation-only EV parameters and broadcast them per request record."""
    records = [{} for _ in range(count)]
    fields = {
        "vehicleMass": ("vehicle_mass", vehicle_mass),
        "batteryCapacity": ("battery_capacity", battery_capacity),
        "initialSoc": ("initial_soc", initial_soc),
        "metersPerKwh": ("meters_per_kwh", meters_per_kwh),
    }

    def number(value, name, *, lower=0, upper=None, allow_zero=False):
        try:
            result = float(value)
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError(f"{name} must be a finite number") from exc
        if (isinstance(value, bool) or not math.isfinite(result)
                or result < lower or (result == lower and not allow_zero)
                or (upper is not None and result > upper)):
            raise ValueError(f"{name} is outside its allowed range")
        return result

    for wire_name, (name, value) in fields.items():
        for record, item in zip(records, _batch_field_values(value, count, name, batch_name)):
            if item is not None:
                record[wire_name] = number(item, name, upper=1 if name == "initial_soc" else None,
                                           allow_zero=name == "initial_soc")
    energy_fields = {
        "frontalArea", "dragCoefficient", "rollingCoefficient", "rollingC1",
        "rollingC2", "auxiliaryPower", "regenCoefficient", "motorEfficiency", "gearEfficiency",
    }
    for record, energy in zip(records, _batch_field_values(
            energy_parameters, count, "energy_parameters", batch_name)):
        if energy is None:
            continue
        if not isinstance(energy, Mapping) or set(energy) - energy_fields:
            raise ValueError("energy_parameters must contain only supported energy-model fields")
        record["energyParameters"] = {
            key: number(value, key, upper=1 if key.endswith("Efficiency") else None,
                        allow_zero=key not in {"frontalArea", "motorEfficiency", "gearEfficiency"})
            for key, value in energy.items()
        }
    return records


def _apply_route_access(records, access_category):
    """Validate one access category per route pair before issuing the batch."""
    categories = _batch_field_values(access_category, len(records),
                                     "access_category", "route pairs")
    for record, category in zip(records, categories):
        if category is not None:
            if category not in {"private_gv", "private_ev", "taxi", "bus", "microtransit"}:
                raise ValueError("access_category must name one vehicle category")
            record["accessCategory"] = category
