"""Batch validation shared by query and control APIs."""

import math
from collections.abc import Mapping

from utils.primitives import _is_sequence


def _batch_field_values(value, count, name, batch_name="vehID"):
    """Broadcast a scalar batch field or validate an explicit sequence."""
    if _is_sequence(value):
        values = list(value)
        if len(values) != count:
            raise ValueError(f"{name} must have the same length as {batch_name}")
        return values
    return [value] * count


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
