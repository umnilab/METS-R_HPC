"""Formal trial results, independent of optional dashboard sampling.

Network observations are strict METS-R full-network snapshots. Integrals use
right-endpoint samples and their actual elapsed interval, never a local CARLA
fallback or a cached fleet imputed across an explicitly failed observation.
"""
from __future__ import annotations

from collections.abc import Mapping
import math

from utils.dashboard.fleet import _identity, _response, query_network_records


def _number(value, label, *, integer=False):
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or value < 0
            or (integer and int(value) != value)):
        raise ValueError(f"Missing or invalid {label}")
    return int(value) if integer else float(value)


def snapshot_from_records(records):
    """Extract formal speeds from a complete, ownership-checked fleet response.

    Coverage is established by ``query_network_records``. This second check
    preserves metric-specific validation when another consumer can tolerate an
    unavailable speed (for example, V2X's existing BSM fallback).
    """
    vehicles = {}
    for record in records:
        _response(record, "vehicle state")
        private = record.get("isPrivate")
        if not isinstance(private, bool):
            raise ValueError("Incomplete vehicle state ownership")
        identity = (private, _identity(record.get("vehicleId"), "vehicle state identity"))
        if identity in vehicles:
            raise ValueError("Duplicate vehicle in full-network snapshot")
        vehicles[identity] = _number(record.get("speed"), "vehicle speed")
    return dict(vehicles=vehicles, vehicle_count=len(vehicles))


def query_network_snapshot(client):
    """Return strict ownership-qualified speeds for the entire active fleet."""
    return snapshot_from_records(query_network_records(client, transform_coords=False))


def _snapshot_vehicles(snapshot):
    if not isinstance(snapshot, Mapping) or not isinstance(snapshot.get("vehicles"), Mapping):
        raise ValueError("Missing full-network snapshot vehicles")
    result = {}
    for key, speed in snapshot["vehicles"].items():
        if not isinstance(key, tuple) or len(key) != 2 or not isinstance(key[0], bool):
            raise ValueError("Vehicle snapshot identity must be (is_private, id)")
        identity = (key[0], _identity(key[1], "snapshot vehicle identity"))
        if identity in result:
            raise ValueError("Duplicate normalized vehicle identity in snapshot")
        result[identity] = _number(speed, "vehicle speed")
    if "vehicle_count" in snapshot and _number(snapshot["vehicle_count"], "vehicle count", integer=True) != len(result):
        raise ValueError("Vehicle count does not match the full-network snapshot")
    return result


def _arrival_counters(client):
    index = _response(client.query_zone(), "zone index").get("zoneIds")
    if not isinstance(index, list) or not index:
        raise ValueError("No METS-R zone arrival counters available")
    ids = {}
    for value in index:
        identity = _identity(value, "zone identity")
        if identity in ids:
            raise ValueError("Duplicate zone identity")
        ids[identity] = value
    counters = {}
    ordered = list(ids)
    for start in range(0, len(ordered), 1000):
        batch = ordered[start:start + 1000]
        expected, seen = set(batch), set()
        response = _response(client.query_zone(id=[ids[key] for key in batch]), "zone arrivals", data=True)
        for row in response["data"]:
            _response(row, "zone arrival record")
            identity = _identity(row.get("zoneId"), "zone arrival identity")
            if identity not in expected or identity in seen:
                raise ValueError("Unexpected or duplicate zone arrival record")
            seen.add(identity)
            for key in ("arrivedPrivateEV", "arrivedPrivateGV"):
                counters[(identity, key)] = _number(row.get(key), key + " counter", integer=True)
        if seen != expected:
            raise ValueError("Incomplete zone arrival counters")
    return counters


class _WeightedMoments:
    """Numerically stable population moments with time or vehicle-time weights."""
    def __init__(self):
        self.weight = self.mean = self.m2 = 0.0
        self.minimum = self.maximum = None

    def add(self, value, weight):
        if weight <= 0:
            return
        total = self.weight + weight
        delta = value - self.mean
        self.mean += delta * weight / total
        self.m2 += delta * delta * self.weight * weight / total
        self.weight = total
        self.minimum = value if self.minimum is None else min(value, self.minimum)
        self.maximum = value if self.maximum is None else max(value, self.maximum)

    def summary(self, prefix):
        return {prefix + "mean_mps": self.mean if self.weight else None,
                prefix + "min_mps": self.minimum, prefix + "max_mps": self.maximum,
                prefix + "std_mps": math.sqrt(max(0.0, self.m2 / self.weight)) if self.weight else None}


class TrialMetrics:
    """Accumulate one trial; call ``finish_counters`` before actor teardown.

    ``observe`` receives ego speed every simulation step. A fresh network
    snapshot (or explicit query error) is passed only at the chosen network
    cadence. Its integration interval is time since the previous network
    observation, independent of ego's cadence. Query once more at the final
    simulation time to cover any last fractional interval. Passing neither
    snapshot nor error means no network observation, not an empty fleet.
    """
    def __init__(self, free_flow_speed_mps=13.4):
        self.free_flow_speed_mps = _number(free_flow_speed_mps, "free-flow speed")
        if self.free_flow_speed_mps <= 0:
            raise ValueError("Free-flow speed must be positive")
        self._start = self._time = self._network_time = None
        self._ego, self._network = _WeightedMoments(), _WeightedMoments()
        self._seen = set()
        self._fleet_observed = False
        self._initial_count = None
        self._zone_baseline = None
        self._arrived = None
        self._counters_finished = False
        self._network_valid = self._network_missing = self._ego_missing = 0.0
        self._network_samples = self._network_failures = 0
        self._travel_time = self._congestion = 0.0
        self._errors = {}

    def _error(self, key, error):
        messages = self._errors.setdefault(key, [])
        message = str(error) or type(error).__name__
        if message not in messages and len(messages) < 10:
            messages.append(message)

    def begin(self, client, time_s=0, snapshot=None, network_error=None):
        if self._start is not None:
            raise RuntimeError("TrialMetrics has already begun")
        self._start = self._time = self._network_time = _number(time_s, "simulation time")
        try:
            if network_error is not None:
                raise ValueError(str(network_error))
            fleet = _snapshot_vehicles(query_network_snapshot(client) if snapshot is None else snapshot)
            self._seen.update(fleet)
            self._fleet_observed = True
            self._initial_count = len(fleet)
        except Exception as exc:
            self._error("initial_fleet", exc)
        try:
            self._zone_baseline = _arrival_counters(client)
        except Exception as exc:
            self._error("arrivals", "Trial-start counters unavailable: " + str(exc))

    def observe(self, time_s, ego_speed_mps, network_snapshot=None, network_error=None):
        if self._start is None:
            raise RuntimeError("Call begin before observing a trial")
        now = _number(time_s, "simulation time")
        if now < self._time:
            raise ValueError("Simulation observation time moved backwards")
        if network_snapshot is not None and network_error is not None:
            raise ValueError("Supply a network snapshot or a network error, not both")
        ego_dt = now - self._time
        if ego_dt > 0:
            try:
                self._ego.add(_number(ego_speed_mps, "ego speed"), ego_dt)
            except ValueError as exc:
                self._ego_missing += ego_dt
                self._error("ego_speed", exc)
        self._time = now
        if network_snapshot is None and network_error is None:
            return
        dt = now - self._network_time
        self._network_time = now
        try:
            if network_error is not None:
                raise ValueError(str(network_error))
            fleet = _snapshot_vehicles(network_snapshot)
        except Exception as exc:
            self._network_missing += dt
            self._network_failures += int(dt > 0)
            self._error("network", exc)
            return
        self._seen.update(fleet)
        self._fleet_observed = True
        if dt <= 0:
            return
        self._network_samples += 1
        self._network_valid += dt
        self._travel_time += len(fleet) * dt
        self._congestion += math.fsum(max(0.0, 1.0 - speed / self.free_flow_speed_mps)
                                     for speed in fleet.values()) * dt
        for speed in fleet.values():
            self._network.add(speed, dt)

    def finish_counters(self, client):
        if self._counters_finished:
            return self._arrived
        self._counters_finished = True
        if self._start is None:
            self._error("arrivals", "Trial metrics never began; arrival counters unavailable")
            return None
        if self._zone_baseline is None:
            return None
        try:
            final = _arrival_counters(client)
            if final.keys() != self._zone_baseline.keys():
                raise ValueError("Zone arrival counter coverage changed during the trial")
            if any(value < self._zone_baseline[key] for key, value in final.items()):
                raise ValueError("METS-R zone arrival counter reset during the trial")
            self._arrived = sum(final[key] - value for key, value in self._zone_baseline.items())
        except Exception as exc:
            self._error("arrivals", exc)
        return self._arrived

    def summary(self):
        duration = 0.0 if self._start is None else self._time - self._start
        tail = 0.0 if self._start is None else max(0.0, self._time - self._network_time)
        complete = self._start is not None and self._network_missing == 0 and tail <= 1e-9
        errors = {key: list(values) for key, values in self._errors.items()}
        if tail > 1e-9:
            errors["network_tail"] = [f"Final {tail:g} s has no network endpoint observation"]
        if not self._counters_finished:
            errors["arrivals_endpoint"] = ["Final arrival counters have not been sampled"]
        return dict(
            duration_s=duration, spawned_vehicles=len(self._seen) if self._fleet_observed else None,
            initial_vehicle_count=self._initial_count,
            spawned_scope="Observed unique active public/private vehicle IDs, including initial fleet; not exact spawn events",
            arrived_vehicles=self._arrived,
            arrived_scope="Completed private EV/GV trips summed over every METS-R zone; final minus trial-start counters",
            **self._ego.summary("ego_speed_"), **self._network.summary("network_speed_"),
            avg_network_speed_mps=self._network.mean if self._network.weight else None,
            speed_statistics_scope="Valid observed intervals; ego time-weighted, network vehicle-time-weighted; population standard deviation",
            total_vehicle_travel_time_s=self._travel_time if complete else None,
            congestion_score_s=self._congestion if complete else None,
            network_delay_s=self._congestion if complete else None,
            partial_total_vehicle_travel_time_s=self._travel_time,
            partial_congestion_score_s=self._congestion, partial_network_delay_s=self._congestion,
            metrics_version="network_speed_loss_v1",
            metrics_status="unavailable" if self._start is None else "complete" if complete and not errors else "partial",
            metrics_errors=errors,
            metrics_coverage=dict(network_complete=complete, network_valid_duration_s=self._network_valid,
                network_missing_duration_s=self._network_missing, network_unobserved_tail_s=tail,
                network_samples=self._network_samples, network_failed_intervals=self._network_failures,
                ego_valid_duration_s=self._ego.weight, ego_missing_duration_s=self._ego_missing,
                network_vehicle_time_s=self._network.weight, initial_fleet_observed=self._initial_count is not None,
                any_fleet_observed=self._fleet_observed,
                arrival_counters_complete=self._arrived is not None, observed_spawn_count_is_lower_bound=True),
            integration_method="Right-endpoint samples over actual observation intervals",
            free_flow_speed_mps=self.free_flow_speed_mps,
        )
