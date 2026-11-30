"""Strict full-network measurements for live congestion charts.

No CARLA-only fallback is used: an incomplete METS-R response produces a gap.
Arrival counters count completed private EV/GV trips, not requested spawns or
vehicles disappearing during a CARLA/METS-R ownership transfer.
Departures are explicitly observed unique private vehicle entries, a lower
bound because the server does not expose cumulative actual departure counters.
"""
from __future__ import annotations

from collections import deque
import csv
import math
from pathlib import Path


def _response(value, label, *, data=False):
    if (not isinstance(value, dict) or value.get("status") == "error"
            or value.get("messageType") == "error"):
        raise ValueError(f"{label} query failed")
    if data and not isinstance(value.get("data"), list):
        raise ValueError(f"{label} query did not return records")
    return value


def _nonnegative(value, label, *, integer=False):
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or value < 0
            or (integer and int(value) != value)):
        raise ValueError(f"Missing or invalid {label}")
    return int(value) if integer else float(value)


class NetworkMetricsSampler:
    """Sample on the runner's chart cadence; use a new instance for each trial.

    ``sample(client, 0)`` establishes pre-trial arrival counters. Subsequent
    values subtract that baseline. Speeds are an arithmetic mean across every
    currently on-road public/private vehicle, including external co-sim actors,
    followed by an exponential smoother with a five-second time constant.
    """

    def __init__(self, smoothing_window_s=5.0, max_live_samples=1800):
        self.smoothing_window_s = _nonnegative(smoothing_window_s, "smoothing window")
        if not self.smoothing_window_s:
            raise ValueError("smoothing window must be positive")
        self._live = deque(maxlen=max_live_samples)
        self._all = []
        self._zone_ids = None
        self._arrival_baseline = None
        self._previous_arrivals = None
        self._arrival_reset = False
        self._smoothed = None
        self._last_speed_time = None
        self.errors = {}
        self._paused = False
        self._initially_paused = False
        self._monitoring_gaps = []
        self.arrival_baseline_time_s = None
        self.departure_baseline_time_s = None
        self._observed_private = None
        self._departed = 0
        self._departure_error = None

    def observe_departures(self, network_snapshot, time_s, *, network_error=None,
                          baseline_allowed=False):
        """Reuse full-fleet observations without issuing additional queries.

        First-seen private IDs absent from the baseline count once, including
        native co-sim actors. Public IDs and ownership handoffs do not count.
        Reused IDs and trips between observations cannot be distinguished.
        """
        time_s = _nonnegative(time_s, "simulation time")
        try:
            if network_error is not None:
                raise ValueError(network_error)
            if network_snapshot is None:
                raise ValueError("Complete network observation unavailable")
            private = {str(identity) for (is_private, identity) in network_snapshot["vehicles"]
                       if is_private}
            if self._observed_private is None:
                if time_s != 0 and not (baseline_allowed or self._initially_paused):
                    raise ValueError("Trial-start departure baseline unavailable")
                self._observed_private = private
                self.departure_baseline_time_s = time_s
            else:
                self._departed += len(private - self._observed_private)
                self._observed_private.update(private)
            self._departure_error = None
            return self._departed
        except Exception as exc:
            self._departure_error = str(exc)
            return None

    def pause(self, time_s):
        """Mark a chart gap without querying METS-R or advancing its smoother."""
        if self._paused:
            return
        time_s = _nonnegative(time_s, "simulation time")
        self._paused = True
        self._initially_paused = self._initially_paused or (not self._all and time_s == 0)
        self._monitoring_gaps.append(dict(start_time_s=time_s, end_time_s=None))
        self._smoothed = self._last_speed_time = None
        row = dict(time_s=time_s, arrived_vehicles=None, departed_vehicles=None,
                   mean_speed_mps=None, smoothed_speed_mps=None,
                   ego_speed_mps=None, vehicle_count=None)
        self._all.append(row)
        self._live.append(row)
        self.errors = dict(monitoring="Network traffic panel closed; chart sampling paused")

    @staticmethod
    def _network_speed(client):
        fleet = _response(client.query_on_road_vehicles(), "on-road vehicles")
        groups = {True: {}, False: {}}
        fleet_records = [fleet]
        if "data" in fleet:
            if not isinstance(fleet["data"], list):
                raise ValueError("Invalid full-network vehicle index")
            fleet_records.extend(fleet["data"])
        elif not any(key in fleet for key in ("privateVehicleIds", "publicVehicleIds")):
            raise ValueError("Missing full-network vehicle index")
        for record in fleet_records:
            _response(record, "on-road vehicle index")
            for private, key in ((True, "privateVehicleIds"), (False, "publicVehicleIds")):
                ids = record.get(key, [])
                if not isinstance(ids, list):
                    raise ValueError(f"Invalid {key}")
                groups[private].update((str(value), value) for value in ids)
        cosim = _response(client.query_cosim_vehicle(), "co-sim vehicles", data=True)
        for record in cosim["data"]:
            _response(record, "co-sim vehicle")
            if record.get("vehicleId") is None or not isinstance(record.get("isPrivate"), bool):
                raise ValueError("Incomplete co-sim ownership record")
            groups[record["isPrivate"]][str(record["vehicleId"])] = record["vehicleId"]
        speeds = []
        for private, indexed_ids in groups.items():
            ids = sorted(indexed_ids)
            for start in range(0, len(ids), 1000):
                batch = ids[start:start + 1000]
                response = _response(client.query_vehicle(
                    id=[indexed_ids[key] for key in batch], private_veh=private,
                    transform_coords=False), "vehicle states", data=True)
                received = {}
                for record in response["data"]:
                    _response(record, "vehicle state")
                    identity = str(record.get("vehicleId"))
                    if identity in received or identity not in batch:
                        raise ValueError("Unexpected or duplicate vehicle in network sample")
                    received[identity] = _nonnegative(record.get("speed"), "vehicle speed")
                if set(received) != set(batch):
                    raise ValueError("Incomplete vehicle states; network speed unavailable")
                speeds.extend(received.values())
        return ((sum(speeds) / len(speeds) if speeds else None), len(speeds),
                {"vehicles": {(private, identity): None
                              for private, ids in groups.items() for identity in ids}})

    def _arrivals(self, client, *, baseline_allowed=False):
        if self._arrival_reset:
            raise ValueError("METS-R arrival counters reset during the trial")
        if self._arrival_baseline is None and not baseline_allowed:
            raise ValueError("Trial-start arrival baseline unavailable; completed trips cannot be inferred")
        if self._zone_ids is None:
            response = _response(client.query_zone(), "zone index")
            ids = response.get("zoneIds")
            if not isinstance(ids, list) or not ids:
                raise ValueError("No METS-R zone arrival counters are available")
            self._zone_ids = list(dict.fromkeys(ids))
        total = 0
        for start in range(0, len(self._zone_ids), 1000):
            batch = self._zone_ids[start:start + 1000]
            response = _response(client.query_zone(id=batch), "zone arrivals", data=True)
            received = set()
            for record in response["data"]:
                _response(record, "zone arrivals")
                identity = record.get("zoneId")
                if identity not in batch or identity in received:
                    raise ValueError("Unexpected or duplicate zone arrival record")
                received.add(identity)
                total += _nonnegative(record.get("arrivedPrivateEV"), "arrivedPrivateEV counter", integer=True)
                total += _nonnegative(record.get("arrivedPrivateGV"), "arrivedPrivateGV counter", integer=True)
            if received != set(batch):
                raise ValueError("Incomplete zone arrival counters")
        if self._arrival_baseline is None:
            self._arrival_baseline = total
        if self._previous_arrivals is not None and total < self._previous_arrivals:
            self._arrival_reset = True
            raise ValueError("METS-R arrival counters reset during the trial")
        self._previous_arrivals = total
        return total - self._arrival_baseline

    def sample(self, client, time_s, *, network_snapshot=None, network_error=None,
               ego_speed_mps=None):
        time_s = _nonnegative(time_s, "simulation time")
        if self._paused:
            self._paused = False
            self._monitoring_gaps[-1]["end_time_s"] = time_s
            # A second null endpoint prevents charts joining across the gap.
            gap = dict(time_s=time_s, arrived_vehicles=None, departed_vehicles=None,
                       mean_speed_mps=None, smoothed_speed_mps=None,
                       ego_speed_mps=None, vehicle_count=None)
            self._all.append(gap)
            self._live.append(gap)
            resume = True
        else:
            resume = False
        if not resume and self._all and time_s <= self._all[-1]["time_s"]:
            return dict(self._all[-1])
        row = dict(time_s=time_s, arrived_vehicles=None, departed_vehicles=None,
                   mean_speed_mps=None, smoothed_speed_mps=None,
                   ego_speed_mps=None, vehicle_count=None)
        self.errors = {}
        departure_baseline_allowed = time_s == 0 or self._initially_paused
        try:
            if ego_speed_mps is not None:
                row["ego_speed_mps"] = _nonnegative(ego_speed_mps, "ego speed")
        except ValueError as exc:
            self.errors["ego_speed"] = str(exc)
        try:
            row["arrived_vehicles"] = self._arrivals(
                client, baseline_allowed=time_s == 0 or self._initially_paused)
            if self.arrival_baseline_time_s is None:
                self.arrival_baseline_time_s = time_s
            self._initially_paused = False
        except Exception as exc:
            self.errors["arrivals"] = str(exc)
        try:
            # Reuse the formal trial sample at this exact simulation time;
            # chart visibility must not trigger a duplicate full-fleet query.
            if network_error is not None:
                raise ValueError(network_error)
            if network_snapshot is None:
                mean, count, departure_snapshot = self._network_speed(client)
            else:
                speeds = list(network_snapshot["vehicles"].values())
                count = len(speeds)
                mean = sum(speeds) / count if count else None
                departure_snapshot = network_snapshot
            row["departed_vehicles"] = self.observe_departures(
                departure_snapshot, time_s, baseline_allowed=departure_baseline_allowed)
            if self._departure_error is not None:
                self.errors["departures"] = self._departure_error
            row.update(mean_speed_mps=mean, vehicle_count=count)
            if mean is not None:
                if self._smoothed is None:
                    self._smoothed = mean
                else:
                    alpha = -math.expm1(-(time_s - self._last_speed_time) / self.smoothing_window_s)
                    self._smoothed += alpha * (mean - self._smoothed)
                self._last_speed_time = time_s
                row["smoothed_speed_mps"] = self._smoothed
            else:
                self._smoothed = self._last_speed_time = None
        except Exception as exc:
            self.errors["speed"] = str(exc)
            self.observe_departures(None, time_s, network_error=str(exc))
            self.errors["departures"] = str(exc)
        self._all.append(row)
        self._live.append(row)
        return dict(row)

    def snapshot(self):
        return dict(
            scope="METS-R full network",
            arrival_scope="Completed private EV/GV trips summed over every zone",
            arrival_baseline_time_s=self.arrival_baseline_time_s,
            departure_baseline_time_s=self.departure_baseline_time_s,
            departure_scope=("Observed unique private EV/GV vehicles first seen on-road after the baseline; "
                             "existing vehicles excluded. Lower bound: brief trips between observations, "
                             "reused vehicle IDs, and collapsed-panel intervals can miss departures"),
            departure_measure="observed_unique_private_vehicle_entries",
            arrival_baseline_label=("Trial start" if self.arrival_baseline_time_s == 0 else
                f"Monitoring began at {self.arrival_baseline_time_s:g} s; earlier arrivals excluded"
                if self.arrival_baseline_time_s is not None else "Arrival baseline unavailable"),
            monitoring_paused=self._paused,
            monitoring_gaps=[dict(gap) for gap in self._monitoring_gaps[-100:]],
            smoothing="Exponential moving average",
            smoothing_window_s=self.smoothing_window_s,
            ego_speed_scope="Current CARLA ego speed; unsmoothed",
            samples=[dict(row) for row in self._live], errors=dict(self.errors),
        )

    def write_csv(self, path):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=["time_s", "arrived_vehicles", "departed_vehicles",
                                                      "mean_speed_mps", "smoothed_speed_mps",
                                                      "ego_speed_mps", "vehicle_count"])
            writer.writeheader()
            writer.writerows(self._all)
        return path
