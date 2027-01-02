"""Record a selected OMNeT++ V2X backend beside per-run artifacts.

The backend catalog can be imported by the launcher without simulator packages.
Managed trials own a fresh native process for any backend. External mode verifies an
explicitly user-managed sidecar without taking ownership of its process.
"""
from __future__ import annotations

import json
import math
from collections import deque
from pathlib import Path
from threading import RLock
from typing import Mapping
from metsr.utils.dashboard.bridge_process import ManagedBridgeProcess, managed_bridge_requested


V2X_BACKENDS = {
    "abstract": "abstract_event_profile",
    "veins": "veins_80211p_phy_mac",
    "sim5g_uu": "simu5g_cellular_uu",
    "sim5g_pc5": "simu5g_lte_d2d_pc5",
}

# The C++ bridge dispatches by backend_implementation, not radio_mode. These
# labels match its link metadata (802.11p, 5g_nr_uu, cv2x_pc5); the abstract
# profile is explicitly marked analytical rather than claiming a real radio.
_BACKEND_METADATA = {
    "abstract": dict(label="Abstract OMNeT++ event model", sensor_type="abstract",
                     radio_mode="abstract", fidelity="analytical_queue_contention"),
    "veins": dict(label="Veins IEEE 802.11p / DSRC", sensor_type="dsrc",
                  radio_mode="802.11p", fidelity="packet_phy_mac"),
    "sim5g_uu": dict(label="Simu5G NR Uu", sensor_type="cv2x",
                     radio_mode="5g_nr_uu", fidelity="packet_nr_uu"),
    "sim5g_pc5": dict(label="Simu5G LTE D2D PC5", sensor_type="cv2x",
                      radio_mode="cv2x_pc5", fidelity="packet_lte_d2d_multicast"),
}


def _safe_json(value, depth=0):
    """Bound live payload excerpts; keep raw complete bridge results in JSONL."""
    if depth > 8:
        return "[nested payload omitted]"
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value if math.isfinite(value) else None
    if isinstance(value, str):
        return value if len(value) <= 4096 else value[:4096] + "[truncated]"
    if isinstance(value, Mapping):
        return {str(key): _safe_json(item, depth + 1) for key, item in list(value.items())[:100]}
    if isinstance(value, (list, tuple, deque)):
        return [_safe_json(item, depth + 1) for item in list(value)[:100]]
    return str(value)[:4096]


def _finite(value):
    return float(value) if (not isinstance(value, bool) and isinstance(value, (int, float))
                            and math.isfinite(value)) else None


def _percentile(values, fraction):
    if not values:
        return None
    values = sorted(values)
    position = (len(values) - 1) * fraction
    low, high = math.floor(position), math.ceil(position)
    return values[low] + (values[high] - values[low]) * (position - low)


def query_network_vehicles(client):
    """Read strict complete states in metres for physical radio propagation."""
    from metsr.utils.dashboard.fleet import query_network_records
    return query_network_records(client, transform_coords=True)


class V2XCollector:
    """Managed fresh processes or an explicit external connection; per-run logs.

    Managed backends start a fresh process per trial. External backends keep
    their clock advancing across runs, while each row includes run-local time.
    The explicit backend is authoritative: handshake and every tick must report
    its exact implementation.

    ``message_prefix`` namespaces generated IDs for the calling application;
    it does not change vehicle identities or the bridge's simulated clock.
    """

    def __init__(self, options, *, client=None, on_update=None, process_factory=None,
                 message_prefix="dashboard"):
        if not isinstance(message_prefix, str) or not message_prefix.strip():
            raise ValueError("message_prefix must be a nonempty string")
        self.message_prefix = message_prefix
        from metsr.clients.VeinsClient import VeinsClient, build_bsm_records, build_mobility_records
        self.options = dict(options)
        self.selector = self.options.setdefault("backend", "sim5g_pc5")
        if not isinstance(self.selector, str) or self.selector not in V2X_BACKENDS:
            raise ValueError(f"v2x.backend must be one of {tuple(V2X_BACKENDS)}")
        self.expected_backend = V2X_BACKENDS[self.selector]
        self.metadata = dict(_BACKEND_METADATA[self.selector])
        self.traffic_mode = self.options.setdefault("traffic_mode", "ego_neighbors")
        if not isinstance(self.traffic_mode, str) or self.traffic_mode not in {"ego_neighbors", "all_pairs"}:
            raise ValueError("v2x.traffic_mode must be ego_neighbors or all_pairs")
        self.options.setdefault("neighbor_count", 8)
        self.options.setdefault("radius_m", 300.0)
        self.options.setdefault("continuous", True)

        self.on_update = on_update
        self.on_command_update = None
        self.live_enabled = True
        self._command_lock = RLock()
        self._queued_commands = deque()
        self._command_acks = {}
        self._commands = deque(maxlen=20)

        # Each trial owns a new log and fresh display counters.
        self._stream = None
        self._path = None
        self._run_time_s = 0.0
        self._totals = {}
        self._events = deque(maxlen=100)
        self._latencies = deque(maxlen=10000)
        self._state, self._error, self._waiting_reason = "waiting", "", "Waiting for a simulation run"
        self._run = {}
        self._vehicles = []
        self._ego_bridge_id = None
        self._simulation_time_s = 0.0
        self.continuous = bool(self.options["continuous"])
        self._pair_cursor = 0
        self._live_counts = dict(pair_requests=0, received=0, dropped=0, pending=0)
        self._transmissions = 0
        self._transmissions_known = True

        # An external bridge keeps its clock and vehicle identities between trials.
        # start_run resets these fields only when it launches a fresh process.
        self._tick = 0
        self._network_time_s = 0.0
        self._clock_known = False
        self._bridge_ids = {}
        self._submitted_ids = set()
        self.backend = None

        managed = managed_bridge_requested(self.options, injected_client=client is not None)
        self._managed_process = (process_factory or ManagedBridgeProcess)(self.options) if managed else None
        self.client = client if managed else client or VeinsClient(
            host=options["host"], port=options["port"],
            connect_timeout=options["connect_timeout_s"], request_timeout=options["request_timeout_s"],
            auto_launch=False,
        )
        self.build_bsm_records, self.build_mobility_records = build_bsm_records, build_mobility_records

        try:
            if self._managed_process is not None:
                return  # A real owned process is launched only once the trial log path is known.
            self.client.connect()
            reported = self._reported_backend(getattr(self.client, "bridge_info", None))
            if reported is not None:
                self._verify_backend(reported, "handshake")
        except Exception:
            self.client.close()
            raise

    @staticmethod
    def _reported_backend(value):
        if not isinstance(value, Mapping):
            return None
        for block in (value, value.get("data")):
            if not isinstance(block, Mapping):
                continue
            for key in ("backend_implementation", "backendImplementation"):
                if block.get(key) is not None:
                    return block[key]
        return None

    def _verify_backend(self, reported, stage):
        self.backend = reported
        if reported != self.expected_backend:
            raise RuntimeError(
                f"Selected V2X backend {self.selector!r} requires {self.expected_backend!r}; "
                f"bridge {stage} reported {reported!r}. Start the matching sidecar or change "
                "v2x.backend to the running backend."
            )

    def start_run(self, path, spec):
        self.finish_run()
        self._path = Path(path).resolve()
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._stream = self._path.open("x", encoding="utf-8")
        self._run_time_s = 0.0
        self._run = dict(run=spec.run_number, round=spec.round_number, phase=spec.phase, seed=spec.seed)
        self._totals = dict(steps=0, messages_sent=0, packets_received=0)
        self._state, self._error, self._waiting_reason = "waiting", "", "Waiting for current vehicles"
        self._vehicles = []
        self._events.clear()
        self._latencies.clear()
        self._commands.clear()
        self._command_acks.clear()
        self._ego_bridge_id = None
        self._simulation_time_s = 0.0
        self.continuous = bool(self.options["continuous"])
        self._pair_cursor = 0
        self._live_counts = dict(pair_requests=0, received=0, dropped=0, pending=0)
        self._transmissions = 0
        self._transmissions_known = True
        if self._managed_process is not None:
            self._tick = 0
            self._network_time_s = 0.0
            self._clock_known = False
            self._bridge_ids.clear()
            self._submitted_ids.clear()
            self.backend = None
            try:
                self.client = self._managed_process.start(
                    self._path.with_name(self._path.stem + "_bridge"), seed=spec.seed)
                self._verify_backend(self._reported_backend(getattr(self.client, "bridge_info", None)), "handshake")
            except BaseException as exc:
                self._state, self._error = "error", str(exc)
                self._write(dict(type="error", **self._run, stage="bridge_start", error=str(exc),
                                 bridge_process=self._managed_process.metadata))
                self._managed_process.stop()
                self._notify()
                raise
        self._write(dict(type="run_start", **self._run,
                         network_state=self._network_state(), bridge_time_s=self._network_time_s,
                         bridge_process=self._process_summary(),
                         bridge_clock_source="sidecar" if self._clock_known else "batch_elapsed_fallback",
                         coordinate_system="projected_local_SUMO_metres",
                         selected_backend=self.selector, requested_backend_implementation=self.expected_backend,
                         **self.metadata,
                         options=self.options))
        self._notify()

    def finish_run(self):
        if self._stream is not None:
            try:
                with self._command_lock:
                    while self._queued_commands:
                        self._command_status(self._queued_commands.popleft(), "rejected",
                                             "Run ended before the command could be sent")
                if self._state != "error":
                    self._state = "finished"
                if self._managed_process is not None:
                    self._managed_process.stop()
                self._write(dict(type="run_end", **self.summary()))
            finally:
                self._stream.close()
                self._stream = None
                self._notify()

    def close(self):
        try:
            self.finish_run()
        finally:
            if self._managed_process is not None:
                self._managed_process.stop()
            elif self.client is not None:
                self.client.close()

    def _write(self, record):
        self._stream.write(json.dumps(record, default=str, allow_nan=False) + "\n")
        self._stream.flush()

    def _network_state(self):
        return "fresh_per_trial" if self._managed_process is not None else "continuous_across_runs"

    def _process_summary(self):
        return (dict(self._managed_process.metadata) if self._managed_process is not None else
                dict(mode="external", host=self.options.get("host"), port=self.options.get("port")))

    def _notify(self):
        if self.live_enabled and callable(self.on_update):
            self.on_update(self.snapshot())

    def set_live_enabled(self, enabled):
        """Visibility changes presentation only, never simulated traffic."""
        enabled = bool(enabled)
        if enabled == self.live_enabled:
            return
        self.live_enabled = enabled
        self._events.clear()
        if enabled:
            self._notify()

    def _counter_snapshot(self):
        """Final experiment counters need no live payload materialization."""
        counts = dict(self._live_counts)
        resolved = counts["received"] + counts["dropped"]
        known = self._transmissions_known and counts["pending"] == 0
        counts.update(
            physical_transmissions=(self._transmissions if known and self.selector != "abstract" else None),
            modeled_transmissions=(self._transmissions if known and self.selector == "abstract" else None),
            delivery_rate=counts["received"] / resolved if resolved else None,
            delivery_rate_basis="resolved_links",
            latency_p50_ms=_percentile(self._latencies, .5),
            latency_p95_ms=_percentile(self._latencies, .95),
            latency_window_count=len(self._latencies),
        )
        return counts

    def snapshot(self):
        """Bounded live state; payloads/RX originate only in this run's exchange."""
        counts = self._counter_snapshot()
        return _safe_json(dict(
            state=self._state, error=self._error, waiting_reason=self._waiting_reason,
            **self._run, selected_backend=self.selector, backend=self.backend,
            simulation_time_s=self._simulation_time_s, bridge_time_s=self._network_time_s,
            bridge_clock_source="sidecar" if self._clock_known else "batch_elapsed_fallback",
            continuous=self.continuous, traffic_mode=self.traffic_mode,
            radius_m=self.options["radius_m"], neighbor_count=self.options["neighbor_count"],
            ego_bridge_id=self._ego_bridge_id, vehicles=self._vehicles,
            events=list(self._events), counters=counts, commands=list(self._commands),
            path=None if self._path is None else str(self._path),
            log_path=None if self._path is None else str(self._path),
            coordinate_system="projected_local_SUMO_metres",
            transmission_counter_kind=("analytical_logical" if self.selector == "abstract"
                                       else "backend_tx_attempts"),
            payload_kind="BSM semantic payload", **self.metadata,
            network_state=self._network_state(), bridge_process=self._process_summary(),
        ))

    def summary(self):
        return dict(path=None if self._path is None else str(self._path), backend=self.backend,
                    selected_backend=self.selector, requested_backend_implementation=self.expected_backend,
                    **self.metadata,
                    network_state=self._network_state(), bridge_time_s=self._network_time_s,
                    bridge_process=self._process_summary(),
                    bridge_clock_source="sidecar" if self._clock_known else "batch_elapsed_fallback",
                    distinct_bridge_vehicles=len(self._submitted_ids),
                    counters=self._counter_snapshot(),
                    **self._totals)

    def _command_status(self, command, status, message):
        identity = command.get("command_id", "invalid")
        ack = self._command_acks.get(identity)
        if ack is None:
            ack = dict(command_id=identity, status=status, message=message)
            self._command_acks[identity] = ack
            self._commands.append(ack)
        else:
            ack.update(status=status, message=message)
        if self._stream is not None:
            self._write(dict(type="command", simulation_time_s=self._simulation_time_s,
                             **ack, command=_safe_json(command)))
        if callable(self.on_command_update):
            self.on_command_update(dict(**self._run, commands=[dict(item) for item in self._commands]))
        return dict(ack)

    def queue_command(self, command):
        """Queue controls for the worker tick; invalid/stale actions are harmless."""
        with self._command_lock:
            if not isinstance(command, Mapping):
                command = dict(command_id="invalid", action=None)
            else:
                command = dict(command)
            identity = command.get("command_id")
            if not isinstance(identity, str) or not identity or len(identity) > 128:
                command["command_id"] = "invalid:" + str(identity)[:100]
                error = "command_id must be a nonempty string of at most 128 characters"
            elif identity in self._command_acks:
                return dict(self._command_acks[identity])
            elif self._stream is None or self._state in {"finished", "error"}:
                error = "The selected run is no longer accepting commands"
            elif (isinstance(command.get("run"), bool) or not isinstance(command.get("run"), int)
                  or command.get("run") != self._run.get("run")):
                error = "Command belongs to a different or expired run"
            elif (not isinstance(command.get("action"), str)
                  or command.get("action") not in {"send_once", "set_continuous"}):
                error = "Unknown V2X command action"
            elif command["action"] == "set_continuous" and not isinstance(command.get("enabled"), bool):
                error = "enabled must be a boolean"
            elif command["action"] == "send_once" and any(
                    isinstance(command.get(key), bool) or not isinstance(command.get(key), int)
                    or command[key] <= 0 for key in ("sender_id", "receiver_id")):
                error = "Sender and receiver must be current integer bridge IDs"
            elif command["action"] == "send_once" and command["sender_id"] == command["receiver_id"]:
                error = "Sender and receiver must be different vehicles"
            elif len(self._queued_commands) >= 64:
                error = "V2X command queue is full; wait for the next simulation step"
            else:
                error = None
            if error:
                ack = self._command_status(command, "rejected", error)
            else:
                self._queued_commands.append(command)
                ack = self._command_status(command, "queued", "Waiting for the next V2X simulation step")
        self._notify()
        return ack

    def _select_vehicles(self, records, ego_vehicle_id):
        vehicles = []
        for record in records:
            if not isinstance(record, Mapping):
                continue
            mobility = self.build_mobility_records([record], sensor_type=self.metadata["sensor_type"])
            if not mobility:
                continue
            vehicle = mobility[0]
            vehicle["sensor_type"] = self.metadata["sensor_type"]
            if any(_finite(vehicle.get(key)) is None for key in ("x", "y")):
                raise RuntimeError(f"METS-R vehicle {vehicle['vehicle_id']} lacks finite V2X coordinates")
            vehicle["is_ego"] = (ego_vehicle_id is not None and bool(vehicle.get("private_veh"))
                                  and str(vehicle["vehicle_id"]) == str(ego_vehicle_id))
            vehicles.append(vehicle)
        ego = next((vehicle for vehicle in vehicles if vehicle["is_ego"]), None)
        identity = lambda item: (str(item["vehicle_id"]), bool(item.get("private_veh")))
        limit = int(self.options["max_vehicles"])
        if self.traffic_mode == "ego_neighbors":
            if ego is None:
                self._waiting_reason = "Waiting for the ego in the current METS-R network snapshot"
                return []
            distance = lambda item: math.hypot(item["x"] - ego["x"], item["y"] - ego["y"])
            neighbors = [item for item in vehicles if item is not ego
                         and distance(item) <= float(self.options["radius_m"])]
            neighbors.sort(key=lambda item: (distance(item), *identity(item)))
            vehicles = [ego] + neighbors[:max(0, min(limit - 1, int(self.options["neighbor_count"])))]
        else:
            vehicles.sort(key=lambda item: (not item["is_ego"], *identity(item)))
            vehicles = vehicles[:limit]
        for vehicle in vehicles:
            original_id = vehicle["vehicle_id"]
            key = (self._run["run"], bool(vehicle.get("private_veh")), str(original_id))
            vehicle.update(vehicle_id=self._bridge_ids.setdefault(key, len(self._bridge_ids) + 1),
                           metsr_vehicle_id=original_id)
        self._waiting_reason = "" if len(vehicles) >= 2 else "Waiting for another vehicle in the selected area"
        return vehicles

    def _pairs_and_commands(self, vehicles):
        by_id = {item["vehicle_id"]: item for item in vehicles}
        selected, used = [], set()
        maximum = int(self.options["max_messages"])
        with self._command_lock:
            deferred = deque()
            while self._queued_commands:
                command = self._queued_commands.popleft()
                if command.get("run") != self._run["run"]:
                    self._command_status(command, "rejected", "The command's run has ended")
                elif command["action"] == "set_continuous":
                    self.continuous = command["enabled"]
                    self._command_status(command, "applied", "Continuous BSM exchange "
                                         + ("enabled" if self.continuous else "disabled"))
                else:
                    pair = (command["sender_id"], command["receiver_id"])
                    if any(identity not in by_id for identity in pair):
                        self._command_status(command, "rejected", "Sender or receiver has left the current selection")
                    elif len(selected) >= maximum or pair in used:
                        deferred.append(command)
                    else:
                        selected.append((*pair, command))
                        used.add(pair)
            self._queued_commands = deferred
        if self.continuous and len(selected) < maximum:
            if self.traffic_mode == "ego_neighbors":
                ego = next((item["vehicle_id"] for item in vehicles if item["is_ego"]), None)
                neighbors = [identity for identity in by_id if identity != ego]
                pair_count = 2 * len(neighbors) if ego else 0

                def pair_at(index):
                    neighbor = neighbors[index // 2]
                    return (ego, neighbor) if index % 2 == 0 else (neighbor, ego)
            else:
                identities = list(by_id)
                pair_count = len(identities) * (len(identities) - 1)

                def pair_at(index):
                    sender_index, receiver_index = divmod(index, len(identities) - 1)
                    if receiver_index >= sender_index:
                        receiver_index += 1
                    return identities[sender_index], identities[receiver_index]
            if pair_count:
                start = self._pair_cursor % pair_count
                examined = 0
                while examined < pair_count and len(selected) < maximum:
                    pair = pair_at((start + examined) % pair_count)
                    examined += 1
                    if pair not in used:
                        selected.append((*pair, None))
                        used.add(pair)
                self._pair_cursor = (start + examined) % pair_count
        return selected

    def _make_messages(self, vehicles, simulation_time_s):
        bases = self.build_bsm_records(vehicles, tick=self._tick, sensor_type=self.metadata["sensor_type"])
        by_id = {item["vehicle_id"]: item for item in vehicles}
        base_by_id = {vehicle["vehicle_id"]: base for vehicle, base in zip(vehicles, bases)}
        messages, events = [], []
        for sender_id, receiver_id, command in self._pairs_and_commands(vehicles):
            message = dict(base_by_id[sender_id])
            message.update(message_id=f"{self.message_prefix}:{self._run['run']}:{self._tick}:{len(messages)}",
                           sender_id=sender_id, receiver_id=receiver_id, target_vehicle_id=receiver_id,
                           payload_bytes=300, radio_mode=self.metadata["radio_mode"],
                           sensor_type=self.metadata["sensor_type"], sensor_type_name=self.metadata["label"],
                           selected_backend=self.selector, backend_implementation=self.expected_backend,
                           fidelity=self.metadata["fidelity"])
            if self._clock_known:
                message.update(tx_time_s=self._network_time_s,
                               sec_mark=round(self._network_time_s * 1000) % 60000)
            else:
                message.pop("sec_mark", None)
            label = lambda identity: ("Ego" if by_id[identity]["is_ego"] else
                ("Private " if by_id[identity].get("private_veh") else "Public ")
                + str(by_id[identity]["metsr_vehicle_id"]))
            event = dict(id=message["message_id"], sender_id=sender_id, receiver_id=receiver_id,
                         status="pending",
                         simulation_time_s=simulation_time_s, tx_time_s=message.get("tx_time_s"),
                         rx_time_s=None, latency_ms=None, drop_reason=None,
                         transmission_id=None,
                         command_id=None if command is None else command["command_id"])
            if self.live_enabled:
                event.update(sender_label=label(sender_id), receiver_label=label(receiver_id),
                             payload=_safe_json(message), received_payload=None)
                self._events.append(event)
            messages.append(message)
            events.append(event)
            if command is not None:
                self._command_status(command, "sent", "One-shot BSM submitted to the selected backend")
        self._live_counts["pair_requests"] += len(events)
        self._live_counts["pending"] += len(events)
        return messages, events

    def _resolve_events(self, events, result):
        """Correlate one directed request per pair, without inventing RX evidence."""
        by_id = {event["id"]: event for event in events}
        by_pair = {(event["sender_id"], event["receiver_id"]): event for event in events}
        grouped = {event["id"]: dict(metrics=[], received=[]) for event in events}

        def identity(row, *keys):
            value = next((row.get(key) for key in keys if row.get(key) is not None), None)
            if isinstance(value, bool):
                return None
            try:
                return int(value) if str(int(value)) == str(value) else None
            except (TypeError, ValueError, OverflowError):
                return None

        def match(row):
            if not isinstance(row, Mapping):
                return None
            pair = (identity(row, "sender_id", "vehicle_id", "origin_vehicle_id"),
                    identity(row, "receiver_id", "target_vehicle_id", "rx_vehicle_id"))
            event = by_pair.get(pair)
            if event is None:
                return None
            references = [str(row[key]) for key in ("source_message_id", "message_id", "transmission_id")
                          if row.get(key) is not None]
            if not references:
                return event  # Older bridge rows expose only the unique directed link.
            for reference in references:
                if reference == event["id"] or reference == f"{event['id']}:rx:{pair[1]}":
                    return event
                source = by_id.get(reference)
                if source is not None and source["sender_id"] == pair[0]:
                    # Veins/PC5 can report one shared source/transmission for
                    # several receiver links. The directed pair disambiguates.
                    return event
            return None

        for field, group in (("link_metrics", "metrics"), ("received_bsms", "received")):
            for row in result.get(field) or []:
                event = match(row)
                if event is not None:
                    grouped[event["id"]][group].append(row)
        transmissions = {}
        for event in events:
            rows = grouped[event["id"]]
            received = next((row for row in rows["received"] if row.get("delivered") is not False), None)
            delivered = next((row for row in rows["metrics"] if row.get("delivered") is True), None)
            dropped = next((row for row in rows["metrics"] if row.get("delivered") is False
                            and not str(row.get("drop_reason", "")).lower().startswith("pending")
                            and row.get("status") != "pending"), None)
            evidence = received if received is not None else delivered if delivered is not None else dropped
            if evidence is not None:
                status = "delivered" if received is not None or delivered is not None else "dropped"
                event["status"] = status
                self._live_counts["pending"] -= 1
                self._live_counts["received" if status == "delivered" else "dropped"] += 1
                # Received semantic content is never reconstructed from TX.
                if received is not None and self.live_enabled:
                    event["received_payload"] = _safe_json(received)
                sources = [evidence] + rows["metrics"] + rows["received"]

                def field(*keys):
                    return next((row[key] for row in sources for key in keys if row.get(key) is not None), None)

                event["tx_time_s"] = _finite(field("tx_time_s", "bridge_tx_time_s", "application_tx_time_s"))
                event["rx_time_s"] = _finite(field("rx_time_s", "receive_time_s"))
                event["latency_ms"] = _finite(field("latency_ms"))
                if (event["latency_ms"] is None and event["tx_time_s"] is not None
                        and event["rx_time_s"] is not None and status == "delivered"):
                    event["latency_ms"] = max(0.0, (event["rx_time_s"] - event["tx_time_s"]) * 1000)
                event["transmission_id"] = field("transmission_id")
                event["drop_reason"] = None if status == "delivered" else field("drop_reason")
                if status == "delivered" and event["latency_ms"] is not None and event["latency_ms"] >= 0:
                    self._latencies.append(event["latency_ms"])
                if event["command_id"]:
                    self._command_status(dict(command_id=event["command_id"]), status,
                        "Backend confirmed delivery" if status == "delivered" else
                        "Backend reported drop" + (": " + str(event["drop_reason"]) if event["drop_reason"] else ""))
            # RX and per-link metrics often describe the same broadcast. Count
            # a backend TX attempt only once for each transport transmission ID.
            known = False
            for row in rows["metrics"]:
                count = _finite(row.get("physical_transmission_count"))
                if row.get("drop_reason") in {"veins_sender_app_missing", "simu5g_pc5_sender_app_missing",
                                              "simu5g_sender_app_missing"}:
                    count = 0.0
                if count is None or count < 0 or int(count) != count:
                    continue
                if count == 0:
                    known = True
                elif row.get("transmission_id") is not None:
                    known = True
                    key = str(row["transmission_id"])
                    transmissions[key] = max(transmissions.get(key, 0), int(count))
            if not known:
                self._transmissions_known = False
        self._transmissions += sum(transmissions.values())

    def sample(self, metsr_client, simulation_time_s, ego_vehicle_id=None, *, network_records=None):
        if self._stream is None or self._state in {"finished", "error"}:
            return
        duration = float(simulation_time_s) - self._run_time_s
        if duration <= 0:
            return
        messages, vehicles, events = [], [], []
        try:
            self._simulation_time_s = float(simulation_time_s)
            records = query_network_vehicles(metsr_client) if network_records is None else network_records
            vehicles = self._select_vehicles(records, ego_vehicle_id)
            self._vehicles = vehicles
            self._ego_bridge_id = next((item["vehicle_id"] for item in vehicles if item["is_ego"]), None)
            messages, events = self._make_messages(vehicles, float(simulation_time_s))
            # Live mode publishes all selected mobility even with continuous
            # transmission disabled, so selectable nodes keep moving on screen.
            self._state = "active" if len(self._vehicles) >= 2 else "waiting"
            # Publish once after the exchange resolves. Command acknowledgments
            # and exceptional exits retain their separate immediate updates.
            prospective_ids = self._submitted_ids | {vehicle["vehicle_id"] for vehicle in vehicles}
            if (self._managed_process is not None and self.selector.startswith("sim5g_")
                    and len(prospective_ids) > int(self.options.get("managed_num_vehicles", 64))):
                raise RuntimeError("Simu5G UE capacity exhausted: this trial would submit "
                    f"{len(prospective_ids)} distinct vehicle identities. Increase v2x.managed_num_vehicles "
                    "to cover all distinct selected vehicles within one trial. max_vehicles limits "
                    "each exchange, not lifetime radio allocations. Managed mode restarts the bridge "
                    "automatically between trials; no existing UE radio state will be reused.")
            self._submitted_ids.update(vehicle["vehicle_id"] for vehicle in vehicles)
            result = self.client.sync_tick(tick=self._tick, vehicles=vehicles,
                                          bsm_messages=messages, attacks=[], duration_s=duration)
            reported = self._reported_backend(result)
            self._write(dict(type="tick", **self._run, simulation_time_s=float(simulation_time_s),
                             bridge_tick=self._tick, bridge_time_s=self._network_time_s,
                             bridge_clock_source="sidecar" if self._clock_known else "batch_elapsed_fallback",
                             actual_tick_start_time_s=result.get("tick_start_time_s"),
                             actual_tick_end_time_s=result.get("tick_end_time_s"),
                             selected_backend=self.selector,
                             requested_backend_implementation=self.expected_backend,
                             duration_s=duration, vehicles=vehicles, transmitted_bsms=messages,
                             result=result))
            self._verify_backend(reported, "tick result")
            self._resolve_events(events, result)
            actual_start = result.get("tick_start_time_s")
            if ((self._managed_process is not None or self.selector != "abstract")
                    and self._tick == 0 and isinstance(actual_start, (int, float))
                    and math.isfinite(actual_start) and actual_start > 1e-6):
                remedy = ("The managed launcher must create a fresh foreground bridge for each trial; "
                          "check managed_command and the saved native log."
                          if self._managed_process is not None else
                          "Restart it before starting a new batch so existing node identities "
                          "and radio state are not reused for different vehicles.")
                raise RuntimeError(f"{self.metadata['label']} sidecar already advanced to "
                                   f"{actual_start:g} s. {remedy}")
            if self.selector.startswith("sim5g_") and any(isinstance(metric, Mapping)
                   and metric.get("drop_reason") == "simu5g_vehicle_capacity_exhausted"
                   for metric in result.get("link_metrics", [])):
                scope = "trial" if self._managed_process is not None else "batch"
                remedy = ("Increase v2x.managed_num_vehicles to cover all distinct selected vehicles "
                          "within one trial. Managed mode restarts the bridge automatically between trials."
                          if self._managed_process is not None else
                          "Restart the external sidecar with METSR_SIMU5G_NUM_VEHICLES sized for "
                          "all distinct vehicles across every trial in the batch.")
                raise RuntimeError("Simu5G UE capacity exhausted after " + str(len(self._submitted_ids))
                    + f" distinct vehicle identities in this {scope}. max_vehicles limits each exchange, "
                    "but the sidecar reserves each UE for its lifetime. " + remedy
                    + " No UE radio state will be silently reused.")
            self._tick += 1
            actual_end = _finite(result.get("tick_end_time_s"))
            if actual_end is not None:
                self._network_time_s = actual_end
                self._clock_known = True
            else:
                self._network_time_s += duration
            self._run_time_s = float(simulation_time_s)
            self._totals["steps"] += 1
            self._totals["messages_sent"] += len(messages)
            self._totals["packets_received"] += len(result.get("received_bsms") or [])
            self._notify()
        except Exception as exc:
            self._state, self._error = "error", str(exc)
            for event in events:
                if event.get("command_id") and event["status"] == "pending":
                    self._command_status(dict(command_id=event["command_id"]), "error",
                                         "Network exchange failed; no delivery confirmation")
            self._write(dict(type="error", simulation_time_s=float(simulation_time_s), error=str(exc),
                             vehicles=vehicles, transmitted_bsms=messages))
            self._notify()
            raise RuntimeError(f"V2X collection failed: {exc}") from exc
