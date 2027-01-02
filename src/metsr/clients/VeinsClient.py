"""Client-side bridge for coupling METS-R with an OMNeT++/VEINS sidecar.

The bridge intentionally uses a small JSON-lines protocol.  METS-R remains the
mobility/control authority; OMNeT++/VEINS receives vehicle states and intended
BSMs, then returns the packets that were actually delivered by the network
simulation.
"""

import atexit
import json
import math
import os
import signal
import socket
import subprocess
import time
import warnings
from collections.abc import Mapping, Sequence

from metsr.clients.J2735Codec import (
    annotate_decoded_j2735_messages,
    create_j2735_codec,
    encode_j2735_messages,
)
from metsr.utils.configuration import config_value


PROTOCOL_NAME = "metsr-veins-jsonl"
PROTOCOL_VERSION = 1


class VeinsConnectionError(RuntimeError):
    """Raised when the VEINS sidecar process cannot be reached."""


class VeinsProtocolError(RuntimeError):
    """Raised when the VEINS sidecar returns a malformed response."""


def _clean_record(record):
    return {key: value for key, value in record.items() if value is not None}


def _first_present(record, *keys, default=None):
    for key in keys:
        value = record.get(key)
        if value is not None:
            return value
    return default


def build_mobility_records(vehicle_records, private_veh=False, sensor_type=None):
    """Convert canonical or normalized vehicle states to bridge mobility records.

    Records without ``vehicleId`` or ``vehicle_id`` are skipped with a warning.
    """
    if vehicle_records is None:
        vehicles = []
    elif isinstance(vehicle_records, (list, tuple)):
        vehicles = list(vehicle_records)
    else:
        vehicles = [vehicle_records]
    if isinstance(private_veh, Sequence) and not isinstance(private_veh, (str, bytes, bytearray)):
        private_flags = list(private_veh)
    else:
        private_flags = [private_veh] * len(vehicles)

    records = []
    unnamed = 0
    for index, vehicle in enumerate(vehicles):
        if not isinstance(vehicle, Mapping):
            continue
        private_flag = private_flags[index] if index < len(private_flags) else False
        vehicle_id = _first_present(
            vehicle, "vehicleId", "vehicle_id"
        )
        if vehicle_id is None:
            unnamed += 1
            continue
        records.append(
            _clean_record(
                {
                    "vehicle_id": vehicle_id,
                    "private_veh": bool(
                        _first_present(
                            vehicle,
                            "isPrivate",
                            "private_veh",
                            default=private_flag,
                        )
                    ),
                    "vehicle_type": _first_present(
                        vehicle, "vehicleClass", "vehicle_type"
                    ),
                    "x": vehicle.get("x"),
                    "y": vehicle.get("y"),
                    "z": vehicle.get("z", 0.0),
                    "speed_mps": _first_present(vehicle, "speed", "speed_mps"),
                    "heading_deg": _first_present(
                        vehicle, "bearing", "heading_deg"
                    ),
                    "acceleration_mps2": _first_present(
                        vehicle, "acceleration", "acceleration_mps2"
                    ),
                    "road_id": _first_present(
                        vehicle, "segmentId", "road_id"
                    ),
                    "lane_id": _first_present(
                        vehicle, "laneIndex", "lane_id"
                    ),
                    "sensor_type": _first_present(
                        vehicle, "sensor_type", default=sensor_type
                    ),
                    "state": vehicle.get("state"),
                }
            )
        )
    if unnamed:
        warnings.warn(
            f"Skipped {unnamed} of {len(vehicles)} vehicle records without 'vehicleId' or "
            "'vehicle_id'. The bridge cannot deliver messages to or from these vehicles.",
            stacklevel=2,
        )
    return records


def build_bsm_records(vehicle_records, tick=None, private_veh=False, sensor_type=None):
    """Build SAE J2735-aligned BSM semantic records from METS-R vehicle states."""
    mobility_records = build_mobility_records(
        vehicle_records,
        private_veh=private_veh,
        sensor_type=sensor_type,
    )
    sec_mark = None if tick is None else int(tick) % 60000
    msg_count = None if tick is None else int(tick) % 128

    records = []
    for vehicle in mobility_records:
        records.append(
            _clean_record(
                {
                    "tick": tick,
                    "vehicle_id": vehicle.get("vehicle_id"),
                    "vid": vehicle.get("vehicle_id"),
                    "private_veh": vehicle.get("private_veh"),
                    "message_name": "BasicSafetyMessage",
                    "message_standard": "SAE J2735-aligned",
                    "message_count": msg_count,
                    "sec_mark": sec_mark,
                    "x": vehicle.get("x"),
                    "y": vehicle.get("y"),
                    "z": vehicle.get("z"),
                    "speed_mps": vehicle.get("speed_mps"),
                    "speed": vehicle.get("speed_mps"),
                    "heading_deg": vehicle.get("heading_deg"),
                    "heading": vehicle.get("heading_deg"),
                    "acceleration_mps2": vehicle.get("acceleration_mps2"),
                    "road_id": vehicle.get("road_id"),
                    "lane_id": vehicle.get("lane_id"),
                    "sensor_type": vehicle.get("sensor_type"),
                }
            )
        )
    return records


class VeinsClient:
    """TCP JSON-lines client for an OMNeT++/VEINS network sidecar."""

    def __init__(
        self,
        config=None,
        host=None,
        port=None,
        command=None,
        cwd=None,
        auto_launch=None,
        connect_timeout=None,
        request_timeout=None,
        retry_interval=None,
        verbose=None,
        j2735_codec=None,
        j2735_schema_files=None,
        j2735_type_name=None,
        j2735_schema_revision=None,
        j2735_value_builder=None,
        decode_j2735=None,
    ):
        self.config = config
        self.host = host or config_value(config, "veins_host", "127.0.0.1")
        self.port = int(port or config_value(config, "veins_port", 9099))
        self.command = command or config_value(config, "veins_command")
        self.cwd = cwd or config_value(config, "veins_cwd")
        self.auto_launch = (
            bool(config_value(config, "veins_auto_launch", False))
            if auto_launch is None
            else bool(auto_launch)
        )
        self.connect_timeout = float(
            connect_timeout
            if connect_timeout is not None
            else config_value(config, "veins_connect_timeout", 20)
        )
        self.request_timeout = float(
            request_timeout
            if request_timeout is not None
            else config_value(config, "veins_request_timeout", 10)
        )
        self.retry_interval = float(
            retry_interval
            if retry_interval is not None
            else config_value(config, "veins_retry_interval", 0.25)
        )
        self.verbose = bool(
            config_value(config, "verbose", False) if verbose is None else verbose
        )

        if hasattr(j2735_codec, "encode_message"):
            self.j2735_codec = j2735_codec
        else:
            self.j2735_codec = create_j2735_codec(
                config=config,
                mode=j2735_codec,
                schema_files=j2735_schema_files,
                type_name=j2735_type_name,
                schema_revision=j2735_schema_revision,
                value_builder=j2735_value_builder,
            )
        describe_codec = getattr(self.j2735_codec, "describe", None)
        self.j2735_codec_info = (
            describe_codec()
            if callable(describe_codec)
            else {
                "requested": "custom",
                "active": type(self.j2735_codec).__name__,
                "status": "configured",
            }
        )
        self.decode_j2735 = (
            bool(config_value(config, "veins_j2735_decode_received", True))
            if decode_j2735 is None
            else bool(decode_j2735)
        )

        # A failed exchange can drop the socket while the sidecar keeps running.
        self.process = None
        self._process_group = None
        self.socket = None
        self.reader = None
        self.request_id = 0
        self.bridge_info = {}

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()

    @property
    def connected(self):
        return self.socket is not None

    def launch(self):
        """Launch the configured OMNeT++ sidecar command."""
        if not self.command:
            raise VeinsConnectionError(
                "No veins_command was configured for launching the VEINS sidecar."
            )
        if self.process is not None and self.process.poll() is None:
            return self.process

        cwd = os.path.abspath(self.cwd) if self.cwd else None
        shell = isinstance(self.command, str)
        # A shell command can leave OMNeT++ as a child of the shell. Give both
        # their own process group so that close() stops the sidecar as well.
        self.process = subprocess.Popen(
            self.command, cwd=cwd, shell=shell, start_new_session=os.name == "posix"
        )
        self._process_group = self.process.pid
        atexit.register(self.close)
        return self.process

    def connect(self):
        """Connect to the VEINS bridge, optionally launching it first."""
        if self.connected:
            return
        if self.auto_launch:
            self.launch()

        deadline = time.time() + self.connect_timeout
        last_error = None
        while time.time() <= deadline:
            try:
                sock = socket.create_connection(
                    (self.host, self.port),
                    timeout=min(max(self.retry_interval, 1.0), self.connect_timeout),
                )
                if sock.getsockname() == sock.getpeername():
                    # While no sidecar listens, the system can pick the same
                    # local port. The socket then talks to itself.
                    sock.close()
                    raise ConnectionRefusedError("The VEINS sidecar is not listening yet")
                sock.settimeout(self.request_timeout)
                self.socket = sock
                self.reader = sock.makefile("r", encoding="utf-8", newline="\n")
                self.bridge_info = self.hello()
                return
            except (OSError, VeinsConnectionError) as exc:
                # A sidecar that is still starting can also accept the socket
                # and drop it before it answers the handshake.
                last_error = exc
                self.close(close_process=False)
                time.sleep(self.retry_interval)
            except VeinsProtocolError:
                self.close(close_process=False)
                raise

        raise VeinsConnectionError(
            f"Could not connect to VEINS sidecar at {self.host}:{self.port}"
        ) from last_error

    def close(self, close_process=True):
        """Release the connection and optionally stop the local sidecar."""
        if self.reader is not None:
            try:
                self.reader.close()
            except OSError:
                pass
            self.reader = None
        if self.socket is not None:
            try:
                self.socket.close()
            except OSError:
                pass
            self.socket = None
        if close_process and self.process is not None:
            atexit.unregister(self.close)
            try:
                if self._process_group is None:
                    self.process.terminate()
                elif os.name == "posix":
                    os.killpg(self._process_group, signal.SIGTERM)
                elif self.process.poll() is None:
                    subprocess.run(
                        ["taskkill", "/PID", str(self._process_group), "/T", "/F"],
                        capture_output=True, check=False,
                    )
            except OSError:
                pass
            self.process = self._process_group = None

    def hello(self):
        return self.request(
            "hello",
            protocol=PROTOCOL_NAME,
            version=PROTOCOL_VERSION,
            payload_codec=self.j2735_codec_info,
        )

    def ping(self):
        return self.request("ping")

    def reset(self, **fields):
        """Request a sidecar reset.

        Current packet-level OMNeT++ backends reject this request because
        rewinding simulation time without reconstructing every PHY/MAC/RLC
        module would preserve hidden radio state. Restart the sidecar for a
        clean experiment.
        """
        return self.request("reset", **fields)

    def update_mobility(self, tick, vehicles):
        return self.request(
            "update_mobility",
            tick=int(tick),
            vehicles=list(vehicles or []),
        )

    def inject_bsm(self, tick, messages):
        return self.request(
            "inject_bsm",
            tick=int(tick),
            messages=encode_j2735_messages(self.j2735_codec, messages),
        )

    def inject_attacks(self, tick, attacks):
        return self.request(
            "inject_attacks",
            tick=int(tick),
            attacks=list(attacks or []),
        )

    def step_network(self, tick, duration_s=None):
        message = {"tick": int(tick)}
        if duration_s is not None:
            message["duration_s"] = float(duration_s)
        return self.request("step_network", **message)

    def sync_tick(
        self,
        tick,
        vehicles,
        bsm_messages=None,
        attacks=None,
        duration_s=None,
    ):
        """Advance the network sidecar for one METS-R tick."""
        message = {
            "tick": int(tick),
            "vehicles": list(vehicles or []),
            "bsm_messages": encode_j2735_messages(
                self.j2735_codec, bsm_messages
            ),
        }
        if attacks:
            message["attacks"] = list(attacks)
        if duration_s is not None:
            message["duration_s"] = float(duration_s)

        response = self.request("sync_tick", **message)
        data = response.get("data", response)
        received_bsms = data.get("received_bsms", data.get("rx_bsms", []))
        if self.decode_j2735:
            received_bsms = annotate_decoded_j2735_messages(
                self.j2735_codec, received_bsms
            )
        return {
            "received_bsms": received_bsms,
            "link_metrics": data.get("link_metrics", data.get("metrics", [])),
            "attack_events": data.get("attack_events", []),
            "duration_s": data.get("duration_s", duration_s),
            "tick_start_time_s": data.get("tick_start_time_s"),
            "tick_end_time_s": data.get("tick_end_time_s"),
            "bridge_backend": data.get(
                "bridge_backend", response.get("bridge_backend")
            ),
            "backend_implementation": data.get(
                "backend_implementation", response.get("backend_implementation")
            ),
            "bridge_model": data.get("bridge_model", response.get("bridge_model")),
            "network_model": data.get("network_model", response.get("network_model")),
            "radio_access": data.get("radio_access", response.get("radio_access")),
            "backend_note": data.get("backend_note", response.get("backend_note")),
            "raw": response,
        }

    def request(self, message_type, **fields):
        """Send one JSON-line request and validate its matching sidecar response."""
        self.connect()
        self.request_id += 1
        message = {
            "type": message_type,
            "request_id": self.request_id,
            **fields,
        }
        if self.verbose:
            print("VEINS SENT:", message)
        raw = json.dumps(message, separators=(",", ":")) + "\n"
        try:
            self.socket.sendall(raw.encode("utf-8"))
        except OSError as exc:
            self.close(close_process=False)
            raise self._transport_error("request write failed", message) from exc

        try:
            line = self.reader.readline()
        except OSError as exc:
            self.close(close_process=False)
            raise self._transport_error("response read failed", message) from exc
        if not line:
            self.close(close_process=False)
            raise self._transport_error("closed the connection before replying", message)
        try:
            response = json.loads(line)
        except json.JSONDecodeError as exc:
            raise VeinsProtocolError(
                f"VEINS sidecar returned invalid JSON: {line!r}"
            ) from exc
        if self.verbose:
            print("VEINS RECEIVED:", response)
        if not isinstance(response, Mapping):
            raise VeinsProtocolError("VEINS sidecar response must be a JSON object.")
        request_id = response.get("request_id")
        if request_id is not None and request_id != message.get("request_id"):
            raise VeinsProtocolError(
                f"VEINS sidecar returned request_id={request_id}, "
                f"expected {message.get('request_id')}."
            )
        status = response.get("status", "ok")
        if status not in ("ok", "OK", "success"):
            detail = response.get("message", response.get("error", response))
            raise VeinsProtocolError(f"Veins bridge rejected request: {detail}")
        return response

    def _transport_error(self, failure, request):
        """Identify the failed exchange without dumping BSMs or guessing a crash cause."""
        def brief(value):
            return " ".join(str(value).split())[:160]

        backend = None
        if isinstance(self.bridge_info, Mapping):
            for block in (self.bridge_info, self.bridge_info.get("data")):
                if isinstance(block, Mapping):
                    backend = _first_present(block, "backend_implementation", "backendImplementation",
                                             "bridge_backend")
                    if backend is not None:
                        break
        context = [f"endpoint={brief(self.host)}:{self.port}",
                   f"backend={brief(backend) if backend is not None else 'unknown (handshake incomplete)'}",
                   f"request={brief(request.get('type'))}",
                   f"request_id={brief(request.get('request_id'))}"]
        if request.get("tick") is not None:
            context.append(f"tick={brief(request['tick'])}")
        if request.get("type") == "sync_tick":
            vehicles = request.get("vehicles")
            messages = request.get("bsm_messages")
            if isinstance(vehicles, (list, tuple)):
                context.append(f"vehicles={len(vehicles)}")
                ranges = {}
                for vehicle in vehicles:
                    if not isinstance(vehicle, Mapping):
                        continue
                    for axis in ("x", "y", "z"):
                        value = vehicle.get(axis)
                        if isinstance(value, bool) or not isinstance(value, (int, float)):
                            continue
                        try:
                            value = float(value)
                        except (OverflowError, ValueError):
                            continue
                        if math.isfinite(value):
                            low, high = ranges.get(axis, (value, value))
                            ranges[axis] = (min(low, value), max(high, value))
                if ranges:
                    context.append("coordinate_ranges_m=" + ", ".join(
                        f"{axis}=[{low:g}, {high:g}]" for axis, (low, high) in ranges.items()))
            if isinstance(messages, (list, tuple)):
                context.append(f"bsm_messages={len(messages)}")
            if request.get("duration_s") is not None:
                context.append(f"duration_s={brief(request['duration_s'])}")
        return VeinsConnectionError(
            f"V2X sidecar {failure}. " + "; ".join(context) + ". "
            "Check the OMNeT++ sidecar terminal/log for the error at this request, "
            "including any mobility constraint-area or channel-model distance error. The socket failure alone "
            "does not identify the sidecar's cause."
        )


def create_v2x_client(config=None, **overrides):
    """Create the real OMNeT++/VEINS bridge client."""
    return VeinsClient(config=config, **overrides)
