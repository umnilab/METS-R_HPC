"""Vehicle radio on the simulation clock, with a record of every packet.

    radio = metsr.V2X("builtin", interval_s=0.1, radius_m=300)
    with metsr.launch("town05", v2x=radio, traffic={"trips_per_hour": 600}) as simulation:
        simulation.advance_seconds(60)
        print(radio.summary())

Each exchange hands the messages of the current tick to the radio model and
runs it for one interval. A packet reaches its receiver's inbox once the
simulation clock has passed the time of reception, never earlier.
"""

from collections import Counter, deque
from dataclasses import asdict, dataclass
from hashlib import blake2b
import json
import math
from pathlib import Path
import random
import threading

from .errors import CommandRejectedError, ConfigurationError, V2XError
from .recording import LAYOUT
from .scheduler import RADIO, to_ticks
from .state import NETWORK

LATENCY_WINDOW = 10_000
INBOX_SIZE = 1000
_CONNECT_S, _REQUEST_S = 60.0, 30.0
_ANTENNA_M = 25.0
TRAFFIC = ("broadcast", "all-pairs", "ego-neighbors", "stations", "none")
# name -> implementation that has to answer, title, description, True if delivery comes from a formula
BACKENDS = {
    "builtin": ("metsr_builtin_analytical", "Built-in model", "Delay and loss from a formula. Needs no installation.", True),
    "abstract": ("abstract_event_profile", "OMNeT++ abstract model", "The same kind of formula, inside OMNeT++.", True),
    "veins": ("veins_80211p_phy_mac", "IEEE 802.11p (Veins)", "Simulates each 802.11p packet with interference.", False),
    "sim5g_pc5": ("simu5g_lte_d2d_pc5", "Direct cellular link (Simu5G)", "LTE device-to-device multicast with scheduling "
                  "by a base station.", False),
    "sim5g_uu": ("simu5g_cellular_uu", "Cellular network (Simu5G)", "Every message passes a 5G base station.", False),
}


class BuiltinRadio:
    """Analytical delay and loss. The formula and defaults are those of the OMNeT++ abstract model.

    The error rate of a link grows with the messages that reach the same
    receiver and with the square of the distance. The delay adds a base value,
    a queue, airtime, distance, a random backoff and jitter. Unlike the bridge,
    it lets a late packet arrive in a later exchange.
    """

    DEFAULTS = {"base_latency_ms": 8.0, "per_message_latency_ms": 0.35, "per_byte_latency_us": 0.04,
                "contention_loss": 0.0002, "bitrate_mbps": 6.0, "slot_time_ms": 0.013, "max_jitter_ms": 0.25,
                "range_m": 1000.0, "distance_latency_us_per_m": 2.0, "loss_at_range": 0.05}

    def __init__(self, seed=0, **model):
        unknown = set(model) - set(self.DEFAULTS)
        if unknown:
            raise ConfigurationError(f"Unknown settings of the built-in radio: {', '.join(sorted(unknown))}. "
                                     f"It has {', '.join(self.DEFAULTS)}.")
        self.model = {**self.DEFAULTS, **model}
        self._random, self._now, self._flying = random.Random(seed), 0.0, []
        self.bridge_info = {"backend_implementation": BACKENDS["builtin"][0], "model": self.model}

    def error_rate(self, load, distance):
        """Return the loss probability of one link."""
        model = self.model
        if distance > model["range_m"]:
            return 1.0
        return min(0.95, model["contention_loss"] * max(0, load - 1)
                   + model["loss_at_range"] * (distance / model["range_m"]) ** 2)

    def latency_ms(self, load, position, size, distance):
        """Return the delay of one link, with its random backoff and jitter."""
        model, uniform = self.model, self._random.uniform
        return (model["base_latency_ms"] + model["per_message_latency_ms"] * position
                + model["per_byte_latency_us"] * size / 1000 + size * 8 / (model["bitrate_mbps"] * 1000)
                + distance / 299_792.458 + model["distance_latency_us_per_m"] * distance / 1000
                + uniform(0, min(1023.0, 15 + max(0, load - 1) / 2)) * model["slot_time_ms"]
                + uniform(0, model["max_jitter_ms"]))

    def sync_tick(self, tick, vehicles, bsm_messages=(), attacks=None, duration_s=0.1):
        """Send the messages and return what arrives or is lost within ``duration_s``."""
        places = {vehicle["vehicle_id"]: vehicle for vehicle in vehicles}
        links = [(message, receiver) for message in bsm_messages for receiver in message["expected_receiver_ids"]
                 if receiver in places and receiver != message["sender_id"]]
        load, position, metrics = Counter(receiver for _, receiver in links), Counter(), []
        for message, receiver in links:
            sender = places[message["sender_id"]]
            distance = math.dist(*[(item["x"], item["y"], item.get("z") or 0.0) for item in (sender, places[receiver])])
            lost = self._random.random() > 1 - self.error_rate(load[receiver], distance)
            delay = self.latency_ms(load[receiver], position[receiver], message.get("payload_bytes", 300), distance)
            position[receiver] += 1
            row = {"message_id": message["message_id"], "transmission_id": message["message_id"], "receiver_id": receiver,
                   "sender_id": message["sender_id"], "distance_m": distance, "tx_time_s": self._now,
                   "physical_transmission_count": 1, "delivered": not lost}
            if lost:
                metrics.append({**row, "drop_reason": "out_of_range" if distance > self.model["range_m"] else "contention_loss"})
            else:
                self._flying.append((self._now + delay / 1000, delay, row, message))
        start, self._now = self._now, self._now + duration_s
        arrived = sorted((item for item in self._flying if item[0] <= self._now), key=lambda item: item[0])
        self._flying = [item for item in self._flying if item[0] > self._now]
        received = [{**message, **row, "receive_time_s": time, "latency_ms": delay} for time, delay, row, message in arrived]
        metrics += [{**row, "receive_time_s": time, "latency_ms": delay} for time, delay, row, _ in arrived]
        return {"received_bsms": received, "link_metrics": metrics, "tick_start_time_s": start, "tick_end_time_s": self._now,
                "backend_implementation": BACKENDS["builtin"][0]}

    def connect(self):
        """Nothing to connect."""

    close = connect


@dataclass
class Packet:
    """One message on its way to one receiver. A broadcast has one packet per receiver.

    Times are simulation seconds. ``payload`` is what the sender handed over and
    ``received`` is what the radio delivered.
    """

    id: str
    transmission: str
    sender: str
    receiver: str
    sent_s: float
    payload: dict
    broadcast: bool = False
    manual: bool = False
    command: str = None
    status: str = "pending"
    transmitted_s: float = None
    received_s: float = None
    latency_ms: float = None
    reason: str = None
    received: dict = None


def address(vehicle):
    """Return the radio address of a vehicle record or ``(is_private, id)`` pair, such as ``"private:12"``."""
    if isinstance(vehicle, str):
        return vehicle
    if isinstance(vehicle, tuple):
        private, identifier = vehicle
    else:
        private, identifier = vehicle["private_veh"], vehicle.get("vehicleId", vehicle.get("vehicle_id"))
    return f"{'private' if private else 'public'}:{identifier}"


class V2X:
    """A radio for the vehicles of one simulation.

    ``backend`` is ``builtin``, ``abstract``, ``veins``, ``sim5g_pc5`` or
    ``sim5g_uu``. The last four need the native bridge. They start a fresh
    process for every run and episode, or use one that you started when you give
    ``host`` and ``port``. The bridge must confirm its implementation at the
    handshake and in every exchange. Nothing ever replaces a missing backend.
    ``bridge_dir`` or ``METSR_BRIDGE_DIR`` names the ``omnetpp_bridge`` folder
    of a checkout with its build. On Windows that is a folder inside WSL.

    ``interval_s`` is the time between exchanges. By default it is 0.1 s, or the
    next whole number of ticks when a tick does not fit into that.

    ``traffic`` says who sends by itself: ``"broadcast"`` lets each selected
    vehicle send one message per exchange to all others within ``radius_m``,
    ``"all-pairs"`` addresses them one by one, ``"ego-neighbors"`` exchanges
    messages with ``ego`` only, ``"stations"`` broadcasts too but follows only
    the packets to stations, and ``"none"`` leaves it to ``send_bsm`` and
    ``broadcast``. ``penetration`` is the share of vehicles that have a radio,
    and each of them sends in every ``send_every``-th exchange.

    ``stations`` adds receivers at fixed positions in network meters. The radio
    treats them as vehicles that never move. The cellular backends have one
    ``base_station`` at ``(x, y, height)`` in network meters, by default 25 m
    above the middle of the first vehicles.

    ``native_results=True`` keeps the result files of OMNeT++ itself in the run
    directory. Simu5G then writes about 1.5 MB per simulated second.

    ``codec="uper"`` encodes payloads with your J2735 schema in ``asn1_files``.
    ``on_failure="continue"`` lets the traffic go on without radio after a
    failure, which the summary and the trace then report.
    """

    def __init__(self, backend="builtin", *, interval_s=None, traffic="broadcast", ego=None, radius_m=300.0, max_vehicles=8,
                 max_pairs=56, stations=None, penetration=1.0, send_every=1, payload_bytes=300, seed=None, codec="aligned",
                 asn1_files=None, host=None, port=None, command=None, bridge_dir=None, num_vehicles=64, base_station=None,
                 native_results=False, on_failure="stop", model=None, bridge=None):
        self._arguments = {name: value for name, value in locals().items() if name != "self"}
        if backend not in BACKENDS:
            raise ConfigurationError(f"The radio backend must be one of {', '.join(BACKENDS)}, got {backend!r}")
        if traffic not in TRAFFIC:
            raise ConfigurationError(f"traffic must be one of {', '.join(TRAFFIC)}, got {traffic!r}")
        if traffic == "ego-neighbors" and ego is None:
            raise ConfigurationError("traffic='ego-neighbors' needs ego=, for example ego=(True, 12) for private vehicle 12")
        if on_failure not in ("stop", "continue"):
            raise ConfigurationError(f"on_failure must be 'stop' or 'continue', got {on_failure!r}")
        for name, value, least in (("interval_s", 0.1 if interval_s is None else interval_s, 0), ("radius_m", radius_m, 0),
                                   ("max_vehicles", max_vehicles, 1), ("max_pairs", max_pairs, 0), ("send_every", send_every, 0),
                                   ("payload_bytes", payload_bytes, 0), ("num_vehicles", num_vehicles, 0)):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not value > least:
                raise ConfigurationError(f"{name} must be larger than {least}, got {value!r}")
        if isinstance(penetration, bool) or not isinstance(penetration, (int, float)) or not 0 <= penetration <= 1:
            raise ConfigurationError(f"penetration is a share between 0 and 1, got {penetration!r}")
        if model and backend != "builtin":
            raise ConfigurationError("model= changes the built-in radio only. Configure the bridge in its .ini file.")
        if (host is None) != (port is None):
            raise ConfigurationError("An external bridge needs both host= and port=")
        if native_results and (backend == "builtin" or host is not None or command is not None):
            raise ConfigurationError("native_results= keeps the OMNeT++ files of a bridge that this radio starts")
        if base_station is not None and (host is not None or not backend.startswith("sim5g_")):
            raise ConfigurationError("base_station= places the antenna of a cellular bridge that this radio starts")
        self.backend, self.interval_s, self.traffic = backend, None if interval_s is None else float(interval_s), traffic
        self.ego = None if ego is None else address(tuple(ego) if isinstance(ego, list) else ego)
        self.radius_m, self.max_vehicles, self.max_pairs = float(radius_m), int(max_vehicles), int(max_pairs)
        self.stations = {f"station:{name}": tuple(map(float, place)) for name, place in (stations or {}).items()}
        self.payload_bytes, self.seed, self.model = int(payload_bytes), seed, dict(model or {})
        self.penetration, self.send_every = float(penetration), int(send_every)
        self.budget = None  # Automatic messages that may still be sent. A controller can set and refill it.
        self.codec, self.asn1_files = codec, asn1_files
        self.host, self.port, self.launch_command, self.bridge_dir = host, port, command, bridge_dir
        self.num_vehicles, self.native_results, self.on_failure = int(num_vehicles), bool(native_results), on_failure
        self.base_station = None if base_station is None else tuple(map(float, base_station))
        self.expected, self.title, _, self.modeled = BACKENDS[backend]
        self._given, self._lock = bridge, threading.RLock()
        self.session = self.event = self._bridge = self._process = self._trace = None
        self.state, self.error = "idle", None
        self._clear()
        if backend == "builtin":
            BuiltinRadio(**self.model)  # Check the settings now.

    def fresh(self):
        """Return an unused radio with the same settings. Each session needs its own."""
        return V2X(**self._arguments)

    def __reduce__(self):
        return _restore, (self._arguments,)  # Worker processes start their own radio.

    @property
    def external(self):
        """True when someone else owns the bridge process."""
        return self.host is not None

    def _clear(self):
        """Forget everything about the last episode."""
        self._packets, self._outgoing, self._queue = {}, [], deque()
        self._arriving, self._inboxes, self._outboxes, self._recent = [], {}, {}, deque(maxlen=200)
        self.counts = Counter(dict.fromkeys(("exchanges", "requested", "transmissions", "received", "dropped", "duplicates",
                                             "late", "unmatched", "manual", "rejected", "suppressed"), 0))
        self._reasons, self._latencies = Counter(), deque(maxlen=LATENCY_WINDOW)
        self._selected, self._places, self._cursor, self._numbers = [], {}, 0, 0

    # Session
    # -------

    def check(self, config=None):
        """Raise V2XError when this radio cannot start here. Starts nothing."""
        if config is not None and self.interval_s is not None:
            to_ticks(self.interval_s, config.step_size, "The radio interval")
        if self._given is None and not self.external and not self.launch_command:
            problem = backend_problem(self.backend, self.bridge_dir)
            if problem:
                raise V2XError(f"The {self.backend} radio cannot start: {problem}")
        return self

    def start(self, session):
        """Connect the radio and join the session's schedule. ``launch(v2x=...)`` calls this."""
        if self.session is not None:
            raise V2XError("This radio already belongs to a session. Create one V2X object per simulation.")
        self.check(session.config)
        self.session = session
        if self.interval_s is None:
            self.interval_s = round(max(1, math.ceil(0.1 / session.step_size - 1e-9)) * session.step_size, 9)
        if self.seed is None:
            self.seed = session.config.seed if session.config else 0
        folder = Path(session.run_dir or ".") / LAYOUT["radio"]
        if session.run_dir is not None:
            folder.mkdir(exist_ok=True)
            self._trace = open(folder / "trace.jsonl", "w", encoding="utf-8")
        self._folder = folder
        # Another run may have used an external bridge before, so its packets need distinct names.
        self._prefix = f"{blake2b(session.run_id.encode(), digest_size=4).hexdigest()}-" if self.external else ""
        try:
            self._connect()
        except BaseException:
            self._close_trace()
            raise
        if session.record:
            session.record.update(radio={"options": {**self.options(), "seed": self.seed}})
        self.event = session.schedule.every(self.exchange, seconds=self.interval_s, name="radio", priority=RADIO, at_start=True)
        session.on_reset(self._restart)

    def _connect(self):
        epoch = self.session.epoch
        try:
            if self._given is not None:
                self._bridge = self._given
            elif self.backend == "builtin":
                self._bridge = BuiltinRadio(self.seed, **self.model)
            else:
                from .clients.VeinsClient import VeinsClient

                def client(host, port, **options):
                    return VeinsClient(host=host, port=port, j2735_codec=self.codec, j2735_schema_files=self.asn1_files, **options)
                limits = {"connect_timeout": _CONNECT_S, "request_timeout": _REQUEST_S, "auto_launch": False}
                if self.external:
                    if self._bridge is None:
                        self._bridge = client(self.host, self.port, **limits)
                        self._bridge.connect()
                else:
                    from .utils.dashboard.bridge_process import ManagedBridgeProcess
                    if self._process is not None:
                        self._process.stop()
                    self._process = ManagedBridgeProcess({
                        "backend": self.backend, "connect_timeout_s": _CONNECT_S, "request_timeout_s": _REQUEST_S,
                        "managed_command": self.launch_command, "bridge_dir": self.bridge_dir,
                        "managed_num_vehicles": self.num_vehicles, "enb_position_m": [0.0, 0.0, _ANTENNA_M],
                        "native_results": self.native_results},
                        client_factory=client)
                    self._bridge = self._process.start(self._folder / f"bridge_{epoch}", seed=self.seed)
            self._bridge.connect()
            self._verify(self._bridge.bridge_info, "handshake")
            self._encoder = None
            if self.codec != "aligned" and self.backend == "builtin":
                from .clients.J2735Codec import create_j2735_codec
                self._encoder = create_j2735_codec(mode=self.codec, schema_files=self.asn1_files)
        except V2XError:
            self._release()
            raise
        except Exception as exc:
            self._release()
            raise V2XError(f"The {self.backend} radio did not start: {exc}") from exc
        self._ids, self._names = {}, {}
        # A bridge accepts positions within 10 km of its origin. Someone else's bridge has its own layout.
        self._origin = (0.0, 0.0, 0.0) if self.external or self.backend == "builtin" else None
        if self.base_station:
            self._origin = (*self.base_station[:2], self.base_station[2] - _ANTENNA_M)
        self.state, self.error = "running", None
        self._write("start", backend=self.backend, implementation=self.expected, modeled=self.modeled, seed=self.seed,
                    owner="external" if self.external else "session", bridge=_plain(self._bridge.bridge_info),
                    process=dict(self._process.metadata) if self._process else None, options=self.options())

    def options(self):
        """Return the settings as JSON types."""
        return {"backend": self.backend, "interval_s": self.interval_s, "traffic": self.traffic, "ego": self.ego,
                "radius_m": self.radius_m, "max_vehicles": self.max_vehicles, "max_pairs": self.max_pairs,
                "stations": {name.split(":", 1)[1]: list(place) for name, place in self.stations.items()},
                "penetration": self.penetration, "send_every": self.send_every, "payload_bytes": self.payload_bytes,
                "codec": self.codec, "model": self.model}

    def _verify(self, reply, where):
        reported = None
        for block in (reply or {}, (reply or {}).get("data") or {}):
            reported = reported or block.get("backend_implementation") or block.get("backendImplementation")
        if reported != self.expected:
            raise V2XError(f"The {self.backend} radio needs {self.expected}, but the bridge reported {reported} in its {where}. "
                           "Start the matching bridge or choose the backend that is running.")

    def _restart(self, session):
        """Begin an episode with empty inboxes. Owned bridges start again at time zero."""
        with self._lock:
            self._close_episode()
            self._clear()
            if self.state == "failed" and self.external:
                _quietly(self._bridge.close)
                self._bridge = None
            if self.state == "failed" or (self.state == "running" and not self.external):
                self._connect()  # After a failure this either works again or raises.

    def _close_episode(self):
        """Packets that have not arrived stay pending. They count neither as received nor as lost."""
        if self._trace is not None and self.state != "idle":
            self._write("end", **self.summary())

    def stop(self):
        """Close the trace and disconnect. An external bridge keeps running."""
        with self._lock:
            if self.session is None or self.state == "stopped":
                return
            if self.session.current_tick is not None:
                self._deliver(self.session.time)
            self._close_episode()
            self.session.schedule.remove(self.event)
            self._release()
            if self.state != "failed":
                self.state = "stopped"
            self._close_trace()
            if self.session.record:
                self.session.record.update(radio=self.summary())

    def _close_trace(self):
        if self._trace is not None:
            self._trace.close()
            self._trace = None

    def _release(self):
        if self._process is not None:
            self._process.stop()
        elif self._bridge is not None and self._given is None:
            self._bridge.close()

    # Exchange
    # --------

    def exchange(self, tick):
        """Deliver what has arrived, then send this tick's messages. Runs on the schedule."""
        with self._lock:
            now = self.session.time
            self._deliver(now)
            if self.state != "running":
                return
            try:
                vehicles = self._select(self.session.snapshot(NETWORK).records)
                messages = self._messages(vehicles, now)
                result = self._bridge.sync_tick(tick=self.counts["exchanges"], vehicles=self._local(vehicles), attacks=[],
                                                bsm_messages=self._encode(messages), duration_s=self.interval_s)
                self._verify(result, "exchange")
                self._resolve(result, now)
            except Exception as exc:
                self.state, self.error = "failed", str(exc)
                self._write("failure", error=self.error)
                if self.on_failure == "stop":
                    raise V2XError(f"The radio exchange at {now:g} s failed: {exc}") from exc
                return
            self.counts["exchanges"] += 1
            if self._trace is not None:
                self._trace.flush()  # The trace can be opened during the run.

    def equipped(self, vehicle):
        """Tell whether a vehicle has a radio. The seed and its address decide."""
        if self.penetration >= 1:
            return True
        draw = blake2b(f"{self.seed}:{address(vehicle)}".encode(), digest_size=8).digest()
        return int.from_bytes(draw, "big") < self.penetration * 2 ** 64

    def _select(self, records):
        """Choose vehicles and describe them for the bridge. Vehicles stay selected while they drive."""
        from .clients.VeinsClient import build_mobility_records
        known = {address(record): record for record in records if self.equipped(record)}
        wanted = [name for name in self._selected if name in known]
        if self.ego in known:
            place = known[self.ego]
            near = sorted((math.dist((record["x"], record["y"]), (place["x"], place["y"])), name)
                          for name, record in known.items() if name != self.ego)
            wanted = [self.ego] + [name for distance, name in near if distance <= self.radius_m]
        elif self.traffic != "ego-neighbors":
            chosen = set(wanted)
            wanted += sorted((name for name in known if name not in chosen), key=_natural)
        else:
            wanted = []
        self._selected = wanted[:self.max_vehicles]
        vehicles = []
        for name in self._selected:
            vehicle = build_mobility_records([known[name]])[0]
            vehicles.append({**vehicle, "vehicle_id": self._identity(name), "metsr_vehicle_id": vehicle["vehicle_id"]})
        for name, (x, y, *z) in self.stations.items():
            vehicles.append({"vehicle_id": self._identity(name), "private_veh": False, "x": x, "y": y, "z": z[0] if z else 0.0,
                             "speed_mps": 0.0, "heading_deg": 0.0, "acceleration_mps2": 0.0})
        self._places = {self._names[vehicle["vehicle_id"]]: vehicle for vehicle in vehicles}
        return vehicles

    def _local(self, vehicles):
        """Return positions relative to the bridge's origin, which keeps every distance."""
        if self._origin is None and vehicles:
            middle = [sum(vehicle.get(axis) or 0.0 for vehicle in vehicles) / len(vehicles) for axis in "xyz"]
            self._origin = tuple(float(round(value)) for value in middle)
            self._write("origin", x=self._origin[0], y=self._origin[1], z=self._origin[2])
        if not vehicles or not any(self._origin):
            return vehicles
        return [{**vehicle, **{axis: (vehicle.get(axis) or 0.0) - start for axis, start in zip("xyz", self._origin)}}
                for vehicle in vehicles]

    def _identity(self, name):
        """Number vehicles from 1, because a private and a public vehicle can share an ID."""
        if name not in self._ids:
            if self.backend.startswith("sim5g_") and not self.external and len(self._ids) >= self.num_vehicles:
                raise V2XError(f"This radio has {self.num_vehicles} user devices, and one more vehicle needs one. A device cannot "
                               "change its vehicle, so set num_vehicles= to all vehicles that an episode will select.")
            self._ids[name] = len(self._ids) + 1
            self._names[self._ids[name]] = name
        return self._ids[name]

    def _near(self, sender):
        place = self._places[sender]
        return [name for name, other in self._places.items() if name != sender
                and math.dist((place["x"], place["y"]), (other["x"], other["y"])) <= self.radius_m]

    def _plan(self):
        """Return ``(sender, receivers, broadcast)`` for the automatic traffic, within both budgets."""
        turn = self.counts["exchanges"]  # Vehicles take turns, so that they do not all send at once.
        senders = [name for name in self._places
                   if not name.startswith("station:") and (turn + self._ids[name]) % self.send_every == 0]
        if self.traffic == "broadcast":
            plan = [(sender, self._near(sender), True) for sender in senders]
        elif self.traffic == "ego-neighbors":
            plan = [(pair[0], [pair[1]], False) for name in (self._near(self.ego) if self.ego in self._places else ())
                    for pair in ((self.ego, name), (name, self.ego)) if pair[0] in senders]
        elif self.traffic == "all-pairs":
            plan = [(sender, [receiver], False) for sender in senders for receiver in self._near(sender)]
        elif self.traffic == "stations":
            plan = [(sender, [name for name in self._near(sender) if name in self.stations], True) for sender in senders]
        else:
            return []
        plan, budget, chosen = [item for item in plan if item[1]], self.max_pairs, []
        start = self._cursor % len(plan) if plan else 0
        for index, item in enumerate(plan[start:] + plan[:start]):  # Rotate, so that a small budget reaches everybody.
            if len(item[1]) > budget:
                self._cursor = start + index
                break
            budget -= len(item[1])
            chosen.append(item)
        if self.budget is not None:
            self.counts["suppressed"] += max(0, len(chosen) - self.budget)
            chosen = chosen[:self.budget]
            self.budget -= len(chosen)
        return chosen

    def _messages(self, vehicles, now):
        """Turn queued and automatic messages into bridge records and packets."""
        from .clients.VeinsClient import build_bsm_records
        contents = {self._names[record["vehicle_id"]]: record for record in build_bsm_records(vehicles, tick=self.counts["exchanges"])}
        planned = []
        while self._queue:
            item = self._queue.popleft()
            receivers = [item["receiver"]] if item["receiver"] else self._near(item["sender"]) if item["sender"] in self._places else []
            if item["sender"] not in self._places or (item["receiver"] and item["receiver"] not in self._places):
                self._finish_command(item, "rejected", "The sender or receiver has left the radio's selection")
            elif not receivers:
                self._finish_command(item, "rejected", "Nobody is within range")
            else:
                planned.append((item["sender"], receivers, item["receiver"] is None, item))
        planned += [(*item, None) for item in self._plan()]
        messages = []
        for sender, receivers, broadcast, item in planned:
            self._numbers += 1
            identifier = f"{self._prefix}{self.session.epoch}:{self._numbers}"
            message = {**contents[sender], "message_id": identifier, "sender_id": self._ids[sender],
                       "receiver_id": -1 if broadcast else self._ids[receivers[0]],
                       "expected_receiver_ids": [self._ids[name] for name in receivers], "payload_bytes": self.payload_bytes,
                       "sent_s": now}
            if item and item["payload"]:
                message["application"] = item["payload"]
            for receiver in receivers:
                packet = Packet(f"{identifier}:{self._ids[receiver]}" if broadcast else identifier, identifier, sender, receiver, now,
                                message, broadcast, item is not None, item["command_id"] if item else None)
                self._packets[identifier, self._ids[receiver]] = packet
                self._recent.append(packet)
                self._outboxes.setdefault(sender, deque(maxlen=INBOX_SIZE)).append(packet)
                self._write("sent", packet=packet.id, transmission=identifier, sender=sender, receiver=receiver,
                            broadcast=broadcast, manual=packet.manual)
            self._write("payload", transmission=identifier, payload=message)
            self.counts["requested"] += len(receivers)
            if item:
                self.counts["manual"] += 1
                item["packets"] = [identifier, *[self._ids[name] for name in receivers]]
                self._finish_command(item, "sent", f"Sent to {len(receivers)} receiver{'s' * (len(receivers) != 1)}")
            messages.append(message)
        return messages

    def _encode(self, messages):
        if self._encoder is None:
            return messages
        from .clients.J2735Codec import encode_j2735_messages
        return encode_j2735_messages(self._encoder, messages)

    def _resolve(self, result, now):
        """Match the bridge's rows with packets. Each packet ends once, whatever the bridge repeats."""
        offset = now - (_number(result.get("tick_start_time_s")) or 0.0)  # Bridge clock -> simulation clock.
        received = result.get("received_bsms") or []
        if self._encoder is not None:
            from .clients.J2735Codec import annotate_decoded_j2735_messages
            received = annotate_decoded_j2735_messages(self._encoder, received)
        rows, seen, transmissions = {}, Counter(), {}
        for row in received:
            key = self._key(row)
            if key is None:
                continue
            seen[key] += 1
            rows.setdefault(key, {})["received"] = rows.get(key, {}).get("received") or row
        for row in result.get("link_metrics") or []:
            key = self._key(row)
            if key is None:
                continue
            if row.get("delivered") is False and (str(row.get("drop_reason") or "").startswith("pending") or row.get("status") == "pending"):
                continue
            rows.setdefault(key, {})["metric"] = row
            sent = _number(row.get("physical_transmission_count"))
            if sent:
                name = str(row.get("transmission_id") or key[0])
                transmissions[name] = max(transmissions.get(name, 0), int(sent))
        self.counts["transmissions"] += sum(transmissions.values())
        for key, found in rows.items():
            packet, row, metric = self._packets.pop(key, None), found.get("received"), found.get("metric") or {}
            if packet is None:
                self._repeated(key, row or metric)
                continue
            extra = seen[key] - 1
            if extra > 0:
                self.counts["duplicates"] += extra
                self._write("duplicate", packet=packet.id, count=extra)
            source = {**metric, **{name: value for name, value in (row or {}).items() if value is not None}}
            start = _number(source.get("tx_time_s"))
            packet.transmitted_s = None if start is None else start + offset
            if row is not None or metric.get("delivered") is True:
                end = _number(source.get("rx_time_s", source.get("receive_time_s")))
                latency = _number(source.get("latency_ms"))
                if end is None:
                    end = (start if start is not None else now - offset) + (latency or 0.0) / 1000
                packet.received_s = end + offset
                packet.latency_ms = latency if latency is not None else max(0.0, (packet.received_s - packet.sent_s) * 1000)
                packet.received = row
                self._arriving.append(packet)
            else:
                packet.status, packet.reason = "dropped", str(metric.get("drop_reason") or "unknown")
                self.counts["dropped"] += 1
                self._reasons[packet.reason] += 1
                self._write("dropped", packet=packet.id, reason=packet.reason)
        self._arriving.sort(key=lambda packet: (packet.received_s, packet.id))

    def _key(self, row):
        receiver = row.get("receiver_id", row.get("target_vehicle_id", row.get("rx_vehicle_id")))
        # Packet-level backends number transmissions themselves and return this radio's ID as the source.
        reference = next((str(row[name]) for name in ("source_message_id", "transmission_id", "message_id") if row.get(name)), None)
        try:
            return reference.split(":rx:")[0], int(receiver)
        except (AttributeError, TypeError, ValueError):
            self.counts["unmatched"] += 1
            return None

    def _repeated(self, key, row):
        """Count a report about a packet that has ended, belongs to an old episode or is unknown."""
        *run, episode = key[0].rsplit("-", 1)
        epoch, _, number = episode.partition(":")
        kind = "unmatched"
        if epoch.isdigit() and number.isdigit():
            old = "".join(run) + "-" * len(run) != self._prefix or int(epoch) != self.session.epoch
            kind = "late" if old else "duplicates" if int(number) <= self._numbers else "unmatched"
        self.counts[kind] += 1
        self._write(kind.rstrip("s") if kind == "duplicates" else kind, transmission=key[0], receiver=self._names.get(key[1]), count=1)

    def _deliver(self, now):
        """Put packets into inboxes once the clock has reached their arrival."""
        index = 0
        for index, packet in enumerate(self._arriving):
            if packet.received_s > now + 1e-9:
                break
            packet.status = "received"
            self.counts["received"] += 1
            self._latencies.append(packet.latency_ms)
            self._inboxes.setdefault(packet.receiver, deque(maxlen=INBOX_SIZE)).append(packet)
            self._write("received", packet=packet.id, time_s=round(packet.received_s, 9), latency_ms=packet.latency_ms)
        else:
            index = len(self._arriving)
        del self._arriving[:index]

    # Messages
    # --------

    @property
    def vehicles(self):
        """Names of the vehicles that took part in the last exchange, such as ``private:12``."""
        with self._lock:
            return [name for name in self._places if not name.startswith("station:")]

    def send_bsm(self, sender, receiver, payload=None):
        """Queue one safety message for the next exchange. ``payload`` adds your own fields to it.

        In the returned record, ``status`` changes from ``queued`` to ``sent``
        or ``rejected`` at that exchange, and ``message`` tells why.
        """
        return self._enqueue(address(sender), address(receiver), payload)

    def broadcast(self, sender, payload=None):
        """Queue one message to everybody within ``radius_m`` of the sender at the next exchange.

        Returns a record like :meth:`send_bsm`.
        """
        return self._enqueue(address(sender), None, payload)

    def _enqueue(self, sender, receiver, payload=None, command_id=None):
        if self.state != "running":
            raise V2XError(f"The radio is {self.state}")
        if sender == receiver:
            raise ConfigurationError("The sender and the receiver are the same")
        with self._lock:
            if len(self._queue) >= 64:
                raise V2XError("The radio's send queue is full. Advance the simulation first.")
            item = {"command_id": command_id or f"m{self._numbers}-{len(self._outgoing)}", "sender": sender, "receiver": receiver,
                    "payload": payload, "status": "queued", "message": "Waiting for the next exchange"}
            self._queue.append(item)
            self._outgoing = [*self._outgoing[-19:], item]
            return item

    def _finish_command(self, item, status, message):
        item.update(status=status, message=message)
        self.counts["rejected"] += status == "rejected"
        self._write("command", command_id=item["command_id"], sender=item["sender"], receiver=item["receiver"], status=status, message=message)

    def inbox(self, receiver, since_s=None):
        """Return packets that a vehicle or station has received by now, oldest first."""
        with self._lock:
            self._deliver(self.session.time)
            return [packet for packet in self._inboxes.get(address(receiver), ()) if since_s is None or packet.received_s > since_s]

    def outbox(self, sender):
        """Return the recent packets of a sender, oldest first, whatever became of them."""
        with self._lock:
            return list(self._outboxes.get(address(sender), ()))

    def command(self, request):
        """Handle a request from the dashboard. It takes effect at the next exchange."""
        session, action = self.session, request.get("action")
        if request.get("run_id") != session.run_id or request.get("epoch") != session.epoch:
            raise CommandRejectedError("This message belongs to an earlier run or episode.")
        if not session.control.interactive:
            raise CommandRejectedError("This session is read-only. Its Python program controls the radio.")
        with self._lock:
            known = next((item for item in self._outgoing if item["command_id"] == request.get("command_id")), None)
            if known is not None:
                return dict(known)
            if action == "traffic":
                missing = {"ego-neighbors": self.ego is None, "stations": not self.stations}
                if request.get("value") not in TRAFFIC or missing.get(request["value"]):
                    raise CommandRejectedError(f"Traffic must be one of {', '.join(item for item in TRAFFIC if not missing.get(item))}")
                self.traffic = request["value"]
                self._write("command", action="traffic", value=self.traffic)
                return {"action": action, "status": "applied"}
            if action != "send":
                raise CommandRejectedError(f"Unknown radio command {action!r}")
            for role in ("sender", "receiver"):
                if request.get(role) not in self._places and not (role == "receiver" and request.get(role) is None):
                    raise CommandRejectedError(f"The {role} {request.get(role)!r} is not in the radio's selection any more.")
            try:
                return dict(self._enqueue(request["sender"], request.get("receiver"), request.get("payload"), request.get("command_id")))
            except (V2XError, ConfigurationError) as exc:
                raise CommandRejectedError(str(exc)) from exc

    # Results
    # -------

    @property
    def pending(self):
        """Packets that have neither arrived nor been lost by now."""
        return len(self._packets) + len(self._arriving)

    def summary(self):
        """Return the counters of this episode.

        ``delivery_rate`` is received / (received + dropped), or None when no
        packet has ended. Latencies cover the last 10,000 received packets.
        """
        with self._lock:
            counts, ended = self.counts, self.counts["received"] + self.counts["dropped"]
            return {"backend": self.backend, "implementation": self.expected, "modeled": self.modeled, "state": self.state,
                    "error": self.error, "exchanges": counts["exchanges"], "requested_deliveries": counts["requested"],
                    "modeled_transmissions" if self.modeled else "physical_transmissions": counts["transmissions"],
                    "received": counts["received"], "dropped": counts["dropped"], "pending": self.pending,
                    "duplicates": counts["duplicates"], "late": counts["late"], "unmatched": counts["unmatched"],
                    "manual_messages": counts["manual"], "rejected_messages": counts["rejected"], "suppressed": counts["suppressed"], "drop_reasons": dict(self._reasons),
                    "delivery_rate": counts["received"] / ended if ended else None, **latency_summary(self._latencies)}

    def snapshot(self):
        """Return the state for the dashboard: counters, positions and recent packets."""
        with self._lock:
            return {**self.summary(), "title": self.title, "traffic": self.traffic, "interval_s": self.interval_s,
                    "radius_m": self.radius_m, "ego": self.ego, "stations": list(self.stations), "owner": "external" if self.external else "session",
                    "vehicles": [{"address": name, "x": place["x"], "y": place["y"]} for name, place in self._places.items()],
                    "packets": [{**{key: value for key, value in vars(packet).items() if key not in ("payload", "received")},
                                 "payload": _plain(packet.payload), "received": _plain(packet.received)}
                                for packet in list(self._recent)[-60:]],
                    "commands": [{key: value for key, value in item.items() if key != "payload"} for item in self._outgoing]}

    def _write(self, kind, **fields):
        if self._trace is not None:
            session = self.session
            self._trace.write(json.dumps({"type": kind, "epoch": session.epoch, "tick": session.current_tick,
                                          "sim_s": round(session.time, 9), **fields}, default=str) + "\n")
            if kind in ("start", "end", "failure"):
                self._trace.flush()


def _restore(arguments):
    return V2X(**arguments)


def _quietly(action):
    try:
        action()
    except Exception:
        pass  # The connection has failed already.


def newest_messages(packets, now, expiry_s):
    """Return what a receiver knows at ``now``: the newest message of each sender, unless it is too old.

    Messages count by the time they were sent, so a late one never replaces newer news.
    """
    newest = {}
    for packet in packets:
        if packet.received_s <= now + 1e-9 and now - packet.sent_s <= expiry_s + 1e-9:
            known = newest.get(packet.sender)
            if known is None or packet.sent_s > known.sent_s:
                newest[packet.sender] = packet
    return newest


def latency_summary(values):
    """Return the median and 95th percentile, by linear interpolation, and how many values they cover."""
    ordered = sorted(values)

    def quantile(share):
        position = (len(ordered) - 1) * share
        low = math.floor(position)
        return ordered[low] + (ordered[min(low + 1, len(ordered) - 1)] - ordered[low]) * (position - low)
    return {"latency_p50_ms": quantile(0.5) if ordered else None, "latency_p95_ms": quantile(0.95) if ordered else None,
            "latency_count": len(ordered)}


def read_trace(path, epoch=None):
    """Rebuild the packets and counters of one episode from ``radio/trace.jsonl`` alone. The default is the last one."""
    records = [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines()]
    if epoch is None:
        epoch = max((record["epoch"] for record in records if record["type"] == "start"), default=0)
    packets, payloads, counts, latencies = {}, {}, Counter(), deque(maxlen=LATENCY_WINDOW)
    for record in records:
        if record["epoch"] != epoch:
            continue
        kind = record["type"]
        if kind == "payload":
            payloads[record["transmission"]] = record["payload"]
        elif kind == "sent":
            packets[record["packet"]] = Packet(record["packet"], record["transmission"], record["sender"], record["receiver"],
                                               record["sim_s"], {}, record["broadcast"], record["manual"])
        elif kind in ("received", "dropped"):
            packet = packets[record["packet"]]
            packet.status, packet.reason = kind, record.get("reason")
            packet.received_s, packet.latency_ms = record.get("time_s"), record.get("latency_ms")
            counts[kind] += 1
            if kind == "received":
                latencies.append(packet.latency_ms)
        elif kind in ("duplicate", "late", "unmatched"):
            counts[kind] += record["count"]
    for packet in packets.values():
        packet.payload = payloads.get(packet.transmission, {})
    ended = counts["received"] + counts["dropped"]
    # Packets keep the order of their arrival, like an inbox. Those that never arrived come last.
    ordered = sorted(packets.values(), key=lambda packet: math.inf if packet.received_s is None else packet.received_s)
    return {"packets": [asdict(packet) for packet in ordered], "requested_deliveries": len(packets),
            "received": counts["received"], "dropped": counts["dropped"], "pending": len(packets) - ended,
            "duplicates": counts["duplicate"], "late": counts["late"],
            "delivery_rate": counts["received"] / ended if ended else None, **latency_summary(latencies)}


# Backends
# --------

def backend_problem(name, bridge_dir=None):
    """Say why a backend cannot start on this machine, or return None."""
    if name == "builtin":
        return None
    from .utils.dashboard.bridge_process import launch_problem
    return launch_problem({"backend": name, "bridge_dir": bridge_dir})


def describe_backends(bridge_dir=None):
    """List the radio backends with what is missing for each. Starts nothing."""
    return [{"name": name, "title": title, "description": description, "implementation": implementation, "modeled": modeled,
             "missing": problem, "ready": problem is None, "bridge": name != "builtin"}
            for name, (implementation, title, description, modeled) in BACKENDS.items()
            for problem in [backend_problem(name, bridge_dir)]]


def _natural(name):
    kind, _, identifier = name.partition(":")
    return kind, (0, int(identifier), "") if identifier.lstrip("-").isdigit() else (1, 0, identifier)


def _number(value):
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None


def _plain(value):
    from .utils.dashboard.v2x import _safe_json
    return _safe_json(value)
