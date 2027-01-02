"""Kafka telemetry: vehicle messages and road observations that the simulator publishes.

The simulator sends these records itself, so telemetry works with every radio
backend and without one::

    with metsr.launch("four-zone", telemetry=metsr.Telemetry(service="docker")) as run:
        run.update_vehicle_sensor_type([1, 2], "cv2x", True)
        run.tick(100)
        print(run.telemetry.records("bsm"))

Only vehicles with a sensor report. ``dsrc`` and ``cv2x`` send ``bsm`` in every
tick. ``mobile_device`` sends ``link_tt`` and ``link_energy`` when a vehicle
leaves a road. Vehicles have no sensor at first. Set it per vehicle as above,
or for all of them with ``Telemetry(sensor="cv2x")``.
"""

import base64
from bisect import bisect_right
from collections import Counter, deque
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
import threading
import time
import uuid
import warnings

from .errors import ConfigurationError, TelemetryError, require

TOPICS = ("bsm", "link_tt", "link_energy")
DEFAULT_SERVERS = "localhost:29092"
BROKER_IMAGE = "confluentinc/cp-kafka:7.9.1"
SERVERS_VARIABLE = "METSR_KAFKA_BOOTSTRAP_SERVERS"
IPV4_ONLY = "-Djava.net.preferIPv4Stack=true"
KINDS = {0: "private", 1: "taxi", 2: "bus", 3: "private"}
SENSORS = {0: "dsrc", 1: "cv2x", 2: "mobile_device"}
MAX_LAG = 200_000  # Records. The clock waits for the reader beyond this.
# kafka-python computes checksums in Python unless crc32c is installed, which would halve the speed of a run.
_FAST_CHECKSUMS = importlib.util.find_spec("crc32c") is not None
CHECK_S = 1.0  # Wall time between two checks that the broker still has its data.
_LOOPBACK = ("localhost", "127.0.0.1")
_FAILED_SEND = re.compile(rb"Kafka send (?:failed|rejected) for topic (\w+)")


class Telemetry:
    """The simulator's Kafka records for one run, checked, labeled and stored.

    ``servers`` names a broker that is already running, ``"localhost:29092"`` by
    default. ``service="docker"``, or only ``"docker"``, starts a private broker
    instead and removes it with the run. ``topics`` selects what is read and stored. ``sensor`` equips
    every vehicle with that sensor, at the latest one simulated second after it
    appears.

    The simulator waits up to 0.1 s for each record that it cannot deliver. An
    outage therefore slows a run down a lot, but never changes simulated time.
    ``on_failure="continue"`` warns, goes on and lists the gap in ``summary()``.
    ``"stop"`` ends the run with an error. ``record`` writes
    ``telemetry/records.jsonl``, and ``keep`` limits the records in memory.
    """

    def __init__(self, servers=None, *, service=None, topics=TOPICS, on_failure="continue", record=True, keep=10_000,
                 timeout_s=10.0, image=BROKER_IMAGE, sensor=None):
        topics = (topics,) if isinstance(topics, str) else tuple(topics)
        if servers == "docker":
            servers, service = None, "docker"
        if service not in (None, "docker"):
            raise ConfigurationError(f"service must be None or 'docker', got {service!r}")
        if service and servers:
            raise ConfigurationError("Pass servers= for a broker that is already running, or service='docker' for a "
                                     "private one, but not both")
        if not topics or set(topics) - set(TOPICS):
            raise ConfigurationError(f"topics must be some of {', '.join(TOPICS)}, got {topics}")
        if on_failure not in ("continue", "stop"):
            raise ConfigurationError(f"on_failure must be 'continue' or 'stop', got {on_failure!r}")
        if sensor not in (None, *SENSORS.values()):
            raise ConfigurationError(f"sensor must be one of {', '.join(SENSORS.values())} or None, got {sensor!r}")
        self.servers = _server_list(servers) if servers else None
        self.service, self.topics, self.on_failure = service, topics, on_failure
        self.record, self.keep, self.timeout_s, self.image = bool(record), int(keep), float(timeout_s), image
        self.sensor, self._equipped = sensor, set()
        self._chosen = self.servers
        self._broker = self._lock = self._probe = self._session = self._thread = self._file = self._first = None
        self._forget()

    def _forget(self):
        self._recent = deque(maxlen=self.keep)
        self._counts, self._failed = {topic: Counter() for topic in self.topics}, Counter()
        self._next, self._epochs, self._ticks = {}, {}, {}
        self._lag, self._lost, self._error, self._stopping = 0, False, None, False
        self.outages, self.duplicates, self.unreadable = [], 0, 0
        self._roads = None

    def options(self):
        """Return the arguments that recreate this object."""
        options = {"servers": list(self._chosen) if self._chosen else None, "service": self.service,
                   "topics": list(self.topics), "on_failure": self.on_failure, "record": self.record,
                   "keep": self.keep, "timeout_s": self.timeout_s, "image": self.image, "sensor": self.sensor}
        return {key: value for key, value in options.items() if value is not None}

    def __reduce__(self):
        return _restore, (self.options(),)  # Workers open their own connections.

    # Before the simulator starts
    # ---------------------------

    def prepare(self, config):
        """Reach or start the broker, create topics and return the run configuration to use.

        Older configurations switch telemetry on with ``"v2x": true`` and name
        a broker in ``kafka_bootstrap_servers``. Arguments of this class win.
        """
        self.open(config.get("kafka_bootstrap_servers"))
        changes = {"v2x": True, "kafka_bootstrap_servers": ",".join(self.servers)}
        if all(server.rpartition(":")[0] in _LOOPBACK for server in self.servers):
            # Docker Desktop refuses the dual-stack connections that Java opens to the host by default.
            extra = config.get("jvm_extra_options") or ""
            extra = extra if isinstance(extra, str) else " ".join(extra)
            if IPV4_ONLY not in extra:
                changes["jvm_extra_options"] = f"{extra} {IPV4_ONLY}".strip()
        return config.updated(**changes)

    def open(self, default=None):
        """Reach or start the broker, create topics and remember where this run begins."""
        self.close()
        self._forget()
        kafka = _kafka()
        self.servers = self._chosen or _server_list(default or DEFAULT_SERVERS)
        try:
            if self.service:
                self._broker = _Broker(self.image)
                self.servers = [self._broker.address]
            else:
                self._lock = _BrokerLock(self.servers)
            self._probe = self._connect(kafka, 60 if self.service else self.timeout_s)
            self._create_topics(kafka)
            self._first = self._ends()
        except BaseException:
            self.close()
            raise

    def environment(self):
        """Variables for the simulator process."""
        return {SERVERS_VARIABLE: ",".join(self.servers)}

    def _client_options(self):
        return {"bootstrap_servers": list(self.servers), "request_timeout_ms": 3000}

    def _connect(self, kafka, timeout_s):
        """Return a consumer for questions about offsets, once the broker answers."""
        deadline, problem = time.monotonic() + timeout_s, None
        while True:
            try:
                return kafka.KafkaConsumer(**self._client_options(), enable_auto_commit=False,
                                           **_attempt_limit(kafka.KafkaConsumer, 2000))
            except kafka.errors.KafkaError as exc:
                problem = exc
            if self._broker and not self._broker.running():
                raise TelemetryError(f"The private Kafka broker stopped while starting:\n{self._broker.log()}")
            if time.monotonic() > deadline:
                raise TelemetryError(
                    f"No Kafka broker answered at {', '.join(self.servers)} within {timeout_s:g} s. Start one, or use "
                    "metsr.Telemetry(service='docker') for a private broker.") from problem
            time.sleep(0.2)

    def _create_topics(self, kafka):
        """Create missing topics. Automatic creation would lose the first records."""
        admin = kafka.KafkaAdminClient(**self._client_options(), **_attempt_limit(kafka.KafkaAdminClient, 5000))
        try:
            existing = set(admin.list_topics())
            missing = [topic for topic in TOPICS if topic not in existing]
            if missing:
                new = [kafka.admin.NewTopic(topic, num_partitions=1, replication_factor=1 if self.service else -1)
                       for topic in missing]
                try:
                    admin.create_topics(new)
                except kafka.errors.TopicAlreadyExistsError:
                    pass
            deadline = time.monotonic() + self.timeout_s
            while not all(self._probe.partitions_for_topic(topic) for topic in TOPICS):
                if time.monotonic() > deadline:
                    raise TelemetryError(f"The broker did not create the topics {', '.join(missing)}")
                time.sleep(0.05)
        except kafka.errors.KafkaError as exc:
            raise TelemetryError(f"Could not create topics at {', '.join(self.servers)}: {exc}") from exc
        finally:
            admin.close()

    def _ends(self):
        """Return the next offset of every partition that is read."""
        from kafka import TopicPartition
        partitions = [TopicPartition(topic, number) for topic in self.topics
                      for number in sorted(self._probe.partitions_for_topic(topic) or ())]
        return dict(self._probe.end_offsets(partitions))

    # During the run
    # --------------

    def start(self, session):
        """Read everything that the simulator of ``session`` publishes from now on."""
        first, self._first = self._ends() if self._first is None else self._first, None
        self._next, self._epochs = dict(first), {partition: [] for partition in first}
        self._first_epoch, self._equipped = session.epoch, set()
        self._log = _LogWatch(session.run_dir / "logs" / "mets_r.log" if session.run_dir else None)
        self._run = {"run_id": session.run_id, "step_size_s": session.step_size}
        if self.record and session.run_dir:
            folder = session.run_dir / "telemetry"
            folder.mkdir(exist_ok=True)
            self._file = open(folder / "records.jsonl", "w", encoding="utf-8", newline="\n")
            self._write({"type": "start", **self._run, "servers": self.servers, "topics": list(self.topics),
                         "offsets": {f"{item.topic}/{item.partition}": offset for item, offset in first.items()}})
        if self._session is not session:  # A relaunch keeps the session and its schedule.
            self._session = session
            session.schedule.every(self._on_clock, ticks=max(1, round(1 / session.step_size)), name="telemetry", at_start=True)
            session.on_reset(self._new_epoch)
        self._arrived = threading.Condition()
        self._thread = threading.Thread(target=self._read, name="metsr-telemetry", daemon=True)
        self._thread.start()

    def _read(self):
        """Reader thread. It owns its own connection, because Kafka consumers are not thread-safe."""
        kafka, reader, checked = _kafka(), None, 0.0
        try:
            while not self._stopping:
                try:
                    if reader is None:
                        reader = kafka.KafkaConsumer(
                            **self._client_options(), enable_auto_commit=False, auto_offset_reset="earliest",
                            max_poll_records=5000, check_crcs=_FAST_CHECKSUMS, **_attempt_limit(kafka.KafkaConsumer, 2000))
                        reader.assign(list(self._next))
                        for partition, offset in self._next.items():
                            reader.seek(partition, offset)
                    batches = reader.poll(timeout_ms=100)
                    for partition, messages in batches.items():
                        for message in messages:
                            self._take(partition, message)
                    if time.monotonic() - checked > CHECK_S:
                        self._check_reader(reader, reader.end_offsets(list(self._next)))
                        checked = time.monotonic()
                    self._lag = sum(max(0, (reader.highwater(item) or 0) - offset) for item, offset in self._next.items())
                    if batches:
                        if self._file is not None:
                            self._file.flush()  # The file can be opened during the run.
                        with self._arrived:
                            self._arrived.notify_all()
                except kafka.errors.KafkaError:
                    self._lost, checked = True, time.monotonic()
                    if reader is not None:
                        _quietly(reader.close)
                        reader = None
                    time.sleep(0.2)
        except BaseException as exc:
            self._error = exc
        finally:
            if reader is not None:
                _quietly(reader.close)
            with self._arrived:
                self._arrived.notify_all()

    def _check_reader(self, reader, ends):
        """The broker answered. Start over in partitions whose data it has lost."""
        for partition, end in ends.items():
            if end < self._next[partition]:
                self._next[partition] = 0
                self._epochs[partition] = [0] * len(self._epochs[partition])
                reader.seek(partition, 0)
        self._lost = False

    def _take(self, partition, message):
        if message.offset < self._next[partition]:
            self.duplicates += 1
            return
        self._next[partition] = message.offset + 1
        try:
            record = self._compact(partition.topic, json.loads(message.value))
        except (ValueError, KeyError, TypeError, AttributeError):
            self.unreadable += 1
            return
        epoch = self._first_epoch + bisect_right(self._epochs[partition], message.offset)
        record = {"topic": partition.topic, "epoch": epoch, **record}
        self._counts[partition.topic]["received"] += 1
        first, _ = self._ticks.get(partition.topic, (record["tick"], None))
        self._ticks[partition.topic] = first, record["tick"]
        self._recent.append(record)
        self._write(record)

    def _compact(self, topic, raw):
        """Reduce a record to named values in plain units.

        ``simulator_id`` is the simulator's own number. It equals ``vehicle``
        for taxis and buses. Link records do not say which private vehicle
        they come from, so ``vehicle`` is None there.
        """
        tick, step = int(raw["utc_time"]), self._run["step_size_s"]
        base = {"tick": tick, "time_s": round(tick * step, 6)}
        if topic == "bsm":
            return {**base, "vehicle": raw["vid"], "kind": KINDS.get(raw["vehicle_class"], "unknown"),
                    "sensor": SENSORS.get(raw["type"], "unknown"), "speed_mps": raw["velocity"],
                    "heading_deg": raw["heading"] % 360, "longitude": raw["longitude"], "latitude": raw["latitude"],
                    "true_longitude": raw["true_x"], "true_latitude": raw["true_y"]}
        kind = KINDS.get(raw["veh_type"], "unknown")
        base.update({"vehicle": None if kind == "private" else raw["vid"], "simulator_id": raw["vid"], "kind": kind,
                     "road": self._road(raw["road_id"])})
        if topic == "link_energy":
            return {**base, "energy_kwh": raw["link_energy"]}
        # The simulator labels this value as seconds, but it counts ticks.
        seconds = raw["travel_time"] * step
        return {**base, "travel_time_s": seconds, "length_m": raw["length"],
                "speed_mps": raw["length"] / seconds if seconds > 0 else None}

    def _road(self, number):
        """Return the name of a road, or ``junction`` for a connector inside one."""
        if number < 0:
            return "junction"
        if self._roads is None:
            self._roads = _road_names(self._session.config)
        return self._roads[number - 1] if 0 < number <= len(self._roads) else str(number)

    def _write(self, record):
        if self._file is not None:
            self._file.write(json.dumps(record, separators=(",", ":")) + "\n")

    def _on_clock(self, tick):
        """Once per simulated second: notice failures, apply the policy, keep the lag bounded and equip new vehicles."""
        if self._error is not None:
            raise TelemetryError(f"Reading telemetry failed: {self._error}") from self._error
        failed = self._log.new_failures()
        self._failed.update(failed)
        problem = f"the simulator could not deliver {sum(failed.values())} records" if failed else \
            "the broker does not answer" if self._lost else None
        if problem and (not self.outages or self.outages[-1]["last_tick"] is not None):
            self.outages.append({"first_tick": tick, "last_tick": None, "reason": problem})
            if self.on_failure == "stop":
                raise TelemetryError(f"Telemetry failed at tick {tick}: {problem} ({', '.join(self.servers)})")
            warnings.warn(f"Telemetry has a gap from tick {tick}: {problem}. Every record that cannot be delivered slows "
                          "the simulator by up to 0.1 s.", RuntimeWarning, stacklevel=2)
        elif not problem and self.outages and self.outages[-1]["last_tick"] is None:
            self.outages[-1]["last_tick"] = tick
        while self._lag > MAX_LAG and not self._lost and self._thread.is_alive():
            time.sleep(0.01)
        if self.sensor:
            vehicles = set(self._session.snapshot().vehicles)
            if new := sorted(vehicles - self._equipped):
                self._session.update_vehicle_sensor_type([number for _, number in new], self.sensor, [private for private, _ in new])
            self._equipped = vehicles

    def settle(self, timeout_s=None):
        """Wait until every record that the simulator has sent so far is here.

        Call it before a decision that depends on telemetry. Returns False if
        the broker does not answer.
        """
        import kafka
        deadline, before = time.monotonic() + (timeout_s or self.timeout_s), None
        try:
            while (ends := self._ends()) != before:  # The last records may still be on their way.
                if time.monotonic() > deadline:
                    return False
                before = ends
                time.sleep(0.03)
        except kafka.errors.KafkaError:
            return False
        with self._arrived:
            return self._arrived.wait_for(
                lambda: not self._thread.is_alive() or all(self._next[item] >= end for item, end in ends.items()),
                max(0.0, deadline - time.monotonic())) and self._thread.is_alive()

    def _new_epoch(self, session):
        """Mark where the records of the new epoch begin. The clock has not moved yet."""
        self._equipped = set()
        self.settle()
        for partition, offset in list(self._next.items()):
            missing = session.epoch - self._first_epoch - len(self._epochs[partition])
            self._epochs[partition] = self._epochs[partition] + [offset] * missing

    # Results
    # -------

    def records(self, topic=None, *, vehicle=None, since_tick=None, limit=None):
        """Return recent records, oldest first. The file has all of them."""
        chosen = [item for item in list(self._recent)
                  if (topic is None or item["topic"] == topic) and (vehicle is None or item["vehicle"] == vehicle)
                  and (since_tick is None or item["tick"] >= since_tick)]
        return chosen[-limit:] if limit else chosen

    def summary(self):
        """Count what arrived, what was lost and when the broker was away."""
        topics = {topic: {"received": self._counts[topic]["received"], "not_delivered": self._failed[topic],
                          "first_tick": self._ticks.get(topic, (None, None))[0],
                          "last_tick": self._ticks.get(topic, (None, None))[1]} for topic in self.topics}
        return {"servers": self.servers, "service": self.service, "topics": topics, "duplicates": self.duplicates,
                "unreadable": self.unreadable, "waiting": self._lag, "outages": [dict(item) for item in self.outages],
                "complete": not (self.outages or self._failed or self.unreadable or self._lost or self._error)}

    def publish(self, topic, record):
        """Send a record of your own to this broker, for example a derived measure."""
        from .clients.KafkaDataSender import KafkaDataSender
        sender = KafkaDataSender(bootstrap_servers=list(self.servers))
        try:
            sender.send(topic, record)
        finally:
            sender.close()

    # After the run
    # -------------

    def finish(self, record=None):
        """Read what is left after the simulator has stopped, and close the files of this run."""
        if self._thread is None:
            return
        complete = self.settle()
        self._failed.update(self._log.new_failures())
        self._stopping = True
        self._thread.join(self.timeout_s)
        self._thread, self._stopping = None, False
        summary = self.summary()
        summary["complete"] = summary["complete"] and complete
        self._write({"type": "end", **summary})
        if self._file is not None:
            self._file.close()
            self._file = None
        if record is not None:
            record.update(telemetry={"options": self.options(), **summary})

    def close(self):
        """Release the broker. A broker that was already running keeps running."""
        self.finish()
        for resource in (self._probe, self._broker, self._lock):
            if resource is not None:
                _quietly(resource.close)
        self._probe = self._broker = self._lock = self._first = None


def read_records(run_dir, topic=None):
    """Yield the stored records of a run."""
    path = Path(run_dir) / "telemetry" / "records.jsonl"
    if not path.is_file():
        raise TelemetryError(f"No telemetry was recorded in {run_dir}")
    with open(path, encoding="utf-8") as file:
        for line in file:
            record = json.loads(line)
            if "type" not in record and (topic is None or record["topic"] == topic):
                yield record


# Parts
# -----

def _restore(options):
    return Telemetry(**options)


def _quietly(action):
    try:
        action()
    except Exception:
        pass  # Shutting down. The connection may be gone.


def _kafka():
    require("kafka", "kafka", "Telemetry")
    import kafka
    import kafka.admin
    import kafka.errors
    return kafka


def _attempt_limit(client, milliseconds):
    """kafka-python 3 renamed the limit for one connection attempt."""
    for name in ("bootstrap_timeout_ms", "api_version_auto_timeout_ms"):
        if name in client.DEFAULT_CONFIG:
            return {name: milliseconds}
    return {}


def _server_list(servers):
    servers = servers.split(",") if isinstance(servers, str) else list(servers)
    servers = [server.strip() for server in servers if server.strip()]
    for server in servers:
        host, _, port = server.rpartition(":")
        if not host or not port.isdigit():
            raise ConfigurationError(f"Write a Kafka server as host:port, got {server!r}")
    if not servers:
        raise ConfigurationError("servers is empty")
    return servers


def _road_names(config):
    """Road names in the order in which the simulator numbers them, starting at 1."""
    from .maps import read_network
    network = config.input_files().get("network_file") if config else None
    if not network or network.suffix != ".xml":
        return []
    return list(read_network(network).edges)


class _LogWatch:
    """Counts delivery failures in the simulator's log."""

    def __init__(self, path):
        self._path, self._offset = path, 0

    def new_failures(self):
        try:
            with open(self._path, "rb") as file:
                file.seek(self._offset)
                text = file.read()
        except (OSError, TypeError):
            return Counter()
        text = text[:text.rfind(b"\n") + 1]  # Leave a half-written line for next time.
        self._offset += len(text)
        return Counter(topic.decode() for topic in _FAILED_SEND.findall(text))


class _BrokerLock:
    """Keeps two runs on this computer from mixing their records in one broker.

    Records do not name their run. The operating system frees the lock when
    the process ends.
    """

    def __init__(self, servers):
        key = ",".join(sorted(server.replace("localhost", "127.0.0.1") for server in servers))
        path = Path(tempfile.gettempdir()) / f"metsr-kafka-{hashlib.blake2b(key.encode(), digest_size=8).hexdigest()}.lock"
        try:
            self._file = open(path, "a+")
        except PermissionError:
            self._file = open(path)  # Another user created it. Reading is enough for a lock.
        try:
            if os.name == "nt":
                import msvcrt
                self._file.seek(0)
                msvcrt.locking(self._file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self._file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self._file.close()
            raise TelemetryError(
                f"Another run on this computer is using the broker at {', '.join(servers)}. Its records and yours would "
                "mix. Wait for it, or use metsr.Telemetry(service='docker') for a private broker.") from None

    def close(self):
        self._file.close()


class _Broker:
    """A single-node Kafka broker in Docker that only this computer can reach."""

    def __init__(self, image):
        from .ports import free_port
        from .utils.simulation_handles import SimulationLaunchGroup, SimulationLaunchHandle
        port = free_port()
        self.address, self.name = f"127.0.0.1:{port}", f"metsr-kafka-{os.getpid()}-{secrets.token_hex(3)}"
        settings = {
            "KAFKA_NODE_ID": 1, "KAFKA_PROCESS_ROLES": "broker,controller",
            "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
            "KAFKA_LISTENERS": f"PLAINTEXT://0.0.0.0:{port},CONTROLLER://localhost:9093",
            "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://{self.address}",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
            "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": 1,
            "KAFKA_HEAP_OPTS": "-Xmx512M -Xms128M", "CLUSTER_ID": base64.urlsafe_b64encode(uuid.uuid4().bytes)[:22].decode()}
        command = ["docker", "run", "-d", "--rm", "--name", self.name, "--label", "mets-r.hpc.kafka=true",
                   "-p", f"127.0.0.1:{port}:{port}"]
        for key, value in settings.items():
            command += ["-e", f"{key}={value}"]
        try:
            reply = subprocess.run([*command, image], capture_output=True, text=True)
        except FileNotFoundError as exc:
            raise TelemetryError("service='docker' needs Docker, which was not found") from exc
        if reply.returncode:
            raise TelemetryError(f"Docker could not start a Kafka broker: {reply.stderr.strip()}")
        self._handles = SimulationLaunchGroup()
        self._handles.append(SimulationLaunchHandle(
            "docker", command, tempfile.gettempdir(), container_id=reply.stdout.split()[-1], launch_result=reply))
        self._handles.stop_on_crash()

    def running(self):
        reply = subprocess.run(["docker", "inspect", "--format", "{{.State.Running}}", self.name],
                               capture_output=True, text=True)
        return reply.stdout.strip() == "true"

    def log(self):
        reply = subprocess.run(["docker", "logs", "--tail", "5", self.name], capture_output=True, text=True)
        return (reply.stdout + reply.stderr).strip() or "(no log)"

    def close(self):
        self._handles.cleanup()
