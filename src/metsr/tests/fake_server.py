"""A small stand-in for METS-R SIM that needs neither Java nor Docker.

It speaks the message protocol recorded in ``fixtures/protocol.jsonl`` and
moves vehicles along one straight road, 2 m per tick. Faults can be switched on
to test how the client copes with them.
"""

from contextlib import contextmanager
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace
from unittest import mock

from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve

import metsr
from metsr import simulation

FIXTURES = Path(__file__).parent / "fixtures"
METERS_PER_DEGREE = 111_319.5
ROAD, ROAD_END, ROAD_LENGTH, METERS_PER_TICK = "E00_01", "E33_32", 1000.0, 2.0


def recorded():
    """Return the recorded messages as ``(sender, message)`` pairs."""
    with open(FIXTURES / "protocol.jsonl", encoding="utf-8") as file:
        return [(item["from"], item["message"]) for item in map(json.loads, file)]


def _reply(kind, key=None):
    """Return a recorded reply, or the first record in its data."""
    for sender, message in recorded():
        if sender == "server" and message["messageType"] == kind and (key is None or message.get("data")):
            return message["data"][0] if key else message
    raise KeyError(kind)


class FakeSimulator:
    """One server on ``port``. Attributes that start with a fault name change its behavior.

    ``ready_after_s`` delays the first message. ``close_at_tick`` drops the
    connection, and ``freeze_at_tick`` stops answering. ``malformed`` counts
    replies that are not JSON, ``duplicates`` replies that arrive twice, and
    ``lost`` replies that never arrive. ``tick_s`` is wall time per tick.
    ``unknown`` names message types that this server refuses, like an old one.
    """

    def __init__(self, port=0, *, ready_after_s=0.0, tick_s=0.0, close_at_tick=None, freeze_at_tick=None, malformed=0,
                 duplicates=0, lost=0, unknown=()):
        self.ready_after_s, self.tick_s, self.close_at_tick, self.freeze_at_tick = ready_after_s, tick_s, close_at_tick, freeze_at_tick
        self.malformed, self.duplicates, self.lost, self.unknown = malformed, duplicates, lost, set(unknown)
        self.requests, self.run_dir, self.ended, self.failure, self._due = [], None, False, None, 0.0
        self._templates = {"vehicle": _reply("vehicle", "data"), "zone": _reply("zone", "data"), "road": _reply("road", "data"),
                           "stepStatus": _reply("stepStatus"), "request": _reply("request", "data"), "advanceAndSnapshot": _reply("advanceAndSnapshot")}
        self._busy, self._closing = threading.Lock(), threading.Event()
        self._clear()
        self._server = serve(self._session, "127.0.0.1", port, max_size=None)
        self.port = self._server.socket.getsockname()[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def _clear(self):
        self.tick, self.zones, self.vehicles, self.taxis = 0, [], {}, {}
        self.pending_requests = []
        self.journal, self.plan, self.commands = [], [], {}
        self.shared = set()  # (number, private) of vehicles that a co-simulator controls.

    def place(self, meters, vehicle, private=True):
        """Put a vehicle ``meters`` down the road, for tests that need exact positions."""
        fleet = self.vehicles if private else self.taxis
        fleet[vehicle] = {"start": self.tick - meters / METERS_PER_TICK, "to": ROAD_END}

    def happen(self, kind, request, taxi=1, tick=None):
        """Write a ride-hailing event to the journal now, or when ``tick`` has been simulated."""
        event = {"type": kind, "requestID": request, "taxiID": taxi, "zoneID": 1, "originZoneID": 1, "destZoneID": 2}
        if tick is None:
            self.journal.append({**event, "tick": self.tick})
        else:
            self.plan.append({**event, "tick": tick})

    def close(self):
        self._closing.set()
        self._server.shutdown()
        self._thread.join(5)
        if self.failure is not None:
            raise AssertionError(f"The fake simulator has a bug: {self.failure!r}") from self.failure

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    # Protocol
    # --------

    def _session(self, socket):
        if not self._busy.acquire(blocking=False):
            socket.close(4000, "Only one connection allowed")
            return
        try:
            time.sleep(self.ready_after_s)
            self._send(socket, {"messageType": "ready", "status": "ok"})
            for text in socket:
                message = json.loads(text)
                self.requests.append(message)
                handler = None if message["messageType"] in self.unknown else getattr(self, f"_on_{message['messageType']}", None)
                if handler is None:
                    self._send(socket, {"messageType": message["messageType"], "status": "error",
                                        "errorCode": "UNKNOWN_MESSAGE_TYPE",
                                        "message": f"Unknown message type: {message['messageType']}"})
                    continue
                for reply in handler(message):
                    self._send(socket, reply)
                if self.ended:
                    break
        except _Dropped:
            socket.close(1011, "fault")
        except ConnectionClosed:
            pass  # The client went away.
        except Exception as exc:
            self.failure = exc
            raise
        finally:
            self._busy.release()

    def _send(self, socket, reply):
        text = json.dumps(reply)
        if reply["messageType"] not in ("ready", "step"):
            if self.lost:
                self.lost -= 1
                return
            if self.malformed:
                self.malformed -= 1
                socket.send("{not json")
            if self.duplicates:
                self.duplicates -= 1
                socket.send(text)
        socket.send(text)

    def _on_step(self, message):
        count = message["tickCount"]
        yield {"messageType": "step", "requestTick": message["tick"], "tick": self.tick, "tickCount": count,
               "acceptedTickCount": count, "targetTick": self.tick + count, "status": "ok"}
        self._advance(count)
        yield {"messageType": "step", "tick": self.tick, "status": "ok"}

    def _spend(self, seconds):
        """Take this long on average. One short sleep lasts 15.6 ms on Python 3.10 under Windows."""
        now = time.perf_counter()
        self._due = max(self._due, now - 0.02) + seconds
        if self._due > now:
            time.sleep(self._due - now)

    def _advance(self, count):
        for _ in range(count):
            self.tick += 1
            self.journal += [event for event in self.plan if event["tick"] == self.tick]
            if self.tick_s:
                self._spend(self.tick_s)
            if self.tick == self.close_at_tick:
                raise _Dropped
            if self.tick == self.freeze_at_tick:
                self._closing.wait()

    def _on_advanceAndSnapshot(self, message):
        """Apply each command once. Like the real journal, this one is sorted by tick and kind on every read."""
        data, name = message["data"], message["data"]["commandId"]
        if name in self.commands:
            yield {**self.commands[name], "replayed": True}
            return
        reply = {**self._templates["advanceAndSnapshot"], "commandId": name}
        if data["startTick"] != self.tick:
            yield {"messageType": "advanceAndSnapshot", "commandId": name, "status": "error", "message": f"startTick is {data['startTick']} at tick {self.tick}"}
            return
        self._advance(data["tickCount"])
        kinds = ("match", "pickup", "dropoff", "cancellation")
        events = sorted(self.journal, key=lambda event: (event["tick"], kinds.index(event["type"]), event["requestID"]))
        self.commands[name] = {**reply, "startTick": data["startTick"], "finalTick": self.tick, "advancedTicks": data["tickCount"], "nextEventCursor": len(events),
                               "events": [{**event, "cursor": index + 1} for index, event in enumerate(events)][data["eventCursor"]:], "status": "ok"}
        yield self.commands[name]

    def _on_pendingRequests(self, message):
        zone = message.get("data")
        records = [item for item in self.pending_requests if zone is None or item["zoneId"] == zone]
        yield {"messageType": "pendingRequests", "status": "ok", "data": records}

    def _on_request(self, message):
        """Answer for requests from their events. Finished and cancelled ones are gone."""
        records = []
        for request in message["data"]:
            ticks = {event["type"]: event["tick"] for event in self.journal if event["requestID"] == request}
            records.append({"requestId": request, "status": "error"} if {"dropoff", "cancellation"} & set(ticks) else {
                **self._templates["request"], "requestId": request, "originZoneId": 1, "destinationZoneId": 2,
                "matchedTime": ticks.get("match", 0), "pickupTime": ticks.get("pickup", 0)})
        missing = any(record["status"] == "error" for record in records)
        yield {"messageType": "request", "data": records, "status": "partial" if missing else "ok"}

    def _on_tick(self, message):
        yield {"messageType": "tick", "tick": self.tick, "status": "ok"}

    def _on_reset(self, message):
        self._clear()
        yield {"messageType": "reset", "tick": 0, "status": "ok"}

    def _on_save(self, message):
        state = json.dumps([self.tick, self.zones, list(self.vehicles.items())])
        (self.run_dir / message["data"]["path"]).write_text(state, encoding="utf-8")
        yield {"messageType": "save", "path": message["data"]["path"], "status": "ok"}

    def _on_load(self, message):
        state = (self.run_dir / message["data"]["path"]).read_text(encoding="utf-8")
        self.tick, self.zones, vehicles = json.loads(state)
        self.vehicles = dict(map(tuple, vehicles))
        yield {"messageType": "load", "path": message["data"]["path"], "tick": self.tick, "status": "ok"}

    def _on_end(self, message):
        self.ended = True
        yield {"messageType": "end", "status": "ok"}

    def _on_addZone(self, message):
        first = len(self.zones) + 1
        self.zones += [{"x": item["x"], "y": item["y"]} for item in message["data"]]
        yield {"messageType": "addZone", "status": "ok",
               "data": [{"zoneId": first + index, "status": "ok"} for index in range(len(message["data"]))]}

    def _on_generateTripsByRoad(self, message):
        for item in message["data"]:
            self.vehicles[item["vehicleId"]] = {"start": self.tick, "to": item["destinationRoadId"]}
        yield {"messageType": "generateTripsByRoad", "status": "ok",
               "data": [{"vehicleId": item["vehicleId"], "status": "ok"} for item in message["data"]]}

    def _on_updateVehicleSensorType(self, message):
        yield {"messageType": "updateVehicleSensorType", "status": "ok",
               "data": [{"vehicleId": item["vehicleId"], "status": "ok"} for item in message["data"]]}

    def _driving(self, private=True):
        return [identifier for identifier, item in (self.vehicles if private else self.taxis).items()
                if (self.tick - item["start"]) * METERS_PER_TICK < ROAD_LENGTH]

    def _record(self, item):
        vehicle = (self.vehicles if item.get("isPrivate", True) else self.taxis).get(item["vehicleId"])
        if vehicle is None:
            return {"vehicleId": item["vehicleId"], "status": "error"}
        moved = min(ROAD_LENGTH, (self.tick - vehicle["start"]) * METERS_PER_TICK)
        scale = 1 if item.get("transformCoordinates") else METERS_PER_DEGREE
        driving = moved < ROAD_LENGTH
        return {**self._templates["vehicle"], "vehicleId": item["vehicleId"], "x": moved / scale, "y": 0.0,
                "prevX": max(0.0, moved - METERS_PER_TICK) / scale, "prevY": 0.0, "bearing": 90.0, "onRoad": driving,
                "speed": METERS_PER_TICK / 0.2 if driving else 0.0, "state": 8 if driving else -1,
                "segmentId": ROAD if driving else None, "distanceToSegmentEnd": ROAD_LENGTH - moved,
                "totalEnergyConsumed": moved / 1e4, "destinationRoadId": vehicle["to"]}

    def _on_vehicle(self, message):
        if "data" not in message:
            yield {"messageType": "vehicle", "publicVehicleIds": sorted(self.taxis), "privateVehicleIds": sorted(self.vehicles),
                   "status": "ok"}
            return
        records = [self._record(item) for item in message["data"]]
        failed = [record for record in records if record.get("status") == "error"]
        yield {"messageType": "vehicle", "data": records, "status": "partial" if failed else "ok"}

    def _on_onRoadVehicles(self, message):
        yield {"messageType": "onRoadVehicles", "privateVehicleIds": self._driving(),
               "publicVehicleIds": self._driving(False), "status": "ok"}

    def _on_coSimVehicle(self, message):
        yield {"messageType": "coSimVehicle", "status": "ok", "data": [
            {"vehicleId": number, "isPrivate": private, "segmentId": ROAD, "onRoad": True, "status": "ok"} for private in (True, False)
            for number in self._driving(private) if (number, private) in self.shared]}

    def _on_centerLine(self, message):
        lines = {ROAD: [[0.0, 0.0, 0.0], [ROAD_LENGTH / 2, 0.0, 0.0], [ROAD_LENGTH, 0.0, 0.0]],
                 ROAD_END: [[ROAD_LENGTH, 0.0, 0.0], [ROAD_LENGTH, 250.0, 0.0], [ROAD_LENGTH, 500.0, 0.0]]}
        yield {"messageType": "centerLine", "status": "ok", "data": [
            {"segmentId": item["segmentId"], "centerline": [[value / (1 if item["transformCoordinates"] else METERS_PER_DEGREE) for value in point]
                                                            for point in lines[item["segmentId"]]], "status": "ok"} for item in message["data"]]}

    def _on_activeRoads(self, message):
        count = len(self._driving()) + len(self._driving(False))
        yield {"messageType": "activeRoads", "status": "ok", "data": [] if not count else [
            {"segmentId": ROAD, "vehicleCount": count, "queuedVehicleCount": 0, "segmentType": "road", "status": "ok"}]}

    def _on_road(self, message):
        if "data" not in message:
            yield {"messageType": "road", "roadIds": [ROAD, ROAD_END], "status": "ok"}
            return
        yield {"messageType": "road", "status": "ok",
               "data": [{**self._templates["road"], "segmentId": name, "length": ROAD_LENGTH} for name in message["data"]]}

    def _on_zone(self, message):
        if "data" not in message:
            yield {"messageType": "zone", "zoneIds": list(range(1, len(self.zones) + 1)), "status": "ok"}
            return
        yield {"messageType": "zone", "status": "ok",
               "data": [{**self._templates["zone"], "zoneId": item, "x": self.zones[item - 1]["x"] / METERS_PER_DEGREE,
                         "y": self.zones[item - 1]["y"] / METERS_PER_DEGREE} for item in message["data"]]}

    def _on_chargingStation(self, message):
        yield {"messageType": "chargingStation", "chargingStationIds": [], "status": "ok"}

    def _on_stepStatus(self, message):
        driving = self._driving()
        summary = {**self._templates["stepStatus"], "tick": self.tick}
        for name, value in (("vehicleCount", len(driving)), ("meanSpeed", METERS_PER_TICK / 0.2 if driving else 0.0),
                            ("arrivedPrivateTrips", len(self.vehicles) - len(driving))):
            if name in summary:
                summary[name] = value
        yield summary


class _Dropped(Exception):
    """Ends a connection from the server side."""


class FakeHandles(list):
    """What a launcher returns: one handle that stops the fake server."""

    def __init__(self, server, run_dir):
        super().__init__([SimpleNamespace(backend="fake", identifier=f"fake-{server.port}", timings={}, image=None,
                                          sim_dir=str(run_dir))])
        self.server, self.stopped = server, 0

    def stop_on_crash(self):
        return self

    def cleanup(self):
        self.stopped += 1
        self.server.close()


@contextmanager
def fake_simulators(**faults):
    """Let ``metsr.launch`` start fake servers. Yields the list of started ones."""
    started = []

    def start(config, run_dir, backend, port, telemetry=None):
        server = FakeSimulator(port, **faults)
        started.append(server)
        server.run_dir, server.handles = Path(run_dir), FakeHandles(server, run_dir)
        server.environment = telemetry.environment() if telemetry is not None else {}
        return SimpleNamespace(metsr_host="localhost", **{key: value for key, value in config.settings.items()
                                                          if key != "metsr_host"}), server.handles

    assert metsr.launch is simulation.launch, "a second copy of the module would start real simulators"
    with mock.patch.object(simulation, "_start_server", start):
        try:
            yield started
        finally:
            for server in started:
                if not server.handles.stopped:
                    server.close()
