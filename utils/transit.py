"""Shared transit planning and demand orchestration for the local demos.

METS-R owns movement, boarding and service outcomes. Preview mode only previews
the plan and injected demand; it deliberately never fabricates service scores.
"""
from __future__ import annotations

import copy
import math
import random
import threading
import xml.etree.ElementTree as ET
from pathlib import Path

from utils.transit_routes import fixed_route_paths

# Passengers per taxi in METS-R SIM (ElectricTaxi.MAX_PASSENGERS).
TAXI_CAPACITY = 4


def mounted_network_path(network, config, repo_root=None):
    """Translate a host SUMO path to the launcher's data mount namespace."""
    root = Path(repo_root) if repo_root else Path(__file__).resolve().parents[1]
    data_source = Path(getattr(config, "thin_run_data_source", None) or root / "data").resolve()
    try:
        relative = Path(network).resolve().relative_to(data_source)
    except ValueError as exc:
        raise ValueError("--launch requires the network inside the configured thin_run_data_source "
                         f"({data_source}); place the inputs there or attach to a prepared SIM") from exc
    return "data/" + relative.as_posix()


def records(response):
    if not isinstance(response, dict) or response.get("status") in {"error", "failed"}:
        raise RuntimeError(f"METS-R query failed: {response}")
    data = response.get("data")
    if not isinstance(data, list) or any(not isinstance(r, dict) or r.get("status") in {"error", "failed"} for r in data):
        raise RuntimeError(f"METS-R returned malformed or failed records: {response}")
    return data


def fleet_ids(response, key):
    if not isinstance(response, dict) or response.get("status") in {"error", "failed", "partial"} or not isinstance(response.get(key), list):
        raise RuntimeError(f"METS-R did not return a valid {key} fleet index: {response}")
    return response[key]


def checked(response):
    """Fail visibly on partial command success; never silently retry mutations."""
    bad = [r for r in records(response) if r.get("status", "ok") != "ok"]
    if response.get("status", "ok") != "ok" or bad:
        raise RuntimeError(f"METS-R command was not fully accepted: {response}")
    return response


def positive_int(value, name, maximum=100000):
    if isinstance(value, bool) or int(value) != float(value) or not 1 <= int(value) <= maximum:
        raise ValueError(f"{name} must be an integer between 1 and {maximum}")
    return int(value)


def finite(value, name):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def validate_demand_seed(value):
    """Use a JSON/browser-safe integer seed, including zero."""
    message = "Demand seed must be an integer between 0 and 4294967295"
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(message) from None
    if isinstance(value, bool) or not number.is_integer() or not 0 <= number <= 4294967295:
        raise ValueError(message)
    return int(number)


def load_network(filename):
    """Read driveable SUMO edge geometry without loading a large XML tree."""
    roads = []
    offset = (0.0, 0.0)
    connections = {}
    for _, element in ET.iterparse(filename, events=("end",)):
        if element.tag == "location":
            offset = tuple(float(v) for v in element.get("netOffset", "0,0").split(",")[:2])
        if element.tag == "connection":
            connections.setdefault(element.get("from"), set()).add(element.get("to"))
            element.clear()
        if element.tag != "edge":
            continue
        if not element.get("id", "").startswith(":"):
            for lane in element.findall("lane"):
                allowed = lane.get("allow", "").split()
                denied = lane.get("disallow", "").split()
                if (allowed and "bus" not in allowed and "passenger" not in allowed) or "all" in denied:
                    continue
                shape = [[float(v) for v in point.split(",")[:2]] for point in lane.get("shape", "").split()]
                # SIM removes SUMO's normalization offset before transforming.
                # add_zone(transform_coord=True) and query_vehicle(...True) use
                # those de-offset coordinates, not raw normalized lane shapes.
                shape = [[point[0] - offset[0], point[1] - offset[1]] for point in shape]
                if len(shape) >= 2:
                    roads.append({"id": element.get("id"), "shape": shape})
                    break
        element.clear()
    if not roads:
        raise ValueError(f"No driveable roads found in {filename}")
    ids = {r["id"] for r in roads}
    has_incoming = set()
    for road in roads:
        road["next"] = sorted(connections.get(road["id"], set()) & ids)
        has_incoming.update(target for target in road["next"] if target != road["id"])
    # Keep boundary/dead-end roads for drawing and routing, but do not place stops
    # there. Count connections to other driveable roads, excluding self-loops.
    for road in roads:
        road["stop_eligible"] = (road["id"] in has_incoming
                                 and any(target != road["id"] for target in road["next"]))
    return roads


def preview_roads():
    """Schematic fallback, never used to command a live simulator."""
    return [{"id": f"preview-{i}", "shape": [[x, y], [x + 500, y + 40]], "stop_eligible": True}
            for i, (x, y) in enumerate(((0, 0), (500, 40), (1000, 80), (1500, 120)))]


class TransitService:
    def __init__(self, client=None, city="Birmingham", step_size=0.2,
                 visualizer=None, network_file=None, default_taxi_count=8, demand_seed=42,
                 refresh_interval_seconds=30, fixed_routes=False):
        self.client, self.city, self.visualizer = client, city, visualizer
        self.default_demand_seed = validate_demand_seed(demand_seed)
        # A private generator keeps demand independent of Scenic/SIM randomness,
        # UI refreshes, and the size or number of simulation steps requested.
        self._demand_rng = random.Random(self.default_demand_seed)
        self.default_taxi_count = (0 if default_taxi_count == 0 else
                                   positive_int(default_taxi_count, "default_taxi_count", 1000))
        self.step_size = finite(step_size, "step_size")
        if self.step_size <= 0:
            raise ValueError("step_size must be positive")
        self.refresh_interval_seconds = finite(refresh_interval_seconds, "refresh_interval_seconds")
        if self.refresh_interval_seconds < self.step_size:
            raise ValueError("Refresh interval must be at least one simulator tick")
        # step() may call dispatch() while it holds the service lock.
        self.lock = threading.RLock()
        self.mode = "live" if client is not None else "preview"
        if network_file and Path(network_file).is_file():
            self.roads = load_network(network_file)
            self.network_label = str(network_file)
        elif client is not None:
            raise FileNotFoundError(f"SUMO network required for live stop planning: {network_file}")
        else:
            self.roads = preview_roads()
            self.network_label = f"Schematic preview: {city} network files unavailable"
        self.road_index = {r["id"]: r for r in self.roads}
        # Schematic previews have no directed topology to compile into paths.
        self.fixed_routes = bool(fixed_routes and all("next" in r for r in self.roads))
        stop_roads = [road for road in self.roads if road["stop_eligible"]]
        if not stop_roads:
            raise ValueError("No roads have both incoming and outgoing connections for transit stops.")

        # Demand starts at zero elapsed seconds even if the simulator has already advanced.
        self.tick = int(getattr(client, "current_tick", 0) or 0)
        self.start_tick = self.tick
        self.deployed = False
        self.deployment_started = False

        self.generated_passengers = 0
        self.generated_requests = 0
        self._request_modes = {}
        self._uniform_due = 0.0
        self._uniform_batches = 0
        self._event_index = 0
        self._demand_started = False

        self.selected_vehicle = None
        self.history = []
        self._warnings = []
        self._latest = None
        self._baseline = {}

        # Seed an editable starter route from roads eligible for stops.
        chosen = [stop_roads[round(i * (len(stop_roads) - 1) / 3)] for i in range(4)]
        # Prefer a real connected chain over roads scattered over the whole city.
        for start in stop_roads:
            chain, seen = [start], {start["id"]}
            while len(chain) < 12:
                options = [self.road_index[r] for r in chain[-1].get("next", [])
                           if r not in seen and self.road_index[r]["stop_eligible"]]
                if not options:
                    break
                next_road = max(options, key=lambda r: len(r.get("next", [])))
                chain.append(next_road)
                seen.add(next_road["id"])
            if len(chain) >= 10:
                chosen = [chain[i] for i in (0, 3, 6, 9)]
                break
        self.stops = [{"id": f"stop-{i + 1}", "name": f"Stop {i + 1}",
                       "road_id": r["id"], "x": r["shape"][0][0], "y": r["shape"][0][1],
                       "zone_id": None, "waiting": 0, "bus_waiting": 0} for i, r in enumerate(chosen)]
        self.lines = [{"id": "line-1", "name": "City connector", "stops": [s["id"] for s in self.stops],
                       "buses": 2, "headway_seconds": 600, "runs": 12}]
        self.demand = {"mode": "uniform", "interval_seconds": 60, "bus_passengers_per_od": 1,
                       "taxi_passengers_per_od": 1, "max_wait_seconds": 600,
                       "seed": self.default_demand_seed}

    @property
    def elapsed(self):
        return (self.tick - self.start_tick) * self.step_size

    def set_scenario(self, scenario):
        with self.lock:
            if self.deployment_started:
                raise ValueError("This plan is already applied. Restart the demo with a fresh simulator to edit stops or lines.")
            stops, lines = copy.deepcopy(scenario.get("stops", [])), copy.deepcopy(scenario.get("lines", []))
            if not 2 <= len(stops) <= 100:
                raise ValueError("A scenario needs 2–100 stops")
            ids = set()
            for stop in stops:
                stop_id = str(stop.get("id", "")).strip()
                if not stop_id or stop_id in ids:
                    raise ValueError("Stop IDs must be unique and nonempty")
                ids.add(stop_id)
                stop["id"] = stop_id
                stop["name"] = str(stop.get("name", stop_id))[:100]
                if stop.get("road_id") not in self.road_index:
                    raise ValueError(f"Unknown road for stop {stop_id}: {stop.get('road_id')}")
                if not self.road_index[stop["road_id"]]["stop_eligible"]:
                    raise ValueError(f"Road {stop['road_id']} for stop {stop_id} must have both "
                                     "incoming and outgoing connections. Choose a connected road.")
                stop["x"], stop["y"] = finite(stop["x"], "x"), finite(stop["y"], "y")
                stop["zone_id"], stop["waiting"], stop["bus_waiting"] = None, 0, 0
            line_ids = set()
            for line in lines:
                if not line.get("id") or line["id"] in line_ids:
                    raise ValueError("Line IDs must be unique and nonempty")
                line_ids.add(line["id"])
                if len(line.get("stops", [])) < 2 or any(s not in ids for s in line["stops"]):
                    raise ValueError("Each line needs at least two valid stops")
                if len(set(line["stops"])) != len(line["stops"]):
                    raise ValueError("Use each stop once per directional line; add a return line separately")
                line["name"] = str(line.get("name", line["id"]))[:100]
                line["buses"] = positive_int(line.get("buses", 2), "buses", 100)
                line["runs"] = positive_int(line.get("runs", 12), "runs", 1000)
                line["headway_seconds"] = finite(line.get("headway_seconds", 600), "headway_seconds")
                if line["headway_seconds"] < self.step_size:
                    raise ValueError("Headway must be at least one simulation tick")
            if not lines or len(lines) > 30:
                raise ValueError("Create between 1 and 30 lines")
            if self.fixed_routes:
                for line in lines:
                    fixed_route_paths(line, stops, self.road_index)
            previous_stops, previous_lines = self.stops, self.lines
            self.stops, self.lines = stops, lines
            if self.demand.get("mode") == "events":
                # Validate event references against the replacement plan atomically.
                try:
                    self.set_demand(self.demand)
                except Exception:
                    self.stops, self.lines = previous_stops, previous_lines
                    raise
            self._latest = None
            return self.state()

    def set_demand(self, demand):
        with self.lock:
            if self._demand_started:
                raise ValueError("Demand has already started. Restart the demo to change the demand experiment.")
            candidate = copy.deepcopy(demand)
            ids = {s["id"] for s in self.stops}
            mode = candidate.get("mode")
            if mode == "uniform":
                candidate["interval_seconds"] = finite(candidate.get("interval_seconds", 60), "interval_seconds")
                if candidate["interval_seconds"] < self.step_size:
                    raise ValueError("Demand interval must be at least one tick")
                for key in ("bus_passengers_per_od", "taxi_passengers_per_od"):
                    value = candidate.get(key, 1)
                    count = finite(value, key)
                    if isinstance(value, bool) or not 0 <= count <= 100:
                        raise ValueError(f"{key} must be between 0 and 100")
                    candidate[key] = count
                candidate["seed"] = validate_demand_seed(candidate.get("seed", self.default_demand_seed))
            elif mode == "events":
                events = candidate.get("events", [])
                if not isinstance(events, list) or len(events) > 10000:
                    raise ValueError("events must be a list of at most 10,000 entries")
                valid_bus_pairs = {(a, b) for a, b, _ in self._bus_pairs()}
                for event in events:
                    event["time_seconds"] = finite(event.get("time_seconds", 0), "time_seconds")
                    if event["time_seconds"] < 0:
                        raise ValueError("Event times must be nonnegative")
                    if event.get("origin") not in ids or event.get("destination") not in ids or event["origin"] == event["destination"]:
                        raise ValueError("Events need distinct, existing origin/destination stop IDs")
                    if event.get("mode") not in {"bus", "taxi"}:
                        raise ValueError("Event mode must be bus or taxi")
                    if event["mode"] == "bus" and (event["origin"], event["destination"]) not in valid_bus_pairs:
                        raise ValueError("Bus demand must follow an existing line's stop order")
                    event["passengers"] = positive_int(event.get("passengers", 1), "passengers", 100)
                candidate["events"] = sorted(events, key=lambda e: e["time_seconds"])
            else:
                raise ValueError("Demand mode must be uniform or events")
            candidate["max_wait_seconds"] = finite(candidate.get("max_wait_seconds", 600), "max_wait_seconds")
            if candidate["max_wait_seconds"] <= 0:
                raise ValueError("max_wait_seconds must be positive")
            self.demand = candidate
            self._uniform_due, self._event_index = 0.0, 0
            self._uniform_batches = 0
            if mode == "uniform":
                self._demand_rng = random.Random(candidate["seed"])
            return self.state()

    def _bus_pairs(self):
        seen = set()
        for line in self.lines:
            for i, origin in enumerate(line["stops"]):
                for destination in line["stops"][i + 1:]:
                    if (origin, destination) not in seen:
                        seen.add((origin, destination))
                        yield origin, destination, line["id"]

    def _validate_new_routes(self):
        """Check for route-name collisions before any creation command is sent."""
        if not self.client:
            return
        response = self.client.query_bus_route()
        names = response.get("routeNames") if isinstance(response, dict) else None
        if (not isinstance(names, list) or any(not isinstance(name, str) for name in names)
                or response.get("status") in {"error", "failed", "partial"}):
            raise RuntimeError(f"METS-R did not return a valid bus route index: {response}")
        planned_names = [line["id"] for line in self.lines]
        if self.fixed_routes:
            planned_names += [self._holding_route_name(line) for line in self.lines]
        if len(set(planned_names)) != len(planned_names):
            raise ValueError("Line IDs conflict with reserved bus holding-route names")
        conflicts = [name for name in planned_names if name in names]
        if conflicts:
            raise ValueError(
                f"METS-R already contains bus route(s): {', '.join(conflicts)}. "
                "The connected simulator is not fresh. Restart the dashboard with "
                "a fresh simulator before applying this plan; no new zones were created."
            )

    def _validate_route_connectivity(self):
        """Reject disconnected stop sequences while the plan is still editable."""
        # The schematic fallback has no SUMO topology to validate.
        if any("next" not in road for road in self.roads):
            return
        by_id = {stop["id"]: stop for stop in self.stops}
        checked_pairs = set()
        for line in self.lines:
            for origin_id, destination_id in zip(line["stops"], line["stops"][1:]):
                origin, destination = by_id[origin_id], by_id[destination_id]
                source, target = origin["road_id"], destination["road_id"]
                if (source, target) in checked_pairs:
                    continue
                visited, pending = {source}, [source]
                while pending and target not in visited:
                    for road_id in self.road_index[pending.pop()]["next"]:
                        if road_id not in visited:
                            visited.add(road_id)
                            pending.append(road_id)
                if target not in visited:
                    raise ValueError(
                        f"Line {line['name']!r} ({line['id']}) has no directed road path "
                        f"from {origin['name']} ({origin_id}, road {source}) "
                        f"to {destination['name']} ({destination_id}, road {target}). "
                        "Move a stop to a reachable road or change the stop order, "
                        "then apply again. No simulator changes were made."
                    )
                checked_pairs.add((source, target))

    @staticmethod
    def _holding_route_name(line):
        return f"__transit_start__{line['id']}"

    def deploy(self, taxi_count=None):
        with self.lock:
            if self.deployment_started:
                raise ValueError("Plan was already applied or partially applied. Restart with a fresh simulator; commands will not be duplicated.")
            if taxi_count is None:
                taxi_count = self.default_taxi_count
            taxi_count = 0 if taxi_count == 0 else positive_int(taxi_count, "taxi_count", 1000)
            self._validate_new_routes()
            self._validate_route_connectivity()
            paths_by_line = ({line["id"]: fixed_route_paths(line, self.stops, self.road_index)
                              for line in self.lines} if self.fixed_routes else {})
            self.deployment_started = True
            # Keep partial application visible; these APIs are not transactional.
            if self.client:
                # The first addZone call replaces the blank network's meta-zone
                # and refreshes road/zone assignment. Create all stops in that
                # same call so every road is assigned against the complete set.
                result = checked(self.client.add_zone(
                    [s["x"] for s in self.stops], [s["y"] for s in self.stops],
                    capacity=[10000] * len(self.stops), zone_type=[0] * len(self.stops),
                    transform_coord=True))
                added = records(result)
                if len(added) != len(self.stops) or any("zoneId" not in r for r in added):
                    raise RuntimeError("METS-R did not return one zone ID per requested stop")
                for stop, zone in zip(self.stops, added):
                    stop["zone_id"] = zone["zoneId"]
                by_id = {s["id"]: s for s in self.stops}
                for line in self.lines:
                    route_stops = [by_id[s] for s in line["stops"]]
                    if self.fixed_routes:
                        # METS-R accepts N-1 explicit paths for N scheduled stops.
                        # Repeat the first stop only in the native timetable so
                        # the displayed return leg also has an explicit path.
                        route_stops = route_stops + route_stops[:1]
                        checked(self.client.add_bus_route(line["id"], [s["zone_id"] for s in route_stops],
                                                          [s["road_id"] for s in route_stops],
                                                          paths=paths_by_line[line["id"]]))
                    else:
                        checked(self.client.add_bus_route(line["id"], [s["zone_id"] for s in route_stops],
                                                          [s["road_id"] for s in route_stops]))
                        checked(self.client.add_bus(line["id"], line["buses"]))
                    departures = [self.tick + 1 + round(i * line["headway_seconds"] / self.step_size)
                                  for i in range(line["runs"])]
                    # departureTicks is a per-stop timetable for ONE run,
                    # not a list of independent departures. Repeating the
                    # earliest departure at each stop imposes no artificial
                    # dwell; SIM's actual travel/boarding time governs arrival.
                    checked(self.client.add_bus_run(
                        [line["id"]] * len(departures),
                        [[departure] * len(route_stops) for departure in departures]))
                    if self.fixed_routes:
                        # Native addBus initially drives its constructor route
                        # without the scheduled paths. A one-stop holding route
                        # makes it pick up a queued, pinned run at the origin
                        # before beginning its first service circuit.
                        holding_name = self._holding_route_name(line)
                        first = route_stops[0]
                        checked(self.client.add_bus_route(holding_name, [first["zone_id"]], [first["road_id"]]))
                        checked(self.client.add_bus(holding_name, line["buses"]))
                for i, stop in enumerate(self.stops):
                    count = taxi_count // len(self.stops) + int(i < taxi_count % len(self.stops))
                    if count:
                        checked(self.client.add_taxi(stop["zone_id"], count))
                zones = records(self.client.query_zone([s["zone_id"] for s in self.stops]))
                self._baseline = {z["zoneId"]: z for z in zones if "zoneId" in z}
            else:
                for i, stop in enumerate(self.stops):
                    stop["zone_id"] = i + 1
            self.deployed = True
            return self.snapshot()

    def step(self, seconds=None, auto_dispatch=True):
        with self.lock:
            if not self.deployed:
                raise ValueError("Apply the plan before advancing simulation")
            seconds = finite(self.refresh_interval_seconds if seconds is None else seconds, "seconds")
            if not self.step_size <= seconds <= 3600:
                raise ValueError("Advance between one tick and 3600 seconds")
            self._demand_started = True
            target = self.tick + max(1, round(seconds / self.step_size))
            while self.tick < target:
                self._inject_due()
                if auto_dispatch:
                    self.dispatch()
                if self.demand["mode"] == "uniform":
                    due = self._uniform_due
                else:
                    events = self.demand["events"]
                    due = events[self._event_index]["time_seconds"] if self._event_index < len(events) else math.inf
                # Refresh/dispatch at the demo's cadence, stopping earlier for demand.
                chunk = min(target - self.tick, max(1, round(self.refresh_interval_seconds / self.step_size)))
                if math.isfinite(due):
                    chunk = min(chunk, max(1, math.ceil((due - self.elapsed) / self.step_size - 1e-8)))
                if self.visualizer and hasattr(self.visualizer, "advance_ticks"):
                    self.visualizer.advance_ticks(chunk)
                elif self.client:
                    self.client.tick(chunk)
                self.tick = int(self.client.current_tick) if self.client else self.tick + chunk
                self.snapshot()
            return self.state()

    def _inject_due(self):
        if self.demand["mode"] == "events":
            events = self.demand["events"]
            while self._event_index < len(events) and events[self._event_index]["time_seconds"] <= self.elapsed + 1e-8:
                event = events[self._event_index]
                # Advance cursor before mutation so an uncertain failure cannot duplicate demand.
                self._event_index += 1
                self._inject(event)
        elif self._uniform_due <= self.elapsed + 1e-8:
            self._uniform_due += self.demand["interval_seconds"]
            self._uniform_batches += 1
            pairs = list(self._bus_pairs())
            for mode in ("bus", "taxi"):
                expected = self.demand[f"{mode}_passengers_per_od"]
                whole = math.floor(expected)
                fraction = expected - whole
                mode_pairs = pairs if mode == "bus" else [(a["id"], b["id"], None) for a in self.stops for b in self.stops if a != b]
                if expected:
                    for origin, destination, _ in mode_pairs:
                        # Stochastic rounding with one uniform draw per pair:
                        # 0.25 -> 0/1 passengers; 1.25 -> 1/2. Integer demand
                        # preserves the existing one-request/party behavior.
                        count = whole + int(fraction > 0 and self._demand_rng.random() < fraction)
                        if count:
                            self._inject({"origin": origin, "destination": destination,
                                          "mode": mode, "passengers": count})

    def _inject(self, event):
        stops = {s["id"]: s for s in self.stops}
        origin, destination = stops[event["origin"]], stops[event["destination"]]
        passengers = event["passengers"]
        parties = [passengers]
        if event["mode"] == "taxi":
            # METS-R refuses to dispatch a taxi to a party which does not fit in it.
            parties = [min(TAXI_CAPACITY, passengers - start) for start in range(0, passengers, TAXI_CAPACITY)]
        if self.client:
            wait = max(1, round(self.demand["max_wait_seconds"] / self.step_size))
            add_requests = self.client.add_bus_requests if event["mode"] == "bus" else self.client.add_taxi_requests
            for party in parties:
                response = checked(add_requests(origin["zone_id"], destination["zone_id"],
                                                party, max_waiting_time=wait))
                for record in records(response):
                    if "requestId" in record:
                        self._request_modes[record["requestId"]] = event["mode"]
        else:
            origin["waiting"] += passengers
            if event["mode"] == "bus":
                origin["bus_waiting"] = origin.get("bus_waiting", 0) + passengers
        self.generated_passengers += passengers
        self.generated_requests += len(parties)

    def dispatch(self):
        """Greedy available-taxi dispatch of this demo's pending taxi requests."""
        with self.lock:
            if not self.client:
                return self.state()
            available = records(self.client.query_available_taxis())
            pending = [r for r in records(self.client.query_pending_requests())
                       if self._request_modes.get(r.get("requestId")) == "taxi"]
            for request in pending:
                if not available:
                    break
                origin = request.get("originZoneId", request.get("zoneId"))
                # Prefer same-zone vehicles, then let SIM validate the next available taxi.
                index = next((i for i, taxi in enumerate(available) if taxi.get("zoneId") == origin), 0)
                taxi = available.pop(index)
                checked(self.client.dispatch_taxi(taxi["taxiId"], request["requestId"], origin_zone_id=origin))
            return self.state()

    def snapshot(self):
        with self.lock:
            buses, taxis, pending = [], [], []
            metrics = {"generated_passengers": self.generated_passengers, "generated_requests": self.generated_requests,
                       "completed_passengers": None, "abandoned_passengers": None, "service_percent": None,
                       "pending_passengers": sum(s["waiting"] for s in self.stops), "mean_pending_wait_seconds": None}
            if self.client:
                self.tick = int(self.client.current_tick)
                zone_ids = [s["zone_id"] for s in self.stops if s["zone_id"] is not None]
                zones = records(self.client.query_zone(zone_ids)) if zone_ids else []
                pending = [r for r in records(self.client.query_pending_requests())
                           if r.get("originZoneId", r.get("zoneId")) in zone_ids]
                for stop in self.stops:
                    stop["waiting"] = sum(r.get("passengerCount", 1) for r in pending
                                          if r.get("originZoneId", r.get("zoneId")) == stop["zone_id"])
                    stop["bus_waiting"] = sum(r.get("passengerCount", 1) for r in pending
                                              if r.get("originZoneId", r.get("zoneId")) == stop["zone_id"]
                                              and (self._request_modes.get(r.get("requestId")) == "bus" or r.get("busRoute", -1) >= 0))
                bus_ids = fleet_ids(self.client.query_bus(), "busIds")
                buses = records(self.client.query_bus(bus_ids)) if bus_ids else []
                taxis = self.client.query_ride_hailing_snapshot(field_mask=["state", "currentZoneId"])
                if not isinstance(taxis, dict) or taxis.get("status") in {"error", "failed"} or not isinstance(taxis.get("taxis"), list):
                    raise RuntimeError(f"METS-R did not return a valid ride-hailing snapshot: {taxis}")
                taxi_records = records({"data": taxis["taxis"]})
                # One batched position query for the entire fleet. Taxi queries
                # use SIM coordinates; the map needs de-offset SUMO coordinates,
                # exactly like buses. Never substitute an invented stop position.
                vehicle_ids = bus_ids + [taxi["taxiId"] for taxi in taxi_records]
                if vehicle_ids:
                    positions = {r.get("vehicleId"): r for r in records(
                        self.client.query_vehicle(vehicle_ids, transform_coords=True))}
                    buses = [{**bus, **positions.get(bus.get("busId"), {})} for bus in buses]
                    taxis["taxis"] = [{**taxi, **positions.get(taxi["taxiId"], {})}
                                      for taxi in taxi_records]
                if {z.get("zoneId") for z in zones} != set(zone_ids):
                    raise RuntimeError("METS-R zone snapshot omitted one or more demo zones")
                def counter_delta(fields):
                    if not zones or any(field not in z or field not in self._baseline.get(z.get("zoneId"), {}) for z in zones for field in fields):
                        warning = "Simulator did not provide cumulative passenger counters; unsupported scores are unavailable."
                        if warning not in self._warnings:
                            self._warnings.append(warning)
                        return None
                    return sum(z[field] - self._baseline[z["zoneId"]][field] for z in zones for field in fields)
                completed = counter_delta(("dropoffBusPassengers", "dropoffTaxiPassengers"))
                abandoned = counter_delta(("leftBusPassengers", "leftTaxiPassengers"))
                wait_records = [r for r in pending if "currentWaitingTime" in r]
                waiting = sum(r.get("passengerCount", 1) for r in pending)
                metrics.update(completed_passengers=completed, abandoned_passengers=abandoned,
                               pending_passengers=waiting,
                               service_percent=100 * completed / self.generated_passengers if self.generated_passengers and completed is not None else None,
                               mean_pending_wait_seconds=(sum(r["currentWaitingTime"] for r in wait_records) * self.step_size / len(wait_records)) if wait_records else None)
            self._latest = {"buses": buses, "taxis": taxis, "metrics": metrics}
            sample = {"tick": self.tick, "seconds": self.elapsed, **metrics}
            if not self.history or self.history[-1]["tick"] != self.tick:
                self.history.append(sample)
            else:
                self.history[-1] = sample
            if self.visualizer:
                self.visualizer.on_snapshot(self.state())
            return self.state()

    def select_vehicle(self, vehicle_id):
        # Selection uses the last completed snapshot and never calls METS-R.
        # It must remain available while the simulation thread holds its lock.
        if vehicle_id is not None:
            vehicle_id = int(vehicle_id)
            valid = {b.get("busId") for b in (self._latest or {}).get("buses", [])}
            if vehicle_id not in valid:
                raise ValueError("Select a bus in the current fleet")
        if self.visualizer:
            self.visualizer.select_vehicle(vehicle_id)
        self.selected_vehicle = vehicle_id
        return {"selected_vehicle": vehicle_id}

    def state(self):
        with self.lock:
            result = {"city": self.city, "mode": self.mode, "tick": self.tick, "seconds": self.elapsed,
                      "default_taxi_count": self.default_taxi_count,
                      "step_size": self.step_size, "deployed": self.deployed,
                      "refresh_interval_seconds": self.refresh_interval_seconds,
                      "fixed_routes": self.fixed_routes,
                      "deployment_started": self.deployment_started, "demand_started": self._demand_started,
                      "demand_batches": self._uniform_batches,
                      "network_label": self.network_label, "stops": copy.deepcopy(self.stops),
                      "lines": copy.deepcopy(self.lines), "demand": copy.deepcopy(self.demand),
                      "selected_vehicle": self.selected_vehicle, "warnings": list(self._warnings),
                      "history": copy.deepcopy(self.history[-1000:]), **copy.deepcopy(self._latest or {})}
            if self.visualizer and hasattr(self.visualizer, "state"):
                result["visualization"] = self.visualizer.state()
            return result

    def export(self):
        with self.lock:
            return {"schema_version": 1, "state": self.state(), "history": copy.deepcopy(self.history),
                    "score_definition": "Completed passengers / generated passengers × 100. Pending wait is request-weighted, seconds. Preview scores are unavailable."}

    def camera_preview(self, after=None):
        # Camera reads remain responsive during a long advance(), which holds
        # the experiment lock. The visualizer owns its immutable sensor frames.
        if self.visualizer and hasattr(self.visualizer, "camera_preview"):
            return self.visualizer.camera_preview(after)
        return {"available": False, "frame": None,
                "message": "CARLA view requires a live transit_cosim session. Preview shows the service network only."}

    def close(self):
        if self.visualizer:
            self.visualizer.close()
