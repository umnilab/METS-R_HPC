"""Opt-in live integration check; starts and cleans up its own Docker container.

Run from the repository root: python clients/tests/smoke_latest_sim.py
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import time
import traceback
import xml.etree.ElementTree as ET

from websockets.sync.client import connect

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from clients.METSRClient import METSRClient
from utils.configuration import read_run_config
from utils.simulation_commands import DEFAULT_METSR_SIM_IMAGE
from utils.simulation_launch import run_simulation_in_docker
from utils.simulation_setup import prepare_sim_dirs


def docker(*args):
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=60)


def records(response):
    if response.get("status") != "ok":
        raise AssertionError(f"Request failed: {response}")
    rows = response.get("data", [])
    for row in rows:
        if not isinstance(row, dict) or row.get("status", "ok") != "ok":
            raise AssertionError(f"Record failed: {row}")
    return rows


def exercise_positions(client, vehicle):
    """Check three references for the same vehicle at a single tick."""
    refs = ["frontBumper", "center", "rearBumper"]
    ids = [vehicle["vehicleId"]] * len(refs)
    poses = records(client.query_vehicle(ids, private_veh=True, pos_ref=refs))
    routes = records(client.query_vehicle_route(ids, private_veh=True, pos_ref=refs))
    assert vehicle["pos_ref"] == "frontBumper"
    assert [row["pos_ref"] for row in poses] == refs
    assert [row["pos_ref"] for row in routes] == refs
    for fraction, pose, route in zip((0, 0.5, 1), poses, routes):
        distance = vehicle["distanceToSegmentEnd"] + fraction * vehicle["vehicleLength"]
        assert math.isclose(pose["distanceToSegmentEnd"], distance, abs_tol=1e-6)
        assert math.isclose(route["distanceToSegmentEnd"], distance, abs_tol=1e-6)
    return poses


def exercise_visualization(client, config, report):
    """Receive and decode a real v9 frame through the client's WebSocket server."""
    vehicle = records(client.query_vehicle(900001, private_veh=True))[0]
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    info = client.start_viz(
        host="127.0.0.1", server_port=port, include_public=False,
        private_vehicle_ids=[900001], include_links=True,
    )
    with connect(info["url"], open_timeout=5) as websocket:
        message = json.loads(websocket.recv(timeout=5))
        assert message["type"] == "manifest"
        manifest = message["manifest"]
        assert manifest["version"] == 9
        assert manifest["vehicleRoadIdEncoding"] == "simulationSegmentId"
        rendered = client.render()
        metadata = json.loads(websocket.recv(timeout=5))
        assert metadata["type"] == "chunkMeta"
        packet = websocket.recv(timeout=5)
        assert isinstance(packet, bytes)
    client.stop_viz_stream()
    magic, version, *_ = struct.unpack_from(">4siiddii", packet)
    assert (magic, version) == (b"MRTB", 9)
    assert struct.unpack_from(">i", packet, 36)[0] == rendered["tick"]
    offset = 36 + 15 * 4
    assert struct.unpack_from(">ii", packet, offset) == (0, 1)  # GV, private EV counts
    offset += 8
    ev = struct.unpack_from(">5i2f2i2f2i", packet, offset)
    assert ev[0] == 900001
    assert math.isclose(ev[9], vehicle["battery"], rel_tol=1e-6)
    assert math.isclose(ev[10], vehicle["totalEnergyConsumed"], abs_tol=1e-6)
    assert ev[11] == vehicle.get("roadId", -1)
    assert ev[12] == vehicle["tripNumber"]
    offset += 52
    assert struct.unpack_from(">5i", packet, offset) == (0, 0, 0, 0, 0)
    offset += 20
    link_count = struct.unpack_from(">i", packet, offset)[0]
    offset += 4
    assert link_count == rendered["link_count"] and link_count > 0
    link_ids = []
    for _ in range(link_count):
        road_index, *_ = struct.unpack_from(">iififii", packet, offset)
        link_ids.append(manifest["roadIdDictionary"][road_index])
        offset += 28
    assert vehicle["segmentId"] in link_ids
    assert struct.unpack_from(">4i", packet, offset) == (0, 0, 0, 0)  # sparse facilities
    assert len(packet) == offset + 16
    packet_path = Path(config.sim_dirs[0]) / "client_stream_v9.bin"
    packet_path.write_bytes(packet)
    (packet_path.parent / "client_stream_manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8",
    )
    report["live_visualization"] = dict(
        version=version, vehicle_count=rendered["vehicle_count"], link_count=link_count,
        packet=str(packet_path.resolve()), bytes=len(packet), decoded_to_end=True,
    )


def exercise_charging(client, origin, destination, report):
    """Send EVs to charge with and without the optional charger type and station."""
    ids = [900002, 900003]
    records(client.generate_trip_between_roads(ids, [origin] * 2, [destination] * 2, initial_soc=.3))
    client.tick(30)
    # The network has no station yet, and a car cannot use a bus charger.
    unserved = client.go_charging([ids[0], ids[0], ids[1]], veh_type=True, charger_type=[None, 1, 2])
    assert unserved["status"] == "partial"
    assert [(row["status"], row.get("errorCode")) for row in unserved["data"]] == [
        ("error", None), ("error", "CHARGER_TYPE_UNAVAILABLE"), ("error", "INVALID_CHARGER_TYPE"),
    ]
    place = records(client.query_vehicle(900001, private_veh=True))[0]
    station = records(client.add_charging_station(
        place["x"], place["y"], num_l2=1, num_l3=1, num_bus=0, price_l2=1, price_l3=1,
    ))[0]["chargingStationId"]
    assert station < 0
    chargers = records(client.query_chargingStation(station))[0]
    for level in (2, 3):
        assert chargers[f"level{level}ChargerCount"] == chargers[f"availableLevel{level}ChargerCount"] == 1
    records(client.go_charging(ids[0], veh_type=True))
    records(client.go_charging(ids[1], veh_type=True, charger_type=0, cs_id=station))
    vehicles = records(client.query_vehicle(ids, private_veh=True))
    assert [row["state"] for row in vehicles] == [4, 4]  # CHARGING_TRIP
    report["charging"] = dict(unserved=unserved, station=chargers, vehicles=vehicles)


def exercise(client, config, report):
    """Check actual server behavior, including an access-rule time boundary."""
    report["capabilities"] = client.query_capabilities()
    initial_tick = client.query_tick()
    network = ET.parse(ROOT / config.network_file).getroot()
    edges = {e.get("id"): e for e in network.findall("edge") if e.find("lane") is not None
             and e.get("function") != "internal"}
    driving_lanes = {(edge_id, lane.get("index")): lane
                     for edge_id, edge in edges.items() for lane in edge.findall("lane")
                     if lane.get("type") == "driving"}
    connection = next(c for c in network.findall("connection")
                      if (c.get("from"), c.get("fromLane")) in driving_lanes
                      and (c.get("to"), c.get("toLane")) in driving_lanes
                      and c.get("from") != c.get("to"))
    origin, destination = connection.get("from"), connection.get("to")
    lane = driving_lanes[origin, connection.get("fromLane")].get("id")
    route = records(client.query_route_between_roads(origin, destination, access_category="private_ev"))[0]
    assert route["segmentIds"][0] == origin and route["segmentIds"][-1] == destination
    assert "roadIds" not in route and "connectorIds" not in route
    report["route"] = route

    before = records(client.query_lane_access(lane))[0]
    partial_query = client.query_lane_access([lane, "__missing_lane__"])
    assert partial_query["status"] == "partial"
    assert partial_query["data"][1]["errorCode"] == "INVALID_LANE_ACCESS"
    policy = dict(laneOrigId=lane, defaultAllowedVehicles=["all"], rules=[
        dict(beginTick=initial_tick, endTick=initial_tick + 3, allowedVehicles=["bus", "microtransit"]),
    ])
    partial_control = client.set_access_controlled_lane([
        policy, dict(laneOrigId="__missing_lane__", defaultAllowedVehicles=["all"]),
    ])
    assert partial_control["status"] == "partial"
    assert partial_control["data"][0]["status"] == "ok"
    assert partial_control["data"][1]["errorCode"] == "INVALID_LANE_ACCESS"
    report["lane_partial_responses"] = dict(query=partial_query, control=partial_control)
    during = records(client.query_lane_access(lane))[0]
    assert set(during["allowedVehicles"]) == {"bus", "microtransit"}
    client.tick(4)
    after = records(client.query_lane_access(lane))[0]
    assert set(after["allowedVehicles"]) == {"private_gv", "private_ev", "taxi", "bus", "microtransit"}
    report["lane_access"] = dict(before=before, during=during, after=after)

    records(client.generate_trip_between_roads(900001, origin, destination,
        vehicle_mass=1800, battery_capacity=80, initial_soc=.75, meters_per_kwh=6000,
        energy_parameters={"motorEfficiency": .9}))
    vehicle = records(client.query_vehicle(900001, private_veh=True))[0]
    assert abs(vehicle["battery"] - 60) < .01, vehicle
    assert "entryWaitSeconds" in vehicle
    assert "remainingDistanceMiles" not in vehicle
    report["created_vehicle"] = vehicle
    queue_response = client.query_entering_vehicle_queue(origin)
    queue = records(queue_response)[0]["queue"]
    entry = next(row for row in queue if row["vehicleId"] == 900001)
    assert entry["departureTick"] >= queue_response["tick"]
    assert "ready" not in entry and "earliestEntryTick" not in entry
    report["entering_queue"] = queue_response
    forecast = records(client.query_route_between_roads(
        origin, destination, vehicle_id=900001, private_veh=True))[0]
    assert forecast["segmentIds"][-1] == destination
    assert forecast["entryWaitSeconds"] == vehicle["entryWaitSeconds"]
    assert math.isclose(forecast["travelTime"], forecast["roadTravelTime"]
                        + forecast["connectorTravelTime"] + forecast["entryWaitSeconds"])
    assert forecast["travelTimeP90"] >= forecast["travelTime"]
    report["departure_forecast"] = forecast
    # Newly generated trips wait for their departure tick. Assigned routes
    # become available on entry; advance the actual simulation before querying.
    for _ in range(10):
        client.tick()
        vehicle = records(client.query_vehicle(900001, private_veh=True))[0]
        if vehicle["onRoad"]:
            break
    else:
        raise AssertionError(f"Created vehicle did not enter its origin road: {vehicle}")
    assigned = records(client.query_vehicle_route(900001, private_veh=True))[0]
    assert assigned["segmentIds"][-1] == destination
    assert "roadIds" not in assigned
    report["vehicle"] = vehicle
    report["assigned_route"] = assigned
    report["vehicle_positions"] = exercise_positions(client, vehicle)
    client.tick(20)
    active = client.query_active_roads()
    assert "roadIds" not in active and "connectorIds" not in active
    for row in records(active):
        assert {"segmentId", "segmentType", "vehicleCount", "queuedVehicleCount"} <= row.keys()
    report["active_roads"] = active
    exercise_visualization(client, config, report)
    client.save("compatibility_snapshot.zip")
    records(client.set_access_controlled_lane(dict(laneOrigId=lane, defaultAllowedVehicles=[])))
    client.load("compatibility_snapshot.zip", reload_network=False)
    assert records(client.query_lane_access(lane))[0]["allowedVehicles"] == after["allowedVehicles"]
    report["snapshot_restored"] = True

    # The shorter wait must expire even behind a party with a later deadline.
    requests = records(client.add_taxi_requests_between_roads(
        [origin, origin], destination, 1, max_waiting_time=[50, 10]))
    first, second = [row["requestId"] for row in requests]
    pending = {row["requestId"]: row for row in records(client.query_pending_requests())}
    assert [pending[r]["maxWaitTicks"] for r in (first, second)] == [50, 10]
    assert all(pending[r]["currentWaitingTime"] == 0 for r in (first, second))
    client.tick(30)
    pending = {row["requestId"]: row for row in records(client.query_pending_requests())}
    assert second not in pending and first in pending
    assert pending[first]["currentWaitingTime"] in (20, 30)
    report["passenger_wait"] = pending[first]
    rejected = client.teleport_cosim_vehicle([1, 2], 1, 1, 0, private_veh=True)
    assert [row["errorCode"] for row in rejected["data"]] == ["VEHICLE_NOT_FOUND"] * 2
    exercise_charging(client, origin, destination, report)
    report["final_tick"] = client.query_tick()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default=DEFAULT_METSR_SIM_IMAGE)
    parser.add_argument("--report", default="output/latest_sim_validation.json")
    parser.add_argument("--startup-timeout", type=float, default=90)
    args = parser.parse_args()
    os.chdir(ROOT)
    report_path = Path(args.report).resolve()
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report = dict(started_at=datetime.now(timezone.utc).isoformat(), image=args.image, status="failed")
    launches = None
    client = None
    try:
        config = read_run_config("configs/metsr_config/run_cosim_CARLAT5.json")
        config.name = "latest_sim_validation"
        config.thin_run = True
        config.v2x = False
        config.simulation_zone_refresh_interval = 1  # 10 ticks at the Town05 step size.
        config.java_options = "-Xss8M -Xms256M -Xmx2G"
        config.docker_image = args.image
        # Preserve failed-process logs until this script collects them. The
        # finally block removes this container by its exact owned ID.
        config.docker_args = ["--rm=false"]
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            config.metsr_port = [probe.getsockname()[1]]
        prepare_sim_dirs(config)
        report["run_directory"] = str(Path(config.sim_dirs[0]).resolve())
        launches = run_simulation_in_docker(config)  # launcher always pulls
        container_id = launches[0].container_id
        report["container_id"] = container_id
        info = json.loads(docker("inspect", container_id).stdout)[0]
        image_info = json.loads(docker("image", "inspect", info["Image"]).stdout)[0]
        report["image_id"] = image_info["Id"]
        report["image_digests"] = image_info.get("RepoDigests", [])
        deadline = time.monotonic() + args.startup_timeout
        while True:
            state = json.loads(docker("inspect", "--format", "{{json .State}}", container_id).stdout)
            if not state["Running"]:
                console = docker("logs", container_id)
                raise RuntimeError(f"Simulator exited with code {state['ExitCode']}:\n"
                                   + console.stdout + console.stderr)
            try:
                with socket.create_connection(("127.0.0.1", config.ports[0]), timeout=.25):
                    break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Simulator did not open its WebSocket port")
                time.sleep(.25)
        client = METSRClient("127.0.0.1", config.ports[0], sim_folder=config.sim_dirs[0],
                             config=config, timeout=15)
        exercise(client, config, report)
        client.send_receive_msg({"messageType": "end"}, ignore_heartbeats=True,
                                max_attempts=1)
        # End closes the binary output; check the real artifact's declared layout.
        manifests = list(Path(config.sim_dirs[0]).glob("trajectory_output/**/manifest.json"))
        assert manifests, "Simulator produced no binary trajectory manifest"
        # Snapshot loading starts a new output directory. Select a completed
        # recording with vehicles, rather than accepting its empty successor.
        recordings = [(path, json.loads(path.read_text(encoding="utf-8"))) for path in manifests]
        populated = [(path, data) for path, data in recordings
                     if any(chunk.get("vehicleCount", 0) > 0 for chunk in data.get("chunks", []))]
        assert populated, "Simulator produced no recorded vehicle frames"
        manifest_path, manifest = max(populated, key=lambda item: item[0].stat().st_mtime)
        assert manifest["version"] == 9
        assert manifest["vehicleRoadIdEncoding"] == "simulationSegmentId"
        chunks = list(manifest_path.parent.glob("*.bin"))
        assert chunks, "Simulator produced no binary trajectory chunks"
        with chunks[0].open("rb") as stream:
            magic, version = struct.unpack(">4si", stream.read(8))
        assert magic == b"MRTB" and version == 9
        report["trajectory"] = dict(manifest=str(manifest_path), version=version,
                                    chunks=manifest["chunks"])
        report["status"] = "passed"
    except Exception as exc:
        report["error"] = str(exc)
        report["traceback"] = traceback.format_exc()
    finally:
        if client is not None:
            client.close()
        if launches:
            console = docker("logs", launches[0].container_id)
            report["console"] = console.stdout + console.stderr
            launches.cleanup()
            removed = docker("rm", launches[0].container_id)
            report["container_removed"] = removed.returncode == 0
        report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"{report['status'].upper()}: {report_path}")
    if "error" in report:
        print(report["error"])
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
