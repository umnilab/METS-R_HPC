"""Small recordings with known content, for tests of the viewer, replays and reports."""

import csv
import json
from pathlib import Path
import unittest
from unittest import mock

from metsr import recording, resources
from metsr.utils.visualization import protocol

needs_repository_maps = unittest.skipUnless((resources.data_root() / "CARLA" / "Town12").is_dir(), "needs the maps of the repository")


def car(identifier, lon, lat, speed=10.0, bearing=90.0, **fields):
    """Describe a private electric car like a vehicle query does."""
    return {"vehicleId": identifier, "vehicleClass": 3, "state": 8, "x": lon, "y": lat, "speed": speed, "bearing": bearing,
            "battery": 30.0, "totalEnergyConsumed": 0.5, **fields}


def road(identifier, speed, flow, energy, vehicles=1):
    """Describe a road like a road query does. Units are m/s, vehicles and kWh."""
    return {"segmentId": identifier, "speed": speed, "flow": flow, "energyConsumed": energy, "vehicleCount": vehicles,
            "parkingCapacity": 0, "parkedVehicleCount": 0}


def manifest(roads, *, version=9, origin=(0.0, 0.0), step_s=0.2):
    """Describe a trajectory. ``roads`` is the dictionary that its road numbers refer to."""
    return {**protocol._viz_manifest(roads, 100_000, *origin, 1, 1, step_size=step_s), "version": version}


def chunk(tick, cars, metrics, roads, *, version=9, origin=(0.0, 0.0)):
    """Encode one tick and return the bytes and their entry in the manifest.

    Version 8 is version 9 without the road number of each car.
    """
    encode = protocol._viz_vehicle_record_bytes

    def without_road(group, *arguments):
        data = encode(group, *arguments)
        assert group == "ev_private", "only private electric cars are needed here"
        return data[:44] + data[48:]

    with mock.patch.multiple(protocol, _VIZ_STREAM_VERSION=version, _viz_vehicle_record_bytes=without_road if version < 9 else encode):
        data, vehicles, links, *_ = protocol._viz_chunk(cars, tick, 100_000, *origin, 1, 1, link_records=metrics,
                                                        road_id_index={name: index for index, name in enumerate(roads)})
    return bytes(data), {"file": f"{tick}.bin", "firstTick": tick, "lastTick": tick, "tickCount": 1, "vehicleCount": vehicles,
                         "linkCount": links, "closed": True}


def write_trajectory(run_dir, frames, roads, **options):
    """Record ``{tick: (cars, metrics)}`` in a run directory and return the trajectory folder."""
    folder = Path(run_dir) / recording.LAYOUT["trajectory"] / "recorded"
    folder.mkdir(parents=True)
    coding = {key: value for key, value in options.items() if key != "step_s"}
    description = manifest(roads, **options)
    del description["stepSize"]  # The simulator does not record it.
    for tick, (cars, metrics) in sorted(frames.items()):
        data, entry = chunk(tick, cars, metrics, roads, **coding)
        (folder / entry["file"]).write_bytes(data)
        description["chunks"].append(entry)
    (folder / "manifest.json").write_text(json.dumps(description), encoding="utf-8")
    return folder


def write_run(run_dir, rows, *, status="completed", seed=1, events=(), item=None, step_s=0.2, config=None, **fields):
    """Write a run directory. ``rows`` hold the metrics of one epoch; ``item`` is the map, ``config`` the settings."""
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True)
    ticks = [round(row["time_s"] / step_s) for row in rows]
    record = recording.RunRecord(run_dir, {
        "format": "metsr-run", "format_version": recording.FORMAT_VERSION, "run_id": run_dir.name, "name": "Fixture", "status": status,
        "created_at": "2026-01-02T03:04:05+00:00", "finished_at": "2026-01-02T03:05:05+00:00", "scenario": "fixture", "map": None,
        "seeds": {"simulator": seed}, "step_size_s": step_s, "units": recording.UNITS, "software": {}, "datasets": {},
        "ticks": {"first": ticks[0] if ticks else None, "last": ticks[-1] if ticks else None}, "files": recording.LAYOUT, "error": None,
        **fields})
    if item is not None:
        record.manifest["map"] = {"name": item.name, "version": item.version, "fingerprint": item.fingerprint()}
        recording.write_json(run_dir / recording.LAYOUT["map"], item.descriptor(origin=(0, 0)))
    record.save()
    if config is not None:
        recording.write_json(run_dir / recording.LAYOUT["config"], config)
    with open(run_dir / recording.LAYOUT["metrics"], "w", newline="", encoding="utf-8") as stream:
        table = csv.DictWriter(stream, recording.Recorder.COLUMNS)
        table.writeheader()
        table.writerows({"epoch": 0, "tick": tick, **row} for tick, row in zip(ticks, rows))
    lines = [json.dumps({"epoch": 0, "tick": round(event["time_s"] / step_s), **event}) + "\n" for event in events]
    (run_dir / recording.LAYOUT["events"]).write_text("".join(lines), encoding="utf-8")
    return run_dir


# Two runs of 20 s that differ in every metric, small enough to check by hand. None means "not measured".
TWO_RUNS = {
    "calm": [
        {"time_s": 0, "vehicles": 2, "mean_speed_mps": 10, "completed_trips": 0, "energy_kwh": 0},
        {"time_s": 10, "vehicles": 4, "mean_speed_mps": 7.5, "completed_trips": 1, "energy_kwh": 1.25},
        {"time_s": 20, "vehicles": 0, "mean_speed_mps": None, "completed_trips": 5, "energy_kwh": 2.5}],
    "busy": [
        {"time_s": 0, "vehicles": 5, "mean_speed_mps": 5, "completed_trips": 0, "energy_kwh": 0},
        {"time_s": 10, "vehicles": 6, "mean_speed_mps": None, "completed_trips": 0, "energy_kwh": 0.1},
        {"time_s": 20, "vehicles": 7, "mean_speed_mps": 4.125, "completed_trips": 6, "energy_kwh": 1234.5678}],
}


def write_two_runs(folder, **fields):
    """Write the runs ``calm`` (seed 1) and ``busy`` (seed 2, a day later) and return their folders."""
    return [write_run(Path(folder) / name, rows, seed=seed, events=[{"time_s": 10, "kind": "incident", "road": f"<{name}>"}],
                      **{"created_at": f"2026-01-0{seed}T03:04:05+00:00", **fields})
            for seed, (name, rows) in enumerate(TWO_RUNS.items(), 1)]
