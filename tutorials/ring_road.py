"""Measure a fundamental diagram on the one-lane loop in networks/ring.net.xml.

See fundamental_diagram.ipynb for the experiment and interpretation. The network
has four counterclockwise quarter circles, starting at (159.16, 0) in meters.
"""

import csv
import math
from pathlib import Path

import metsr


HERE = Path(__file__).resolve().parent
NETWORK = HERE / "networks" / "ring.net.xml"
REFERENCE = HERE / "results" / "ring_road.csv"
MODELS = ("IDM", "HERMAN", "KRAUSS", "WIEDEMANN74", "WIEDEMANN99")
COUNTS = tuple(range(8, 129, 8))
ROADS = ["R0", "R1", "R2", "R3"]
RADIUS_M = 159.16
CAR_LENGTH_M = 4.5
SAMPLE_S = 5  # At the 20 m/s limit a car covers only 100 m between checks.


CONFIG = {
    "name": "Ring", "network_file": str(NETWORK), "sim_step_size": 0.1,
    "desired_speed_std": 0.0, "n_threads": 1, "n_partition": 1,
    "enable_metrics_display": False, "enable_aggregate_write": False,
    "enable_trajectory_binary_write": False, "debug_network": False,
    "jvm_options": "-Xss8M -Xms256M -Xmx1G -XX:+UseSerialGC",
}


def _records(reply):
    if reply.get("status") != "ok":
        raise RuntimeError(f"Ring command failed: {str(reply)[:500]}")
    return reply["data"]


def _segment_ends(sim):
    """Cumulative downstream distances, including the short links at the four joins."""
    path = []
    for i, road in enumerate(ROADS):
        path.extend([road, f"cont/{road}/{ROADS[(i + 1) % 4]}"])
    lengths = {r["segmentId"]: r["length"] for r in _records(sim.query_road(path))}
    ends = {}
    distance = 0.0
    for segment in path:
        distance += lengths[segment]
        ends[segment] = distance
    return ends


def starting_angles(count):
    """Equally spaced front bumper positions on the circle, in radians."""
    if not isinstance(count, int) or count not in range(4, 129, 4):
        raise ValueError("Use a multiple of four from 4 to 128 for this ring")
    # Rotate the equally spaced front bumpers slightly off the lane shape vertices.
    return [math.tau * (i + 0.49) / count for i in range(count)]


def _place_cars(sim, ids, angles):
    """Use position control only at tick zero, then return all roads to METS-R."""
    quarters = [int(angle / (math.pi / 2)) for angle in angles]
    _records(sim.set_cosim_road(ROADS))
    try:
        _records(sim.initialize_cosim_vehicle(
            ids, x=[RADIUS_M * math.cos(a) for a in angles],
            y=[RADIUS_M * math.sin(a) for a in angles],
            bearing=[-math.degrees(a) % 360 for a in angles],
            speed=0, length=CAR_LENGTH_M, private_veh=True, transform_coords=True,
            segment_id=[ROADS[i] for i in quarters],
            destination_road_id=[ROADS[i - 1] for i in quarters],
        ))
    finally:
        _records(sim.release_cosim_road(ROADS))


def _sample(sim, ids, ends):
    """Check the closed population and move destinations ahead without changing speeds."""
    cars = _records(sim.query_vehicle(ids, private_veh=True))
    if len(cars) != len(ids) or {car["vehicleId"] for car in cars} != set(ids):
        raise RuntimeError(f"Fleet changed at {sim.time:g} s")
    positions, reroute, routes = {}, [], []
    for car in cars:
        if not car["onRoad"]:
            raise RuntimeError(f"Vehicle {car['vehicleId']} left the ring at {sim.time:g} s")
        segment = car["segmentId"]
        positions[car["vehicleId"]] = ends[segment] - car["distanceToSegmentEnd"]
        # A repeated route alone still ends on the first visit to its destination.
        # Extend it once per new road. Leave cars on connectors until the next check.
        if not car["onConnector"]:
            i = ROADS.index(segment)
            if car["destinationRoadId"] != ROADS[i - 1]:
                reroute.append(car["vehicleId"])
                routes.append(ROADS[i:] + ROADS[:i])
    if reroute:
        _records(sim.update_vehicle_route(reroute, routes, private_veh=True))
    return positions


def measure(sim, count, warmup_s=60, duration_s=120):
    """Measure one density on a fresh or reset session. All times are simulated seconds."""
    if sim.current_tick != 0:
        raise ValueError("Call sim.reset() between densities")
    angles = starting_angles(count)
    if (not all(isinstance(t, int) and t % SAMPLE_S == 0 for t in (warmup_s, duration_s))
            or warmup_s < 0 or duration_s <= 0):
        raise ValueError("Use integer multiples of five seconds, with a positive measurement window")

    ends = _segment_ends(sim)
    length = max(ends.values())
    ids = list(range(1, count + 1))
    _place_cars(sim, ids, angles)
    previous = _sample(sim, ids, ends)
    ordered = sorted(previous.values())
    gaps = [b - a for a, b in zip(ordered, ordered[1:] + [ordered[0] + length])]
    if min(gaps) < CAR_LENGTH_M or max(abs(gap - length / count) for gap in gaps) > 0.5:
        raise RuntimeError("Initial spacing differs from the requested spacing by over 0.5 m")

    distance = 0.0
    for start in range(0, warmup_s + duration_s, SAMPLE_S):
        sim.advance_seconds(SAMPLE_S)
        current = _sample(sim, ids, ends)
        # The shortest signed difference handles crossing the origin of the ring.
        for vehicle in ids:
            step = math.remainder(current[vehicle] - previous[vehicle], length)
            if not -0.5 <= step <= 25 * SAMPLE_S:
                raise RuntimeError(f"Unexpected displacement of {step:.2f} m at {sim.time:g} s")
            if start >= warmup_s:
                distance += step
        previous = current

    density = 1000 * count / length
    speed = 3.6 * distance / (count * duration_s)
    return {
        "model": sim.config["car_following_model"], "seed": sim.config.seed,
        "vehicles": count, "length_m": length, "warmup_s": warmup_s, "duration_s": duration_s,
        "distance_m": distance, "density_veh_km": density, "speed_kmh": speed,
        "flow_veh_h": density * speed,
    }


def sweep(models=MODELS, counts=COUNTS, *, seed=7, warmup_s=60, duration_s=120):
    """Launch once per model and reset the simulator before changing the population."""
    rows = []
    for model in models:
        if model not in MODELS:
            raise ValueError(f"Choose a model from {MODELS}")
        print(f"{model} — {len(counts)} densities", flush=True)
        with metsr.launch(CONFIG, seed=seed, car_following_model=model) as sim:
            for i, count in enumerate(counts):
                if i:
                    sim.reset()
                rows.append(measure(sim, count, warmup_s, duration_s))
    return rows


def save_csv(rows, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return path.resolve()


def load_csv(path=REFERENCE):
    types = {"model": str, "seed": int, "vehicles": int, "warmup_s": int, "duration_s": int}
    with Path(path).open(encoding="utf-8", newline="") as stream:
        return [{k: types.get(k, float)(v) for k, v in row.items()}
                for row in csv.DictReader(stream)]


def plot_diagram(rows):
    """Display a single sweep, connecting observations in density order."""
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator, StrMethodFormatter

    styles = {
        "IDM": ("IDM", "#1261A0", "o"),
        "HERMAN": ("Herman", "#CA5620", "s"),
        "KRAUSS": ("Krauss", "#008373", "^"),
        "WIEDEMANN74": ("Wiedemann 74", "#8246A1", "D"),
        "WIEDEMANN99": ("Wiedemann 99", "#AF3058", "P"),
    }
    fig = plt.figure(figsize=(13, 7.2), facecolor="white")
    grid = fig.add_gridspec(2, 2, width_ratios=[1.55, 1], left=0.075, right=0.975,
                            bottom=0.10, top=0.77, wspace=0.24, hspace=0.62)
    flow = fig.add_subplot(grid[:, 0])
    speed = fig.add_subplot(grid[0, 1])
    relation = fig.add_subplot(grid[1, 1])
    ink = "#152F46"
    fig.text(0.075, 0.925, "Traffic flow on a one-lane ring", fontsize=22, weight="bold", color=ink)
    fig.text(0.075, 0.875, "METS-R 2.0    /    Car-following models    /    Each marker represents one simulated density",
             fontsize=11, color="#496478")
    density_label, speed_label, flow_label = "Density (vehicles/km)", "Speed (km/h)", "Flow (vehicles/h)"
    for ax, title, xlabel, ylabel in (
        (flow, "Flow vs. density", density_label, flow_label),
        (speed, "Speed vs. density", density_label, speed_label),
        (relation, "Speed vs. flow", flow_label, speed_label),
    ):
        ax.set_title(title, loc="left", pad=9, color=ink, weight="bold", size=13)
        ax.set_xlabel(xlabel, color=ink, labelpad=6)
        ax.set_ylabel(ylabel, color=ink, labelpad=6)
        ax.set_axisbelow(True)
        ax.grid(color="#DEE6EC", linewidth=0.8)
        ax.spines[["left", "bottom"]].set_color("#B6C7D2")
        ax.spines[["right", "top"]].set_visible(False)
        ax.tick_params(colors="#455D71", length=0, pad=5)
        ax.yaxis.set_major_locator(MaxNLocator(6 if ax is flow else 4))
        ax.xaxis.set_major_locator(MaxNLocator(7 if ax is flow else 5))
        ax.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
        ax.xaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))

    for model, (label, color, marker) in styles.items():
        points = sorted((r for r in rows if r["model"] == model), key=lambda r: r["density_veh_km"])
        if not points:
            continue
        density = [r["density_veh_km"] for r in points]
        velocity = [r["speed_kmh"] for r in points]
        throughput = [r["flow_veh_h"] for r in points]
        for ax, x, y in ((flow, density, throughput), (speed, density, velocity),
                         (relation, throughput, velocity)):
            ax.plot(x, y, label=label, color=color, marker=marker, markeredgecolor="white",
                    markeredgewidth=0.6, markersize=6 if ax is flow else 4,
                    linewidth=2.1 if ax is flow else 1.6)

    for ax in (flow, speed, relation):
        ax.set_xlim(left=0)
        ax.set_ylim(bottom=0)
    fig.legend(*flow.get_legend_handles_labels(), loc="upper left", bbox_to_anchor=(0.065, 0.866),
               ncol=5, frameon=False, fontsize=10, labelcolor=ink, columnspacing=1.7)
    return fig
