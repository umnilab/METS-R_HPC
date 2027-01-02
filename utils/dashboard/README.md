# Reusable dashboard components

[Project README](../../README.md) · [Run the package dashboard](../../docs/dashboard.md)

`metsr.utils.dashboard` (also available as `utils.dashboard` in a checkout)
provides display, measurement, recording, and reporting components
for application-owned simulation loops. It imports no demo entry points and selects
no scenario, map, agent, or experiment policy. The public imports are lazy; importing
them starts no simulator, connection, subprocess, or server and leaves the working
directory unchanged.

Use this repository package from the checkout root, or make the checkout available
on `PYTHONPATH`. Demo-specific orchestration and presentation adapters live in
[`demo/scenic_dashboard/support`](../../demo/scenic_dashboard/support/). Applications
own their configuration, simulator lifecycle, sampling cadence, and output paths.

## Create an offline report

This example uses measurements supplied by an application; it needs no simulator,
agent environment, or running demo:

```python
from pathlib import Path
from utils.dashboard import write_dashboard

report = write_dashboard(
    {
        "title": "Fleet comparison",
        "eyebrow": "My experiment",
        "subtitle": "Recorded measurements from two runs",
        "metric_cards": [
            {"key": "completed", "label": "Completed trips", "precision": 0},
        ],
        "charts": [
            {"key": "speed", "title": "Mean speed", "x_label": "Simulation time (s)"},
        ],
        "scenarios": [
            {"id": "baseline", "label": "Baseline", "metrics": {"completed": 12},
             "series": {"speed": [[0, 4.0], [1, 6.0]]}},
            {"id": "candidate", "label": "Candidate", "metrics": {"completed": 15},
             "series": {"speed": [[0, 5.0], [1, 7.0]]}},
        ],
    },
    Path("output/my_dashboard"),
)
print(report)
```

The HTML contains its data, styles, and JavaScript and can be opened directly.
`serve_dashboard(report)` explicitly starts a local HTTP server and blocks until
Ctrl-C; serving is optional.

The report payload accepts these fields:

| Field | Contract |
| --- | --- |
| `scenarios` | Required nonempty sequence of objects. Each can contain `id`, `label`, `color`, `metrics`, `series`, and `events`. |
| `metric_cards` | Objects with `key` and `label`; optional `unit`, `precision`, `fixed`, and `hint`. Keys select values from each scenario's `metrics`. |
| `charts` | Objects with `key` and `title`; optional `x_label`, `y_label`, `caption`, and `wide`. Keys select each scenario's `series`. |
| `series` values | Sequences of `[x, y]` pairs or `{"x": x, "y": y}` points in application-chosen units. |
| `title`, `eyebrow`, `subtitle` | Application presentation text. |
| `parameters`, `notes`, `paper` | Optional metadata: a parameter mapping, a list of notes, and a paper object with `title`, `venue`, and `url`. |

Payloads must be JSON serializable with finite numbers. Unknown fields are retained
in the embedded JSON, which allows an application to preserve additional provenance.

## Integrate with a live loop

Import these operations directly from `utils.dashboard`:

| Component | Inputs and lifecycle |
| --- | --- |
| `NetworkMetricsSampler` | One instance per trial. Call `sample(client, 0)` before stepping to establish arrival counters, then sample on the application's simulation-time cadence. `snapshot()` returns live state; `write_csv(path)` exports observations. |
| `query_network_records` | Accepts a METS-R-compatible client and explicit `transform_coords`. Returns a strict complete fleet with ownership-qualified identities; incomplete responses raise rather than substitute local CARLA data. |
| `render_with_records` | Accepts the client and optional same-step `network_records`. Reuses those records for rendering where supported; `None` permits native queries, while `[]` means an observed empty fleet. |
| `ego_telemetry` | Accepts an actor exposing `get_control()` and optional existing agent output. Reads applied controls without running inference. |
| `PanelVisibility` | Reads complete boolean panel state from an application-selected file. Supports custom keys, defaults, and refresh interval. Invalid updates retain the last valid state. |
| `RunPerformance` | Call `start()` immediately before the measured loop and `stop()` afterward; pass elapsed simulation seconds to `summary()`. Setup is included only if the application places it inside that interval. |
| `StartupTimings` | Accepts an output file and `update(state, message, ...)` transitions. The `initializing` state opens stages; another state closes the current stage. |
| `RunVideoRecorder` | Accepts a new output directory and FPS. Pass monotonic simulation times and `{view_id: (label, encoded_image, source_frame)}` to `capture()`. Always `close()` in `finally`. |
| `V2XCollector` | Accepts explicit bridge options and an optional injected client. External mode connects on construction; managed mode starts the owned process at `start_run(path, spec)`. Call `sample(...)` during the run, `finish_run()` between trials, and `close()` in `finally`. |
| `sample_resources` | Explicit read-only host resource sampling. `scope="auto"` samples the Windows host from WSL; `"local"` samples the current OS. A remote simulator needs sampling on its own host. |
| `write_dashboard`, `serve_dashboard` | Generate a standalone report, then optionally serve it; neither operation controls the experiment. |

For shared network observations, pass
`network_snapshot={"vehicles": {(is_private, vehicle_id): speed_mps}}` to
`NetworkMetricsSampler.sample(...)`. The client still provides zone arrival
counters. Use a complete current snapshot, and pass `network_error` for a failed
observation instead of reusing stale measurements. Formal trial integration is
available separately through [`TrialMetrics`](trial_metrics.py); finish its counters
before actor teardown.

For `V2XCollector.start_run`, `spec` provides `run_number`, `round_number`, `phase`,
and `seed`. The options select the backend, endpoint, timeouts, and managed/external
mode explicitly.

Optional dependencies are needed only when the corresponding feature runs:
recording uses OpenCV and NumPy, JPEG preview encoding uses Pillow and NumPy, and profiling
uses the packages in [`requirements-profiling.txt`](../../src/metsr/utils/dashboard/requirements-profiling.txt).
CARLA and Scenic are required only by integrations that invoke them.
Preview JPEGs are presentation data; policy inputs and recordings retain their
source image contract.

## Supply application configuration

Panel controls need no predefined demo panel names:

```python
from pathlib import Path
from utils.dashboard import PanelVisibility

panels = PanelVisibility(
    keys=("map", "fleet_chart"),
    defaults={"map": True, "fleet_chart": False},
    path=Path("output/my_dashboard/controls.json"),
)
show_map = panels.enabled("map")
```

Publish a complete object such as `{"map": true, "fleet_chart": false}` by replacing
the control file atomically. Each application chooses its own path and polling
interval; reading controls does not write or create a file.

Traffic region selection is explicit and works with another map:

```python
from utils.dashboard.traffic import traffic_parameters

road_constraints = traffic_parameters(
    "data/my_map.net.xml",
    "to_city_center",
    bounds=(0.0, 0.0, 1000.0, 1000.0),
)
```

Bounds are `(xmin, ymin, xmax, ymax)` in OpenDRIVE/Scenic metres. The reader removes
SUMO's `netOffset`, considers passenger-driving lanes with `origId` mappings, and
excludes roads crossing the boundary from directional endpoints. Both the map path
and region belong to the caller; Town12 defaults live in the demo adapter. Patterns
are `to_city_center`, `from_city_center`, and `uniform`.

`utils.dashboard.registry.agent_catalog` reads installed agent/config metadata
without importing models. Applications choose excluded families explicitly.
`utils.dashboard.profiling.run_profiled_batch(config, output_dir, callback,
label="My experiment")` wraps an application callback; it imports no launcher.
`V2XCollector(..., message_prefix="my_experiment")` gives application-generated
messages their own namespace.

## Validate the dependency boundary

From the repository root:

```bash
python -m unittest discover -s utils/dashboard/tests
```

The boundary tests import the public API from an unrelated working directory while
blocking demo modules and optional simulator/model packages, and exercise a second
consumer combining metrics, telemetry, timing, and report generation.
