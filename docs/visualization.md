# Stream and replay trajectories

The easiest way to watch a run is the [dashboard](dashboard.md). It opens the map beside the metrics, works offline and
finds the address and the origin of the run by itself:

```bash
metsr run town05 --seconds 120 --set traffic.trips_per_hour=900 --dashboard
metsr replay output/YOUR_RUN
```

In Python, use `metsr.launch(..., dashboard=True)` or `session.open_dashboard()`. The rest of this page is for scripts that use
`METSRClient` directly and for the hosted viewer.

[METS-R Vis](https://engineering.purdue.edu/HSEES/METSRVis/) can display
a live simulation or read saved trajectory files. In the following notebook
examples, `client` is connected to a simulator and `config` is the
[run configuration](run-configuration.md).

## Watch a live experiment

Start a stream bound to the local computer. This opens a WebSocket server
and prepares the manifest. It sends each frame when you call `render()`.

```python
stream = client.start_viz(
    host="127.0.0.1", step_size=config.sim_step_size, tick_interval=5,
)
print(stream["browser_url"])
```

Connect METS-R Vis to the printed WebSocket URL. Once the browser connects,
run the next cell to advance the simulation and publish twenty frames.

```python
client.wait_for_visualization_client(client_wait_timeout=30)
for _ in range(20):
    client.tick(5)
    client.render()
```

The manifest's `stepSize` measures seconds per tick. If you omit `step_size`,
the client reads the configuration or `Data.properties`, with a fallback of
0.1 seconds. `tickInterval` records the number of ticks per frame. Keep this
value consistent with the number passed to `client.tick()`. At 0.1 seconds
per tick and five ticks per frame, each frame represents half a second.

## Replay a recording

Enable `enable_trajectory_binary_write` in the JSON configuration before
launching. Pass `sim_folder` when creating the client so it can find the
run's outputs. After the simulator has written a recording, run the following
in a notebook cell.

```python
recording = client.start_offline_viz(server_port=8000)
print(recording["directory"])
print(recording["url"])
```

Use the printed HTTP address as the recording source in METS-R Vis.
For a particular recording, pass `trajectory_output_dir` pointing to
the directory containing `manifest.json`. Keep the server running while
you explore the data. When finished, `client.stop_viz()` closes both
the live and offline servers. Terminating the simulation also closes them.

## Check format compatibility

Binary v9 records carry an internal simulation segment ID in each vehicle's
`roadId`. Live frames use `-1` when that ID is unavailable. Link records use
dictionary indices. The mirrored dashboard viewer supports both v8 and v9.
For a separately hosted viewer, check that its decoder understands the
recording version. The [simulator output guide](https://github.com/umnilab/METS-R_SIM/blob/master/docs/input-output.md)
covers the v8 layout difference and data formats.
