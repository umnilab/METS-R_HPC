# Run, watch and compare experiments in a browser

The dashboard is a local web page. It starts experiments, shows a live run with its map,
charts and events, replays recordings and compares runs. It comes with the package and
works without Internet access, CARLA or Kafka. You need Docker only to start a simulator.

![The Runs page with a live Town05 experiment and four searchable recordings](images/dashboard-runs.png)

## Open it

| Start from | Command |
| --- | --- |
| Command line | `metsr dashboard` |
| Command line, with one run | `metsr run four-zone --seconds 600 --set traffic.vehicles=20 --set traffic.trips_per_hour=900 --dashboard` |
| Python, for one run | `metsr.launch("four-zone", dashboard=True)` prints the address |
| Python, for several runs | `metsr.Dashboard()`, shown below |

```python
import metsr

with metsr.Dashboard(output_dir="output", open_browser=True) as dashboard:
    with metsr.launch("four-zone", seed=1, dashboard=dashboard, record=1,
                      traffic={"vehicles": 20, "trips_per_hour": 900}) as session:
        session.advance_seconds(120)
    input("Press Enter to close the page")
```

Browsers do not open by themselves unless you ask for it. The command line opens one, and
`--no-browser` turns that off.

The **Runs** page lists open simulations and replays above the recorded runs in your output
folder. Choose a run name to see its map and charts. The dashboard follows your system's
light or dark theme. The [METS-R logo](https://umnilab.github.io/METS-R_doc/_static/logo.png)
and all other graphics ship with the package.

## Start an experiment from the form

For a first run, use the [one-minute tutorial settings](../tutorials/README.md#repeat-the-experiment-from-the-terminal-or-browser).

**New experiment** offers scenarios, your [maps](maps.md), tasks with their policies, seed, time
step, horizon, demand, fleet, [radio and Kafka](v2x.md), and limits for CPU and memory. A field
that a scenario cannot use is hidden. Choose **Start experiment** to run it, or save the settings for later.

- **Download as JSON** gives a file with every setting. Run it with `metsr run FILE` or
  `metsr.Experiment.load(FILE).run()`.
- **Show as Python** gives a script without a dashboard.

Both repeat the run exactly: equal settings and seeds give equal traffic.

**Attach to a running simulator** follows one that someone else started. The page only reads
it, unless you allow more. The simulator keeps running when you detach.

## Read the panels

![A paused run of Town05 with its controls, map and traffic charts](images/map-built-in-live.png)

| Panel | Shows |
| --- | --- |
| Map | Roads and moving vehicles. Colors show speed, flow or energy. |
| Traffic | Vehicles on the road, mean speed, completed trips |
| Ride-hailing | Waiting, picked-up, dropped-off and abandoned requests |
| Energy | Energy used, vehicles that are charging |
| Performance | Simulated seconds per second, requests to the simulator |
| Task | Reward, decisions and episode totals of a [learning task](reinforcement-learning.md) |
| Learning, Workers | Progress of a training run, one row per simulator |
| Vehicle radio | Messages with sender, receiver, delay and outcome. Send one yourself. |
| Kafka telemetry | Records per topic, gaps and the state of the broker |
| Co-simulation | Cameras, LiDAR and vehicle state from [CARLA](carla.md) |
| Events | Resets, commands, failures and everything that a script writes with `session.log` |
| Experiment | Settings, output folder and downloads |

Panels appear when a run has something for them. On a live run, the number beside a traffic,
ride-hailing or energy chart shows the latest sample for a single series. Hover over the
number to check its simulation time. Every chart has units and a table with the
same numbers. Fold a panel to save work: the page then stops asking for that data, while
recording goes on. **Update every** sets how often the page gets new values, in simulated time.

## Control a run

**Pause**, **Resume**, **Step**, **Speed**, **Reset** and **Stop** go to the simulation's own
clock. A command takes effect between two ticks, and the page confirms it then. While a run is
paused, its simulation time stands still. **Step** advances the exact number of ticks. A
command that was meant for an earlier epoch, for example one sent just before a reset, is refused.

| Who drives the clock | Buttons |
| --- | --- |
| The page started the run | All |
| A Python script (`dashboard=True`) | All but **Reset**, because the script would not know |
| Training, or a simulator that you attached to | None. Attached simulators can allow them. |

The page cannot change the results. A slow or closed browser misses pictures, and the
simulation goes on without waiting. Four runs with the page off, open, too slow and closed
halfway gave identical trajectories.

## Record and replay

`record=1` writes a sample per simulated second. The form and `metsr run` record by default.
Each run has its own folder below `output/`:

| File | Content |
| --- | --- |
| `run.json` | Status, seeds, versions, Git commit, image digest, map digest, clock offsets and error. With a task: task, policy and demand seed of the latest episode. With a radio or Kafka: its settings and totals. |
| `config.json` | Every setting. `metsr run` accepts it. |
| `metrics.csv` | One row per sample. Units are in `run.json`. |
| `events.jsonl` | Resets, episodes, commands and other events with their tick |
| `map.json` | The map's name, version, view and origin |
| `trajectory_output/` | Vehicle and road states in the simulator's binary format |
| `radio/`, `telemetry/`, `cosimulation/`, `video/` | Traces of the optional parts |
| `checkpoints/`, `workers/` | Training runs only |
| `logs/` | Output of the simulator |

```bash
metsr replay output/FourZone_20261231_120000_seed_7_a1b2
```

A replay needs no simulator. Click a chart to jump to that moment: map, charts, events and
camera videos move together. A run that ended early stays readable up to its last complete
sample. The page then says that the run is incomplete and why.

You can move a run's folder. It does not contain the roads, so an imported map has to be registered on the computer that
replays it. A [bundle](#share-results) contains them.

## Share results

```bash
metsr report RUN                       # report.html in the run's folder
metsr report RUN --to run.zip          # a bundle that replays on another computer
metsr report RUN_A RUN_B --to both.csv
```

| Export | Contains | Leaves out |
| --- | --- | --- |
| `.html` | Charts, final values, settings, status and notes of one or more runs, in one file that opens offline | Trajectories, single events, video |
| `.csv` | Every sample of `metrics.csv` with run ID, status and seed | Everything else |
| `.zip` | One run: manifest, settings, metrics, events, trajectories, road geometry, radio, telemetry, co-simulation data and videos | Logs, checkpoints, worker folders, the SUMO network |

`metsr.save_report(runs, "file.zip")` does the same from Python. A failed export never replaces
an earlier file. `run.json` and `config.json` contain paths of your computer, which can include
your user name. Look at them before you publish a bundle.

## Compare runs

On the **Runs** page, select two to eight recordings and choose **Compare selected**.
Search by run name, scenario, seed or status. Your selections stay checked when you change
the search. You can also use `metsr replay RUN_A RUN_B`. The page draws equal
metrics in one chart, lists final values and names every setting that differs, down to the
simulator image. From Python, `metsr.dashboard.compare([run_a, run_b])` returns a dashboard
whose `page` is the address.

## Open it from another computer

The server listens on your computer only. `metsr dashboard --host 0.0.0.0 --port 8080` opens it
to your network. The address then contains a token, and requests without it are refused.
Everybody with that address can start and stop simulations, so prefer an SSH tunnel:

```bash
ssh -L 8080:localhost:8080 user@cluster
```

## If something is wrong

| Problem | What to do |
| --- | --- |
| The page says that a feature is missing | It names the `pip install` command. Restart the dashboard afterwards. |
| The map stays empty | The panel shows the reason, for example a map that is not installed. Vehicles appear only when there is demand. |
| "The dashboard cannot use 127.0.0.1:8080" | Another program has the port. Leave out `--port` to get a free one. |
| A button is gray | The run belongs to a script, a training or another program. See the table above. |
| The simulation is fast and the map jumps | Choose a speed, or a shorter **Update every**. |
