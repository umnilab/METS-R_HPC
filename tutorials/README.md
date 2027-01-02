# Learn the metsr package

[Project README](../README.md) · [Python API](../docs/api.md) · [Troubleshooting](../docs/installation.md#troubleshooting)

Start with the [interactive package notebooks](#use-the-package-in-jupyter) or
[run a one-minute simulation as a script](#record-and-replay-traffic).
Then use the same simulator to control a traffic signal,
compare controllers and train a policy. You can stop after any lesson. The
[client notebooks](#explore-the-client-notebooks) are a separate path for existing scripts.

Follow [Install](../README.md#install) once. Activate the environment and run the
commands below **from the repository root**, the directory containing `pyproject.toml`.
Start Docker for live simulations. The recorded fundamental diagram works without Docker.

## Use the package in Jupyter

Install JupyterLab in the environment where you installed `metsr`. Matplotlib draws
the optional taxi and zone charts.

```bash
python -m pip install jupyterlab matplotlib
python -m jupyterlab tutorials/basic_tutorial.ipynb
```

Select the kernel for that environment. The first code cell prints the package version.
The notebooks use `import metsr` and work with either
the editable installation or an installed wheel. Each can run in a fresh kernel.

| Notebook | What to try |
|---|---|
| [Basic tutorial](basic_tutorial.ipynb) | Advance and reset the clock, record and replay traffic, trace a taxi, add a bus stop and change a signal plan. |
| [Advanced experiments](advanced_commands.ipynb) | Hand off vehicles in Town05, create a charging station, compare taxi dispatch rules from a checkpoint and send a V2X warning. |
| [Traffic flow on a circular road](fundamental_diagram.ipynb) | Compare the fundamental diagrams of five car-following models. The recorded sweep works offline. |

Use **Run All** for the small bundled scenarios. Each `with metsr.launch(...)` block
closes its simulator automatically. The basic notebook prints the path to the recording.
Runs go under `output/` in the kernel's working directory by default, usually `tutorials/output/`.

- To see a live map, set `WATCH_LIVE` to `True` in section 2 of the basic notebook.
  Open the printed address and follow the prompts in the notebook.
- For the optional New York example, check [dataset availability](../docs/installation.md#install-from-a-wheel)
  and memory requirements in the basic notebook before enabling `RUN_NYC`.
- The built-in radio works with the core package. For Kafka, run
  `python -m pip install -e ".[kafka]"` from the repository root, restart the kernel
  and enable `RUN_KAFKA` in the advanced notebook. Its private broker stops with the run.

## Record and replay traffic

The core installation is enough. In `metsr check`, look for `core` marked `ready`.
The optional `dashboard` extra adds camera images and more map projections.

```bash
metsr list scenarios
python tutorials/quickstart.py
```

Docker pulls the [published simulator image](../docs/installation.md#choose-a-simulator-image)
automatically. Open [quickstart.py](quickstart.py) and follow the steps from launch to replay.

1. `metsr.launch("four-zone", ...)` starts a small network. It starts empty, so the example
   adds 10 vehicles and generates private trips at a rate of 600 per hour. The seed
   makes the demand repeatable.
2. `record=1` samples metrics every simulated second. `sim.advance_seconds(60)` advances
   the clock by one simulated minute. `sim.totals()` reads the current traffic counts.
3. Save `sim.run_dir` inside the `with` block. Leaving the block stops the simulator and
   finishes the recording. `metsr.load_run(run_dir)` reopens it from disk.
4. Look for `At 60 s` and `Run status: completed`. Open the printed `report.html` path
   in a browser or inspect `metrics.csv` in the same directory. Each run gets its own
   directory under `output/` by default.

To watch the traffic, copy the entire `metsr replay` command printed at the end.
Keep the terminal open while you explore the map. Press **Ctrl+C** to stop the replay.

**Try it.** Change `advance_seconds(60)` to `advance_seconds(120)` and run the script again.
Check **Simulated time** in each report. To compare both runs, pass both quoted run directories
to a single `metsr replay` command.

### Repeat the experiment from the terminal or browser

The same demand settings work from the command line. Compare the vehicle count
with your first 60-second run. The command prints totals and a recording directory.

```bash
metsr run four-zone --seconds 60 --seed 7 --set traffic.vehicles=10 --set traffic.trips_per_hour=600
```

To set up this run visually, enter `metsr dashboard` in the terminal.

1. Choose **New experiment** and select `four-zone` under **Scenario or map**.
2. Set **Seed** to 7 and **Horizon (s)** to 60. Leave **Record every (s)** at 1.
3. Under **Demand and fleet**, set **Vehicles at the start** to 10 and **Private trips per hour** to 600.
4. Choose **Show as Python** to see how the form translates into code. Choose **Start experiment**
   to run it. Press **Ctrl+C** in the terminal when you finish using the dashboard.

The [dashboard guide](../docs/dashboard.md) covers live controls and exports.
For your own roads and initial view, see [custom maps](../docs/maps.md).
GeoJSON alone supports viewing. Add a SUMO network to simulate traffic.

## Compare car-following models

Open [Traffic flow on a circular road](fundamental_diagram.ipynb) to compare IDM,
Herman, Krauss, Wiedemann 74 and Wiedemann 99 on a one-lane ring.

```bash
python -m pip install -e . jupyterlab matplotlib
python -m jupyterlab tutorials/fundamental_diagram.ipynb
```

Use **Run All** to explore the [80 measured points](results/ring_road.csv) without
starting Docker. Start Docker and set `RUN_POINT = True` to reproduce a single point.
Change `MODE` to `"quick"` for three populations per model or `"full"` for all 16.
The [experiment code](ring_road.py) and [circular network](networks/ring.net.xml)
are included. Keep them beside the notebook in their existing folders.

![Flow, speed and density on a one-lane ring for five car-following models](../docs/images/fundamental-diagram.png)

Each marker represents a fixed fleet measured for 120 seconds after a 60-second
warm-up. Lines join neighboring densities. The largest observed flow depends on
the chosen densities, initial conditions and measurement window.

## Control a traffic signal

Install the Gymnasium extra and run [traffic_signal.py](traffic_signal.py).

```bash
python -m pip install -e ".[rl]"
metsr list tasks
python tutorials/traffic_signal.py
```

The script first makes decisions at one intersection. Here is how to read the loop.

| Call | What to look for |
|---|---|
| `metsr.make("TrafficSignal-v0", ...)` | The task defines the observations, actions and reward. Use the exact ID from `metsr list tasks`. |
| `env.reset(seed=7)` | Returns the initial observation and an information dictionary. The observation includes queues and the current phase. |
| `env.action_space.sample()` | Chooses one of four actions. The example seeds the action sampler separately from demand. |
| `env.step(action)` | Returns the next observation, reward, `terminated`, `truncated` and `info`. End the loop when either flag is true. |
| `info["metrics"]` | Shows traffic outcomes, including mean delay and queue length. |

Expect **12 decisions** at five seconds each. The second part calls `metsr.benchmark` with
`fixed-time` and `longest-queue`. Each rule gets the same two demand seeds for five minutes
per episode. Read across the table to see which rule earns higher reward and which produces
lower `mean_delay_s` and `mean_queue_veh`. Two episodes are enough to check the workflow.

**Try it.** Set `horizon_seconds=120` in `metsr.make` and keep the decision interval at five
seconds. Expect 24 decisions. The benchmark has its own horizon and stays at five minutes.
See [all five tasks](../docs/reinforcement-learning.md), including
[signals that observe traffic by radio](../docs/reinforcement-learning.md#observe-through-a-radio).

## Train and evaluate PPO

The `sb3` extra includes `rl`, Stable-Baselines3 and PyTorch. Start with a short run
using one simulator to check that training and saving work.

```bash
python -m pip install -e ".[sb3]"
metsr train TrafficSignal-v0 --steps 512 --workers 1
```

Copy the path ending in `final.zip` printed after `Policy:`. Replace `PATH_TO_FINAL_ZIP`
below with that complete path, keeping the quotes.

```bash
metsr evaluate TrafficSignal-v0 "PATH_TO_FINAL_ZIP" fixed-time longest-queue --seeds 2
```

Check for six episodes and a table with three rows. Each policy sees the same two seeds.
A policy trained for only 512 steps can perform much worse than the rules.

For a longer experiment, [train_policy.py](train_policy.py) shows the Python training API,
parallel workers and separate seeds for training, plotting and final evaluation.
Put the task ID directly after the script name. Omit the word `task`.
Choose one of the two training examples below.

```bash
python tutorials/train_policy.py --help
python tutorials/train_policy.py TaxiDispatch-v0
python tutorials/train_policy.py TrafficSignal-v0 --steps 40000 --workers 4
```

The taxi example defaults to 300,000 training steps and four workers. Both examples
also run the reference policies and final comparisons. Allow time for these extra simulations.
Find `learning_curve.png`, `references.csv`, `comparison.csv` and `comparison.png` in
`output/learning_TaxiDispatch-v0/` or `output/learning_TrafficSignal-v0/`. When adapting the script,
keep worker startup under `if __name__ == "__main__":` so child processes can safely import it.
See [learning curves](../docs/reinforcement-learning.md#learning-curves) for longer runs.

## Build a custom task

With the `rl` extra installed, run [custom_task.py](custom_task.py).
It writes `gate_control.json` in the working directory. Save any previous copy first.

```bash
python tutorials/custom_task.py
```

The script registers `GateControl-v0` in this Python process. Every ten seconds an agent
chooses how many vehicles to admit. Start with `define_spaces` to see what the agent can
observe and do. Then follow `reward_weights` to see how arrivals, waiting and driving count.

Compare the `open-gate` and `steady-gate` rows over three seeds. The script then repeats
the steady rule with a tenfold waiting penalty. The same traffic can earn a different
reward. Inspect the `experiment` section of the saved JSON for the scenario, task ID, seed and horizon.
Keep the task code with that file so you can register it when reloading the experiment.

## Explore the client notebooks

The original notebooks live in [client_commands/](client_commands/) and use
[`METSRClient`](../docs/client.md) with the repository's configuration files.
For a short connection check, run `python tutorials/first_run.py`.
[first_run.py](first_run.py) starts Town05,
advances ten ticks and shuts down its simulator.

To work interactively, install the notebook dependencies in the active environment.

```bash
python -m pip install -r requirements.txt jupyterlab
python -m jupyterlab tutorials/client_commands/basic_tutorial.ipynb
```

1. In [the original basic tutorial](client_commands/basic_tutorial.ipynb), select the project kernel and run
   **Setup** and **Section 1** in order. Town06 works with CARLA and Kafka stopped.
   Follow the [tick check and cleanup steps](../docs/installation.md#original-client-notebooks).
2. Open [the original advanced commands](client_commands/advanced_commands.ipynb) in JupyterLab. Review the
   `RUN_*` switches before running cells and turn off sections you want to skip.
   For Kafka telemetry, install `python -m pip install -e ".[kafka]"` and follow the
   [broker instructions](../docs/v2x.md#read-telemetry). Run the cleanup cells before leaving.
