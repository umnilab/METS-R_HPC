# METS-R 2.0

Run [METS-R SIM](https://github.com/umnilab/METS-R_SIM) traffic experiments from Python or a browser.
Use the `metsr` package to generate traffic, control vehicles and signals, replay a run, or compare
controllers on the same demand.

**[Start the tutorials](tutorials/README.md)** · [Python API](docs/api.md) · [Dashboard](docs/dashboard.md) · [Changelog](CHANGELOG.md) · [Roadmap](docs/metsr-package-roadmap.md)

## Install

Install METS-R 2.0 from this checkout with Git, Python 3.10 or newer and Docker.
On Docker Desktop, use Linux containers, enable **Settings → Resources → Network → Enable host networking**
and restart Docker. Building the local simulator image requires JDK 25.

```bash
git clone https://github.com/umnilab/METS-R_HPC.git
cd METS-R_HPC
python -m venv .venv
```

If you already have the repository, start with the last command in its root. Activate the environment
in each new terminal.

| Shell | Activation command |
|---|---|
| PowerShell | `.\.venv\Scripts\Activate.ps1` |
| Bash or Zsh | `source .venv/bin/activate` |

```bash
python -m pip install -e .
docker version
metsr check
```

Look for a Docker server version and `ready` in the `core` row. The core package includes the browser dashboard.
Optional features can show as missing. See [installation and troubleshooting](docs/installation.md)
for other backends, wheel installation and dependencies.

**Build the local simulator once** before starting a run. The package, original clients
and training container use `metsr-sim:e1cd514` from [METS-R SIM](https://github.com/umnilab/METS-R_SIM/commit/e1cd51439399de1344a0c1d901a2b1ecd34cc807).
Follow the [build instructions](docs/installation.md#build-the-local-simulator).
If you already built the image, check it with `docker image inspect metsr-sim:e1cd514`.

## Run your first simulation

From the repository root, run the [one-minute example](tutorials/quickstart.py).

```bash
python tutorials/quickstart.py
```

Expect `Run status: completed`, a path to
`report.html` and a `metsr replay` command. Open the report or copy the printed command to watch the recording.
Each run gets its own directory under `output/` by default.

The simulation part of the example fits in a short script.

```python
import metsr

traffic = {"vehicles": 10, "trips_per_hour": 600}
with metsr.launch("four-zone", seed=7, record=1, traffic=traffic) as sim:
    sim.advance_seconds(60)
    print(sim.totals())
```

The `with` block stops the simulator when it exits. To set up an experiment in the browser instead,
run `metsr dashboard`, choose **New experiment** and select a scenario. Press **Ctrl+C** in the terminal
to stop the dashboard.

## Learn the package

Follow the [tutorials in order](tutorials/README.md) or start with the example for your goal.
Install extras in the same environment from the repository root.

| Goal | Start here | Install |
|---|---|---|
| Learn `import metsr` in Jupyter | [Basic tutorial](tutorials/basic_tutorial.ipynb) · [Advanced experiments](tutorials/advanced_commands.ipynb) | [Notebook setup](tutorials/README.md#use-the-package-in-jupyter) |
| Record, inspect and replay traffic | [Simulation walkthrough](tutorials/README.md#record-and-replay-traffic) | Core |
| Compare car-following models on a ring | [Fundamental diagram notebook](tutorials/fundamental_diagram.ipynb) | [JupyterLab and Matplotlib](tutorials/README.md#compare-car-following-models) |
| Control a junction and compare two policies | [Gymnasium walkthrough](tutorials/README.md#control-a-traffic-signal) | `python -m pip install -e ".[rl]"` |
| Train PPO and evaluate its checkpoint | [Training walkthrough](tutorials/README.md#train-and-evaluate-ppo) | `python -m pip install -e ".[sb3]"` |
| Create a task or change its reward | [Custom environment](tutorials/README.md#build-a-custom-task) | `rl` |
| Run the V2X, CARLA, Scenic or Autoware demos | [Installed demo commands](demo/README.md) | [Simulator requirements](demo/README.md#choose-a-demo) |
| Explore the original client interactively | [Client notebooks](tutorials/README.md#explore-the-client-notebooks) | Notebook dependencies |

For the combined Python extras, run `python -m pip install -e ".[full]"`.
CARLA, native radio tools and external services have [separate requirements](docs/installation.md#add-optional-features).

## Documentation

| Topic | Guides |
|---|---|
| Python and existing scripts | [Package API](docs/api.md) · [Client commands](docs/client.md) · [Migration](docs/migration.md) |
| Scenarios and maps | [Configuration](docs/run-configuration.md) · [Custom GeoJSON maps](docs/maps.md) · [Map conversion](utils/map_converter/README.md) |
| Visualization | [Dashboard and replay](docs/dashboard.md) · [Live streams](docs/visualization.md) · [Viewer build](viewer/README.md) |
| Learning | [Five environments, baselines and PPO results](docs/reinforcement-learning.md) |
| Communication | [V2X and Kafka](docs/v2x.md) · [OMNeT++ bridge](omnetpp_bridge/README.md) |
| Co-simulation | [CARLA and Scenic](docs/carla.md) · [Application demos](demo/README.md) · [Scenic scenarios](configs/scenic_config/scenarios/README.md) |
| Development | [Tests and releases](docs/development.md) · [Simulator checks](clients/tests/README.md) · [Reusable dashboard components](utils/dashboard/README.md) |
| Project status | [Changelog](CHANGELOG.md) · [Compatibility](docs/compatibility.md) · [Validation](docs/validation.md) · [C18 pause and future work](docs/metsr-package-roadmap.md) |

The [METS-R documentation site](https://umnilab.github.io/METS-R_doc/) covers the simulator and its wider ecosystem.

## Local model weights

The [Scenic dashboard](demo/scenic_dashboard/README.md) uses optional local models.
Keep each checkpoint, tokenizer and configuration together under `pretrained_weight/`.
See the setup for [Alpamayo2-Edge](demo/scenic_dashboard/README.md#nvidia-alpamayo-2-edge) and
[3B_AD_finetune](demo/scenic_dashboard/README.md#impromptu-vla-experimental-carla-adapter).
An existing InternVL2-1B checkpoint belongs in `pretrained_weight/InternVL2-1B/`.
Git tracks only the placeholder in this directory.

## License

Copyright © 2026 UMNILAB. Licensed under [Creative Commons Attribution 4.0 International](LICENSE).
