# Install the metsr Python package

[Project README](../README.md) · [Tutorials](../tutorials/README.md) · [Tested versions](compatibility.md)

## Set up the environment

Follow the [checkout and installation steps](../README.md#install) for Git, Python 3.10 or
newer and Docker. Use Docker Engine on Linux or Docker Desktop with Linux containers and
host networking enabled on Windows or macOS. The client reaches the simulator on `localhost`.
For Java or Apptainer, see [other backends](#use-java-or-apptainer).

The editable install (`python -m pip install -e .`) makes `import metsr` available in any
folder in that Python environment. Changes in the checkout take effect without reinstalling
the package. Rerun the install command when dependencies change.

Docker pulls the latest published METS-R SIM image from GitHub Container Registry
on each launch. The image includes Java, so you can run the simulator without
installing a JDK or building METS-R SIM locally.

On Linux (including WSL), run Python as the user who owns the checkout.
The Java 25 image defaults to `10001:10001`. The launcher passes your non-root
UID and GID to Docker so the simulator can write logs and results in the run
directory even with permissions set to `0755`. An explicit `--user` or `-u`
in `docker_args` or `METSR_DOCKER_ARGS` takes precedence.

## Check the first run

`docker version` should report both a client and a server. Run `metsr check` and
confirm the `core` row says `ready`. The core includes the dashboard even if
the optional `dashboard` row says `missing`.

Run `python tutorials/quickstart.py` from the repository root. Follow
[Record and replay traffic](../tutorials/README.md#record-and-replay-traffic)
to verify the recording, open its report and replay it in the browser.
You can [repeat the experiment from the terminal or browser](../tutorials/README.md#repeat-the-experiment-from-the-terminal-or-browser)
using the same seed and traffic settings.

## Choose a simulator image

The package and original clients use `ghcr.io/umnilab/mets-r_sim:java25` with
`--pull=always` by default. The [training container](reinforcement-learning.md#repeat-these-results)
uses the same tag when you build it.

- **To run offline**, pull the image once while online with
  `docker pull ghcr.io/umnilab/mets-r_sim:java25`. Then pass `docker_pull="never"`
  to `metsr.launch` or set `METSR_DOCKER_PULL=never` before starting Python.
- **To repeat a run with the same simulator**, copy the full image name and digest
  from `software.simulator_image` in `run.json`. Pass it to `metsr.launch` as
  `docker_image` or set `METSR_DOCKER_IMAGE`. For a digest, the default pull policy
  is `missing`, so Docker reuses a local copy when available.

### Build the local simulator

This step is optional. To reproduce the [reference tests](development.md#check-a-real-simulator),
build [METS-R SIM `e1cd514`](https://github.com/umnilab/METS-R_SIM/commit/e1cd51439399de1344a0c1d901a2b1ecd34cc807)
with JDK 25.

If you already have this revision checked out in METS-R_SIM, run just the Maven and
Docker build commands in that checkout. Otherwise start in a fresh directory.
On Windows, replace `./mvnw` with `.\mvnw.cmd` in PowerShell.

```bash
git clone https://github.com/umnilab/METS-R_SIM.git
cd METS-R_SIM
git switch --detach e1cd51439399de1344a0c1d901a2b1ecd34cc807
./mvnw verify
docker build -t metsr-sim:e1cd514 .
```

Back in the HPC Python environment, select the local image explicitly.

```python
import metsr

with metsr.launch("four-zone", seed=42, docker_image="metsr-sim:e1cd514", docker_pull="never") as sim:
    print(sim.query_capabilities()["taxiPickupLocation"])  # roadEntry
```

To use this image across scripts or tests, set `METSR_DOCKER_IMAGE=metsr-sim:e1cd514`
and `METSR_DOCKER_PULL=never` before starting Python. To use this local image in
the training container, replace `--pull` in the [training build command](reinforcement-learning.md#repeat-these-results)
with `--build-arg SIMULATOR=metsr-sim:e1cd514`.

### Use Java or Apptainer

For a Java launch, set `METSR_SIMULATOR_JAR` to the absolute path of
`METS_R/target/mets-r.jar` in the verified simulator checkout. Keep its `lib` directory.
Apptainer uses `docker://ghcr.io/umnilab/mets-r_sim:java25` by default.
To use a local SIF, set `METSR_APPCONTAINER_IMAGE` to its path.

## Add optional features

The two packages of a plain installation (`networkx` and `websockets`) are enough for simulations, recordings, replays, reports and
the dashboard. Install individual extras with `python -m pip install -e ".[rl,viz]"` or combine all the extras except `carla` with `python -m pip install -e ".[full]"`.

| Extra | Adds | Also needed |
| --- | --- | --- |
| `dashboard` | Camera pictures and uncommon map projections in the [dashboard](dashboard.md) | |
| `viz` | Figures of results and learning curves | |
| `rl` | [Gymnasium tasks](reinforcement-learning.md), policies and benchmarks | |
| `sb3` | Training with Stable-Baselines3 and PyTorch, and everything in `rl` | About 1 GB for PyTorch |
| `kafka` | [Telemetry through Kafka](v2x.md#read-telemetry) | A broker. Docker can start a private one. |
| `v2x` | SAE J2735 messages in UPER | ASN.1 schemas that you license from SAE. Every radio works without them. |
| `carla` | [Co-simulation with CARLA](carla.md) and camera videos | CARLA server and the `carla` package of the same version |
| `full` | All of the above except `carla` | |

Install each external program only when you use the corresponding feature.

| Program | Needed for |
| --- | --- |
| Docker | Every run, unless you use one of the next two |
| Java 25 and a simulator build | `backend="java"` with `simulator_jar=`, or `--backend java` with `METSR_SIMULATOR_JAR` |
| Apptainer or Singularity | `backend="apptainer"` or `--backend apptainer`, on machines without Docker such as clusters |
| Bash, OMNeT++ 6.1 with Veins 5.3.1 or Simu5G 1.4.4 | [Packet simulation of radio messages](v2x.md#run-a-radio). On Windows they run in WSL. |
| CARLA 0.9.15, Scenic | [Co-simulation](carla.md) |
| FFmpeg | Camera videos. The `carla` extra has its own copy. |
| Chrome, Edge or Firefox | Dashboard and replays |

## Install from a wheel

Build a wheel from the repository root. The install command below includes the `rl` extra.
Use the actual filename printed by the build if the version differs.

```bash
python -m pip install build
python -m build
python -m pip install "dist/metsr-2.0-py3-none-any.whl[rl]"
```

A wheel includes the synthetic networks and Town05. Run `metsr datasets download carla-towns`
for Town01 through Town07 and Town10. Use `metsr datasets download carla-town12` for Town12
or `metsr datasets download nyc` for New York City. A checkout has these datasets already.
Downloads are checked against known digests and stored in `~/.metsr`. Set `METSR_HOME` for another folder.

The [tutorial scripts and notebooks](../tutorials/README.md) live in the repository.
Keep a checkout for those examples even when using a wheel.

## Work through the notebook

Follow the [package notebook setup](../tutorials/README.md#use-the-package-in-jupyter)
and run [the basic tutorial](../tutorials/basic_tutorial.ipynb). Check that the clock
reaches five seconds before reset and that the one-minute recording has 61 samples.
Continue with [advanced experiments](../tutorials/advanced_commands.ipynb) for
co-simulation, charging, dispatch, saved states and messaging.

## Original client notebooks

For scripts using `METSRClient`, follow the [client notebook setup](../tutorials/README.md#explore-the-client-notebooks)
and open the [original basic tutorial](../tutorials/client_commands/basic_tutorial.ipynb).

1. Run **Setup**, then **Section 1**. This section uses Town06. The optional live
   visualization in **Section 2.7** uses Town05 (viewer ID 8). Both run entirely
   in METS-R, so you can leave CARLA and Kafka stopped.
2. Run the preparation, launch and connection cells in order. Each launch
   chooses a free port and mounts the shared inputs read-only. Wait for
   `Connection established!` before stepping. You can skip the offline viewer.
3. After `client.tick(1000)`, run `print(client.query_tick())`. From a
   fresh tick-zero run the result should be `1000`, or 100 simulated seconds
   with the supplied 0.1-second step.
4. Terminate the current client before starting the next experiment. If you
   interrupt startup before the client connects, `config.launch_handles.cleanup()`
   stops just that launch. Keep the printed run directory until shutdown.

Continue with the [advanced client tutorial](../tutorials/client_commands/advanced_commands.ipynb)
for longer experiments, or use [run configurations](run-configuration.md)
to change the network or number of simulations.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| `metsr` is missing or Python cannot import `metsr` | Activate the [project environment](../README.md#install). Run `python -m pip install -e .` from the repository root, then `python -m metsr check`. |
| Python cannot import `clients` or `utils` | Start in the repository root and select the kernel with the project dependencies. `import metsr` works from every folder. |
| Something optional is missing | Run `metsr check`. Every line that says `missing` has the command to install it. |
| Docker cannot pull the simulator | Run `docker pull ghcr.io/umnilab/mets-r_sim:java25` to check access to GitHub Container Registry. Check any [image and pull settings](#choose-a-simulator-image) you changed. |
| Docker reports `No such image` with `docker_pull="never"` | Run `docker image inspect <image>` in the same Docker context. Pull the missing image while online or select an existing local tag. |
| Docker starts but METS-R reports `Permission denied` writing logs or trajectories | Check that your account can write to `output/`. Remove any stale Docker user override and run `prepare_sim_dirs(config)` again to create a fresh directory. |
| `Docker cannot read its run directory` | Docker Desktop for Windows cannot read folders more than 16 levels below the drive. Pass a shorter `output_dir=` or `--output`. |
| `The simulator did not start` | The message has the last lines of the simulator's log and names the run directory. Everything that was started has been stopped again. |
| `import gymnasium` fails with an `inspect` or `typing` error on Python 3.10.0 to 3.10.11 | Gymnasium 1.4 needs a newer Python 3.10. Install the `rl` extra, which picks 1.3 there, or update Python. |
| Another program holds the simulator | One simulator accepts one client. Close the notebook or script that is connected. |
| The client is waiting for a running simulator | Check host networking, `config.ports[0]` and the startup progress in the run's `logs/mets_r.log`. |
| The container exited or Docker removed it | Check `logs/mets_r.log` and `logs/startup_<container-id>.log` in the printed run folder. After correcting the error, rerun the preparation and launch cell before the connection cell. |
| The viewer cannot find a recording | Check that binary trajectory output is enabled and the simulation has written a manifest. See [visualization](visualization.md). |
