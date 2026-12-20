# Install METS-R HPC and run the notebook

The Python client runs on your machine. Docker runs the Java simulator.
You can run a traffic simulation using only these two components. The
[CARLA](carla.md) and [Kafka](v2x.md) integrations have additional requirements.

## Set up the environment

1. Install Git and Python 3.10 or newer. Use a fresh Python environment for the project.
2. Start Docker Engine on Linux or Docker Desktop with Linux containers on Windows or macOS.
   In Docker Desktop, select **Settings → Resources → Network → Enable host networking**,
   apply the change and restart. The Python client uses the host network to reach the simulator
   on `localhost`.
3. Clone the repository and run these commands in a terminal.

```bash
git clone https://github.com/umnilab/METS-R_HPC.git
cd METS-R_HPC
python -m venv .venv
```

Activate the environment in your shell.

| Shell | Command |
| --- | --- |
| PowerShell | `.\.venv\Scripts\Activate.ps1` |
| Bash or Zsh on Linux or macOS | `source .venv/bin/activate` |

From the repository root, install the two dependencies for the first run and verify the Docker
daemon and the Python import.

```bash
python -m pip install networkx "websockets>=14"
docker version
python -c "from clients.METSRClient import METSRClient; print(len(METSRClient.list_apis()))"
```

Docker should report both a client and a server version. The Python command
should print a positive count, even before the first simulator starts.
The launcher pulls `ghcr.io/umnilab/mets-r_sim:java25` on each launch by
default. Allow access to the registry and enough space for the image and run data.

On Linux (including WSL), run Python as the user who owns the checkout.
The Java 25 image defaults to `10001:10001`. The launcher passes your non-root
UID and GID to Docker so the simulator can write logs and results in the run
directory even with permissions set to `0755`. An explicit `--user` or `-u`
in `docker_args` or `METSR_DOCKER_ARGS` takes precedence.

## Check the first run

Run the [first example](https://github.com/umnilab/METS-R_HPC/blob/master/tutorials/first_run.py) from the repository root.

```bash
python tutorials/first_run.py
```

The example launches a Town05 simulator, checks a ten-tick advance and stops
only its own container. Use this example on shared machines. The
[first simulation walkthrough](https://umnilab.github.io/METS-R_doc/Started.html)
explains the steps.

## Work through the notebook

Open the [basic tutorial](https://github.com/umnilab/METS-R_HPC/blob/master/tutorials/basic_tutorial.ipynb) with the
same Python environment.

```bash
python -m pip install -r requirements.txt jupyterlab
python -m jupyterlab tutorials/basic_tutorial.ipynb
```

**Before you run a cell**, check for `clear_all()`. This helper stops matching
METS-R Docker containers, including other experiments. Skip those calls if
you share a Docker daemon or already have simulations running.

1. Run **Setup**, then **Section 1**. Check that port 4000 is free. This
   section loads a road network from a CARLA map and runs it entirely in
   METS-R. You can leave CARLA closed.
2. To skip Kafka, insert `config.v2x = False` immediately after
   `config = read_run_config(...)` and before `prepare_sim_dirs(config)`.
   Run the preparation, launch and connection cells. Wait for
   `Connection established!`. You can skip the optional offline viewer.
3. After `client.tick(1000)`, run `print(client.query_tick())`. From a
   fresh tick-zero run the result should be `1000`, or 100 simulated seconds
   with the supplied 0.1-second step.
4. Run `client.terminate()` before starting a new experiment. Each section
   opens its own connection. If a cell reloads a configuration, apply the
   same Kafka override again for runs without streaming.

Continue with the [advanced tutorial](https://github.com/umnilab/METS-R_HPC/blob/master/tutorials/advanced_commands.ipynb)
for longer experiments, or use [run configurations](run-configuration.md)
to change the network or number of simulations.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Python cannot import `clients` or `utils` | Start in the repository root and select the kernel with the project dependencies. |
| Docker cannot pull the image | Try `docker pull ghcr.io/umnilab/mets-r_sim:java25` to see the registry response. |
| Docker starts but METS-R reports `Permission denied` writing logs or trajectories | Check that your account can write to `output/`. Remove any stale Docker user override and run `prepare_sim_dirs(config)` again to create a fresh directory. |
| The client cannot connect | Check host networking and the selected port, then inspect `logs/mets_r.log` in the run directory printed by the notebook. |
| The viewer cannot find a recording | Check that binary trajectory output is enabled and the simulation has written a manifest. See [visualization](visualization.md). |
