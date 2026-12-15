# Develop and test METS-R HPC

Install the [client and notebook dependencies](installation.md), then work
from the HPC repository root. The Python tests use the standard library's
`unittest` runner. Most use offline fixtures and fake simulators, so you can
check client behavior before launching a container.

## Find the implementation

| Location | Responsibility |
| --- | --- |
| [clients/METSRClient.py](https://github.com/umnilab/METS-R_HPC/blob/master/clients/METSRClient.py) | Connection, readiness, retries, profiling, API discovery, reset and restart decisions |
| [models/query_APIs](https://github.com/umnilab/METS-R_HPC/tree/master/models/query_APIs) and [models/control_APIs](https://github.com/umnilab/METS-R_HPC/tree/master/models/control_APIs) | Simulator commands grouped by topic |
| [utils/util.py](https://github.com/umnilab/METS-R_HPC/blob/master/utils/util.py) | Notebook imports, Kafka workflow and viewer URLs |
| `utils/primitives.py` and `utils/configuration.py` | Value conversion, socket probes, path handling and configuration loading |
| `utils/simulation_setup.py` and `utils/simulation_commands.py` | Properties, run directories, JVM arguments and resource limits |
| `utils/simulation_launch.py` and `utils/simulation_handles.py` | Java, Docker and Apptainer launch, timing and cleanup |
| `utils/simulation_diagnostics.py` | Fatal log excerpts and startup timings |
| [utils/visualization](https://github.com/umnilab/METS-R_HPC/tree/master/utils/visualization) | Live frame queries, binary encoding, file servers, discovery and cleanup |
| [utils/dashboard](https://github.com/umnilab/METS-R_HPC/blob/master/utils/dashboard/README.md) | Reusable dashboard components and profiling |
| [scenic_integration](https://github.com/umnilab/METS-R_HPC/tree/master/scenic_integration) | Shared Scenic runtime and simulator adapters |
| [demo/scenic_dashboard](https://github.com/umnilab/METS-R_HPC/blob/master/demo/scenic_dashboard/README.md) | Application assets, support modules and orchestration |

## Add a client command

1. Choose the corresponding query or control topic. Place the public method
   in the appropriate mixin. Keep the workflow in the method and extract
   helpers for logic shared by several operations.
2. Describe inputs, units, return values and failures in the docstring.
   Check the entry with `METSRClient.list_apis()` as shown in the
   [client guide](client.md). The public signature and docstring also
   supply the generated API reference.
3. Add a test for the request payload, expected response and error cases.
   Update the relevant guide and any notebook that calls the changed API.

Implementation modules import helpers from their owning modules. For
example, the properties helper lives in `utils.simulation_setup` and the
binary frame encoder in `utils.visualization.protocol`. `utils.util` exposes
convenient imports for scripts. The client manages visualization state
during initialization, restart and close. Keep application-specific imports
in `demo/` so shared modules work independently of dashboard launchers.

## Run targeted tests

Run the suite for the component you changed. Explicit discovery paths
avoid overlooking tests in nested folders.

```bash
# Client lifecycle and communication
python -m unittest discover -s clients/tests -v

# Query and control API requests and responses
python -m unittest discover -s models/tests -v

# Configuration, launch, visualization and shared dashboard components
python -m unittest discover -s utils/tests -v
python -m unittest discover -s utils/dashboard/tests -v

# Scenic controllers, runtime and dashboard
python -m unittest discover -s configs/scenic_config/tests -v
python -m unittest discover -s demo/scenic_dashboard/tests -v

# Radio bridge script generation and launch arguments
python -m unittest discover -s omnetpp_bridge/tests -v
```

You can also select one file, method or group of test names.

```bash
python -m unittest discover -s clients/tests -p "test_client_lifecycle.py" -v
python -m unittest -v clients.tests.test_client_lifecycle.ClientLifecycleTests.test_constructor_waits_for_ready_before_registration
python -m unittest discover -s clients/tests -k restart -v -f
```

Check the test count and skipped cases. `-v` shows why a test was skipped
and `-f` stops at the first failure. If the count is zero, check the working
directory, discovery path and filename filter.

The radio bridge checks require Bash. Some Scenic checks require map assets,
the CARLA Python API, the [Scenic fork](https://github.com/umnilab/METS-R_HPC/blob/master/configs/scenic_config/scenarios/README.md),
PyTorch or a PCLA checkout specified by `PCLA_HOME`.

## Check a real simulator

Run `python tutorials/first_run.py` after changing the launcher or connection
code. It checks that the simulator responds and advances by ten ticks.
For release verification, also exercise the changed commands against the
target image and record its digest alongside the HPC commit. The first
example covers startup, stepping and shutdown only.
