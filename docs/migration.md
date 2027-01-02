# Move existing scripts to the package

Scripts that run from a checkout of this repository keep working without a change. The client, the query
and control calls, the launcher and the viewer helpers now live in the `metsr` package under
[src/metsr](../src/metsr). The old modules are still there and lead to the same objects.

Move a script when you want to run it from another folder, share it with someone who has no checkout, or use what is
new: recording, dashboard, maps, radio and learning tasks.

## Install

```bash
python -m pip install -e .
```

Now `import metsr` works from every folder. See [installation](installation.md) for the optional parts.

## Change the imports

Put `metsr.` in front. Class and function names, arguments and return values are the same.

| Old import | New import |
| --- | --- |
| `from clients.METSRClient import METSRClient` | `from metsr.clients.METSRClient import METSRClient` |
| `from clients.VeinsClient import VeinsClient` | `from metsr.clients.VeinsClient import VeinsClient` |
| `from clients.KafkaDataProcessor import …` | `from metsr.clients.KafkaDataProcessor import …` |
| `from models.query_APIs… import …` | `from metsr.models.query_APIs… import …` |
| `from utils.configuration import …` | `from metsr.utils.configuration import …` |
| `from utils.simulation_launch import …` | `from metsr.utils.simulation_launch import …` |
| `from utils.visualization… import …` | `from metsr.utils.visualization… import …` |
| `from utils.dashboard… import …` | `from metsr.utils.dashboard… import …` |
| `from utils.carla_util import …` | `from metsr.utils.carla_util import …` |

`metsr.utils.util` and `metsr.utils.cosim_support` provide the notebook and co-simulation helpers.
Run [application demos](../demo/README.md) as `python -m metsr.demo.<module>` and the blank simulator as
`python -m metsr.utils.start_blank_sim`. The wheel includes `scenic_integration` for Scenic scenarios.
The transit tools, offline map converters and native `omnetpp_bridge` builds still need their source files.

An old module and its new one are the same object. Mixed imports, `isinstance` checks and patches in tests therefore keep working.

## Replace the launch code

A typical script prepares folders, starts a container, waits, connects and cleans up:

```python
from clients.METSRClient import METSRClient
from utils.util import prepare_sim_dirs, read_run_config, run_simulation_in_docker

config = read_run_config("configs/metsr_config/town05_pair.json")
folders = prepare_sim_dirs(config)
with run_simulation_in_docker(config):
    client = METSRClient(host=config.metsr_host, port=config.ports[0], sim_folder=folders[0],
                         config=config, timeout=120)
    client.tick(10)
    print(client.query_vehicle())
    client.terminate()
```

The package does it in one call. A session offers all query and control methods of the client:

```python
import metsr

with metsr.launch("configs/metsr_config/town05_pair.json", seed=42) as session:
    session.tick(10)
    print(session.query_vehicle())
```

| Before | Now |
| --- | --- |
| `client.tick(n)` | `session.tick(n)` or `session.advance_seconds(s)` |
| `client.terminate()`, `handles.cleanup()` | The end of the `with` block, or `session.close()` |
| `num_simulations`, `random_seeds`, `metsr_port` as lists | One `launch(..., seed=…)` per simulation. Ports are free ones unless you pass `port=`. For many seeds, use [`benchmark`](reinforcement-learning.md) or `Experiment` in a loop. |
| `METSRClient("localhost", 4000)` on a running simulator | `metsr.connect("localhost", 4000)`. Closing it leaves the simulator running. |
| `client.start_viz()` and `render()` | `launch(..., dashboard=True)`. The old calls still work, also as `session.client.start_viz()`. |
| `sys.exit` after a configuration mistake | `metsr.errors.ConfigurationError` |

## JSON configurations

Your files work as they are, with `parent_config` as before. `metsr.launch`, `metsr run` and the older helpers read the same
files. When `metsr.launch` starts one, it differs from the older helpers in these points:

- Settings are applied in this order: package defaults, parents, your file, then arguments of `launch`. `resolve_config(file).origins` names the
  source of each value. Two spellings of one setting, such as `demand_factor` and `rh_demand_factor`, are an error if they disagree.
- The first seed is used unless you pass `seed=`, and a free port instead of the one in the file.
- Relative paths are looked up beside the file, in your `data_root=`, and in the data that comes with the package.
- `"v2x": true` switches on Kafka telemetry, as before. A [radio](v2x.md) is separate and has no Boolean.
- Shared data is mounted read-only, and each run writes to its own folder.

## What behaves differently in old scripts

- The configuration and launch helpers raise `ConfigurationError`, a `ValueError`, where they used to print a message and end Python with
  `sys.exit(-1)`. A script that caught `SystemExit` has to change that.
- A `parent_config` that leads back to itself is an error with the chain of files. It used to recurse until Python stopped.
- `start_viz(initial_x=0.0, initial_y=0.0)` now means the origin (0, 0). Leave both out to read the origin from the run, as the default did before.
- A simulator accepts one client. If a connection attempt that timed out still holds that place, the client now tries again
  instead of failing with "Only one connection allowed".
- `live_motion.js` moved from `utils/visualization` to `src/metsr/utils/visualization`, and `requirements-profiling.txt` from
  `utils/dashboard` to `src/metsr/utils/dashboard`.

## How long the old imports stay

METS-R 2.0 keeps the old imports available in a checkout. The [changelog](../CHANGELOG.md)
will announce any removal at least one release in advance. New code belongs in
`src/metsr`. The old files only forward to it.
