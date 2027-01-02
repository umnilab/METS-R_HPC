# Configure a Python experiment

You can start from a scenario name or from a JSON file. Both take the same settings.

## Start from a scenario

`metsr list scenarios` shows what is there and whether its files are on your computer.

| Scenario | Contents | Step |
| --- | --- | --- |
| `four-zone` | 16 junctions and four zones. Starts in about four seconds. | 0.2 s |
| `four-zone-charging` | The same grid with two charging stations | 0.2 s |
| `intersection` | One signalized junction with four 400 m approaches | 0.2 s |
| `town01` to `town07`, `town10`, `town12` | Networks that match CARLA maps, without zones or demand | 0.1 s |
| `nyc` | New York City with 4,000 taxis, 40 buses and 10% of the ride requests of April 25, 2019. Needs up to 16 GB of memory. | 0.2 s |
| `nyc-rl` | The same city without a fleet or demand, for [learning tasks](reinforcement-learning.md) | 0.2 s |

```python
import metsr

with metsr.launch("four-zone", seed=7, record=1,
                  traffic={"vehicles": 20, "trips_per_hour": 600}) as session:
    session.advance_seconds(300)
    print(session.totals())
```

The same run without Python code:

```bash
metsr run four-zone --seconds 300 --seed 7 --set traffic.vehicles=20 --set traffic.trips_per_hour=600
```

Every keyword argument of `launch` and every `--set NAME=VALUE` changes one setting from the tables on this page. A name that does not exist is an
error that suggests the closest ones. A dot sets one entry of a mapping.

### Traffic, zones and stations

These settings need no input files. They are applied after each start and each reset, with the seed of the run.

| Setting | Meaning |
| --- | --- |
| `traffic` | `vehicles` at the start, `trips_per_hour` for private trips between random roads, `taxis` spread over the zones and `requests_per_hour` for rides between random zones |
| `facilities` | `zones` with `name`, `x`, `y` and `capacity`, and `charging_stations` with `x`, `y` and the number of `l2`, `dcfc` and `bus` chargers. Positions are meters of the network, or longitude and latitude with `"degrees": true`. |

`traffic` is made for trying things out. Its trips are random but repeatable, and do not describe a real city.

### Which value applies

Later sources win: package defaults, the oldest `parent_config`, its children, your file, then arguments. `metsr.resolve_config` shows the
result without starting anything:

```python
config = metsr.resolve_config("town05", overrides={"demand_factor": 1.5})
print(config["demand_factor"], config.origins["rh_demand_factor"])
```

Some settings have a second name: `demand_factor` for `rh_demand_factor`, `step_size` for `sim_step_size`, `num_taxis` for `num_etaxi`,
`num_buses` for `num_ebus`, `image` for `docker_image` and `java_options` for `jvm_options`. Two names with different values are an error.

File names are looked up in your `data_root=`, beside the JSON file and its parent folders, in the bundled data and in downloaded datasets.

### Save and repeat a run

An `Experiment` holds a run: configuration, seed, length, recording, and optionally a task with its policy, a radio and Kafka. The
dashboard exports the same file.

```python
experiment = metsr.Experiment("four-zone", {"traffic": {"trips_per_hour": 600}}, seed=7, horizon_s=300)
experiment.save("grid.json")          # every setting that was used
print(experiment.to_python())         # the same run as a script
metsr.Experiment.load("grid.json").run()
```

`metsr run grid.json` does the same. Equal files and seeds give equal traffic with the same simulator image.

## Write a JSON configuration

A JSON file in [configs/metsr_config](https://github.com/umnilab/METS-R_HPC/tree/master/configs/metsr_config) describes
a run. The launcher combines it with a [properties template](https://github.com/umnilab/METS-R_HPC/blob/master/data/Data.properties.Template)
and writes a separate `data/Data.properties` under each run directory.
Keep changes in your JSON file so they survive the next launch.

`metsr.launch("my_file.json")` starts one simulation from such a file. To start several with one call, use the launch helpers below
or [`benchmark`](reinforcement-learning.md).

### Create a two-seed experiment

Save this as `configs/metsr_config/town05_pair.json`. It uses a bundled
Town05 road network. The experiment runs METS-R alone with Kafka disabled.

```json
{
  "parent_config": "run_cosim_CARLAT5.json",
  "name": "Town05Pair",
  "num_simulations": 2,
  "random_seeds": [42, 43],
  "metsr_port": [4100, 4101],
  "sim_step_size": 0.1,
  "jvm_options": "-Xss8M -Xms256M -Xmx2G",
  "v2x": false,
  "thin_run": true
}
```

`parent_config` resolves relative to the child file. The loader reads parents
recursively and replaces each overridden field in full, including lists.
Both seeds and ports must have one entry per instance. Choose different
seeds for different output paths and check that each port is available.
If the merged configuration omits `metsr_port`, preparation selects ports.

Run the following from the repository root after [installation](installation.md).

```python
from clients.METSRClient import METSRClient
from utils.util import prepare_sim_dirs, read_run_config, run_simulation_in_docker

config = read_run_config("configs/metsr_config/town05_pair.json")
folders = prepare_sim_dirs(config)
with run_simulation_in_docker(config):
    for i, folder in enumerate(folders):
        client = METSRClient(
            host=config.metsr_host, port=config.ports[i], sim_folder=folder,
            config=config, sim_index=i, timeout=120,
        )
        try:
            client.tick(10)
            print(config.random_seeds[i], client.query_tick(), folder)
        finally:
            client.terminate()
```

Both containers launch before the loop. This short example checks them
one at a time. For simultaneous control, assign one client to each worker.
Keep the launch group open until every worker finishes. Exiting the
`with` block stops only containers owned by this launch.

### Choose settings

| Field | Effect |
| --- | --- |
| `name`, `random_seeds` | Each instance writes to `output/<name>_<timestamp>_seed_<seed>/`. |
| `network_file` | Path to the road network under `data/`. Check that your chosen dataset exists locally. |
| `zone_file`, `charging_station_file` | Base paths for the paired shapefile and CSV inputs. |
| `num_etaxi`, `num_ebus`, `rh_demand_factor` | Set fleet sizes and the ride-hailing demand multiplier. |
| `lane_access_file`, `roundabout_lateral_acceleration` | Supply a JSON lane policy under `data/` and a lateral acceleration cap in m/s². |
| `sim_step_size` | Simulated seconds per tick. A value of `0.1` advances one second in ten ticks. |
| `car_following_model` | Select `IDM` (default), `HERMAN`, `KRAUSS`, `WIEDEMANN74` or `WIEDEMANN99`. |
| `lane_changing_model` | Select `AHMED` (default) or `LC2013`. |
| `desired_speed_std` | Standard deviation of drivers' desired speeds in m/s. The default is 0.5. Zero turns off random speed variation. |
| `herman_min_gap` | Bumper clearance in meters for `HERMAN` predictive braking. The default is 2.5. Zero keeps the stopping check active with no extra clearance. |
| `k_shortest_path`, `k_value`, `theta_logit` | With `k_shortest_path` set to `true`, drivers choose among the `k_value` fastest routes by a logit model with scale `theta_logit` (per second). Otherwise they take the fastest route. |
| `dispatching_controlled_by_control_apis`, `repositioning_controlled_by_control_apis`, `charging_controlled_by_control_apis` | Leave these decisions to your controller. Enable only the ones it will make. |
| `v2x` | Enable simulator messages for [Kafka](v2x.md). Turn it off for a run without a broker. |
| `enable_trajectory_binary_write`, `json_output` | Enable binary recordings for [playback](visualization.md) or legacy JSON output. |
| `thin_run` | Mount shared inputs read-only and write each run's properties separately. The default copies the data tree. |
| `docker_image`, `docker_cpus`, `docker_memory`, `jvm_options` | Select a simulator image and tune resources per container. |

#### Compare driver models

The [fundamental diagram tutorial](../tutorials/README.md#compare-car-following-models)
varies the number of cars on a one-lane circular network and measures speed and
flow for all five models with the same seed and speed limit.

`car_following_model`, `lane_changing_model`, `desired_speed_std` and
`herman_min_gap` each accept one value or a list in simulation order. Use
finite, non-negative numbers for the speed deviation and bumper clearance.
SIM stops at startup if it encounters an unknown model.

Add these fields to the two-seed experiment to run IDM and HERMAN
with random speed variation disabled.

```json
{
  "car_following_model": ["IDM", "HERMAN"],
  "desired_speed_std": 0,
  "herman_min_gap": 2.5
}
```

The defaults changed with [SIM's driver model update](https://github.com/umnilab/METS-R_SIM/blob/d9e6ed792050053b84c4ba7764fed43a26efacdf/docs/driver-models.md#changes-to-the-sample-settings).
Runs that previously inherited `HERMAN` now use `IDM`. Set
`"car_following_model": "HERMAN"` to keep that model. Trajectories can
still change with the new braking and lane-change rules.

- AHMED now uses minimum lead and lag gaps of 0.9144 and 1.524 meters for
  both required (`min_lead`, `min_lag`) and optional (`min_lead_dlc`,
  `min_lag_dlc`) changes. `mlc_gamma` sets `MLCgamma` in inverse square meters.
- Krauss now chooses acceleration every tick. Wiedemann 74 uses one tick
  for its collision response. Both Wiedemann models disable the jerk limit
  by default.
- LC2013 enables keeping right and adapts its lookahead to speed by default.

The launcher fills in `DESIRED_SPEED_STD` and `HERMAN_MIN_GAP` when an older
template omits them. Explicit JSON settings override template values.

#### Set charging behavior

Use fractions of battery capacity for both settings. The launcher writes
`charging_taper_start_soc` to `CHARGING_TAPER_START_SOC` and
`charging_target_soc` to `CHARGING_TARGET_SOC` in each run's
`Data.properties`. By default, charging power starts decreasing at 80%
(`0.8`) and the session ends at 90% (`0.9`).

Each field accepts a number or a list in simulation order. For example,
add these fields to the two-seed experiment to compare two charging curves.

```json
{
  "charging_taper_start_soc": [0.7, 1.0],
  "charging_target_soc": 0.85
}
```

Both runs stop at 85%. The first reduces power after 70%. The second
charges at rated power throughout. The taper start can range from 0 to 1.
Setting it at or above the target disables tapering. The target must be
greater than 0 and at most 1.

With `charging_controlled_by_control_apis` enabled, no vehicle charges on its
own. Your controller has to [send taxis, buses and private EVs to a charger](client.md#send-vehicles-to-charge).
It should watch their battery levels, because a vehicle with an empty battery
keeps driving. Simulator images built before December 26, 2026 let buses and
private EVs charge on their own, so controllers written for them need to add both.

## Keep what you need to repeat a run

A run of `metsr.launch` or `metsr run` writes all of this to `run.json` in its folder: resolved settings, seed, image digest, package
version, commit, map and dataset versions, and platform. For the older helpers, retain the JSON file and its parents, the HPC commit,
the resolved simulator image digest, the seeds and each generated properties
file. An image tag can change between runs. Use `docker_image` with an
immutable digest to repeat a specific build.

See the [configuration loader](https://github.com/umnilab/METS-R_HPC/blob/master/utils/configuration.py),
[properties mapping](https://github.com/umnilab/METS-R_HPC/blob/master/utils/simulation_setup.py) and
[simulator configuration reference](https://github.com/umnilab/METS-R_SIM/blob/master/docs/configuration.md)
for the exact field mappings and simulator defaults.
