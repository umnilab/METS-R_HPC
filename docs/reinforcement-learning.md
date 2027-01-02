# Reinforcement learning

METS-R tasks are [Gymnasium](https://gymnasium.farama.org) environments that run on the simulator.
Each one comes with rule-based controllers to compare against. Four tasks have
[PPO](https://stable-baselines3.readthedocs.io/en/master/modules/ppo.html) learning curves.

- [TaxiDispatch-v0](#taxidispatch-v0): which taxi takes which request?
- [EVCharging-v0](#evcharging-v0): when, where and how do electric taxis charge?
- [TrafficSignal-v0](#trafficsignal-v0): which approach gets green?
- [TaxiRebalancing-v0](#taxirebalancing-v0): where should idle taxis move ahead of demand?

The fifth task, [ConnectedTrafficSignal-v0](#observe-through-a-radio), uses radio messages
to observe traffic by default.

## Start

Follow [Install](../README.md#install) and the [traffic signal tutorial](../tutorials/README.md#control-a-traffic-signal)
for a complete example with expected output. To run environments and compare rules,
install the Gymnasium extra from the repository root.

```bash
python -m pip install -e ".[rl]"
```

Run one minute of traffic with a random action every five seconds.

```python
import metsr

with metsr.make("TrafficSignal-v0", decision_seconds=5, horizon_seconds=60) as env:
    observation, info = env.reset(seed=1)
    env.action_space.seed(1)
    while True:
        observation, reward, terminated, truncated, info = env.step(env.action_space.sample())
        if terminated or truncated:
            break
    print(info["reward_terms"], info["metrics"])
```

Compare two rules on the same ten episodes, with four simulators at once:

```python
import metsr

if __name__ == "__main__":  # Needed because workers are separate processes.
    print(metsr.benchmark(["fixed-time", "longest-queue"], "TrafficSignal-v0", seeds=10, workers=4))
```

Try the [short PPO exercise](../tutorials/README.md#train-and-evaluate-ppo) first.
For a full training run with a learning curve and a comparison against the rules, use the following commands.

```bash
python -m pip install -e ".[sb3]"
python tutorials/train_policy.py TrafficSignal-v0
```

`metsr.list_tasks()` and `metsr.list_policies("TrafficSignal-v0")` show what is available.
`metsr.check_compatibility(task, scenario)` explains why a combination cannot run, before anything starts.

## Learning curves

Each figure shows three training runs that differ in their seeds. After every fifteenth of the
training, the policy played the same ten episodes, which it never trains on. The dashed
lines are the rules on those ten episodes.

### TaxiDispatch-v0

![Learning curve of PPO on TaxiDispatch-v0](images/TaxiDispatch-v0.png)

PPO passes the nearest-taxi rule within the first 20,000 steps and ends level with `matching`, which
solves an assignment problem at every decision.
Data: [curve](results/TaxiDispatch-v0-learning-curve.csv), [rules](results/TaxiDispatch-v0-curve-references.csv).

### EVCharging-v0

![Learning curve of PPO on EVCharging-v0](images/EVCharging-v0.png)

PPO learns to charge in time within about 16,000 steps and then stops improving. It stays below the
`price-aware` rule, which charges before and after the price peak.
Data: [curve](results/EVCharging-v0-learning-curve.csv), [rules](results/EVCharging-v0-curve-references.csv).

### TrafficSignal-v0

![Learning curve of PPO on TrafficSignal-v0](images/TrafficSignal-v0.png)

The untrained policy hardly ever changes the phase, so queues grow without limit. PPO passes all rules after
about 100,000 steps.
Data: [curve](results/TrafficSignal-v0-learning-curve.csv), [rules](results/TrafficSignal-v0-curve-references.csv).

### TaxiRebalancing-v0

![Learning curve of PPO on TaxiRebalancing-v0](images/TaxiRebalancing-v0.png)

PPO passes `min-cost-flow` and ends level with `greedy-rebalancing`.
Data: [curve](results/TaxiRebalancing-v0-learning-curve.csv), [rules](results/TaxiRebalancing-v0-curve-references.csv).

## Comparison on new episodes

After training, the final policies and the rules played 20 further episodes that no curve had used.
These episodes differ from those in the curves, and so do the average rewards. Compare policies within one table.
Intervals are 95% confidence intervals over episodes. The difference column pairs policies by episode, which
removes most of the variation between episodes.

**TaxiDispatch-v0**: PPO and `matching` are equally good. The differences are smaller than their uncertainty.

| Policy | Reward | Difference to `matching` | Service rate | Mean wait (min) | Empty distance (km) |
| --- | --- | --- | --- | --- | --- |
| `matching` | 1.0 ± 9.1 | – | 0.87 | 3.12 | 112.6 |
| PPO, run 3 | 0.4 ± 8.7 | −0.6 ± 2.2, better on 7 of 20 | 0.86 | 3.12 | 106.3 |
| PPO, run 1 | 0.4 ± 8.3 | −0.6 ± 1.9, better on 8 of 20 | 0.86 | 3.16 | 107.6 |
| PPO, run 2 | −1.0 ± 8.4 | −2.1 ± 2.3, better on 8 of 20 | 0.86 | 3.25 | 108.7 |
| `nearest-taxi` | −21.4 ± 12.8 | −22.4 ± 4.2, better on 0 of 20 | 0.85 | 4.38 | 127.4 |
| `no-op` | −233.1 ± 13.1 | −234.1 ± 4.8, better on 0 of 20 | 0.00 | 4.82 | 0.0 |

**EVCharging-v0**: PPO beats the two rules that ignore prices and loses to `price-aware`.

| Policy | Reward | Difference to `price-aware` | Service rate | Mean wait (min) | Charging cost ($) |
| --- | --- | --- | --- | --- | --- |
| `price-aware` | 117.4 ± 10.9 | – | 0.99 | 3.52 | 88.8 |
| PPO, run 3 | 105.5 ± 7.4 | −11.9 ± 6.5, better on 5 of 20 | 0.99 | 3.81 | 97.8 |
| PPO, run 1 | 105.5 ± 8.5 | −11.9 ± 6.3, better on 6 of 20 | 0.99 | 3.80 | 99.0 |
| PPO, run 2 | 105.4 ± 9.4 | −12.1 ± 6.5, better on 3 of 20 | 0.99 | 3.75 | 98.8 |
| `charge-spread` | 98.8 ± 11.4 | −18.6 ± 6.1, better on 0 of 20 | 0.98 | 3.61 | 97.9 |
| `charge-below` | 94.1 ± 12.2 | −23.3 ± 6.9, better on 0 of 20 | 0.97 | 3.76 | 97.1 |
| `no-op` | −151.2 ± 10.1 | −268.6 ± 9.6, better on 0 of 20 | 0.40 | 5.67 | 0.0 |

**TrafficSignal-v0**: every PPO run beats every rule, on at least 18 of 20 episodes against the best one.

| Policy | Reward | Difference to `longest-queue` | Mean delay (s) | Mean queue (vehicles) | Switches |
| --- | --- | --- | --- | --- | --- |
| PPO, run 1 | −229.9 ± 21.6 | +23.4 ± 9.2, better on 19 of 20 | 24.4 | 6.4 | 112 |
| PPO, run 2 | −230.1 ± 21.5 | +23.2 ± 9.7, better on 18 of 20 | 24.6 | 6.4 | 116 |
| PPO, run 3 | −230.9 ± 21.4 | +22.4 ± 9.7, better on 18 of 20 | 24.5 | 6.4 | 111 |
| `longest-queue` | −253.3 ± 25.0 | – | 27.0 | 7.0 | 116 |
| `max-pressure` | −299.1 ± 22.3 | −45.9 ± 9.5, better on 1 of 20 | 27.5 | 8.3 | 98 |
| `fixed-time` | −511.4 ± 43.7 | −258.1 ± 27.8, better on 0 of 20 | 41.7 | 14.2 | 79 |

**TaxiRebalancing-v0**: PPO and `greedy-rebalancing` are equally good.

| Policy | Reward | Difference to `greedy-rebalancing` | Service rate | Mean wait (min) | Empty distance (km) |
| --- | --- | --- | --- | --- | --- |
| PPO, run 3 | 28.6 ± 6.8 | +2.0 ± 4.7, better on 11 of 20 | 0.85 | 4.33 | 19.1 |
| PPO, run 2 | 26.8 ± 7.7 | +0.2 ± 3.6, better on 10 of 20 | 0.85 | 4.39 | 18.7 |
| `greedy-rebalancing` | 26.6 ± 7.8 | – | 0.85 | 4.44 | 18.8 |
| PPO, run 1 | 26.2 ± 7.1 | −0.4 ± 4.2, better on 10 of 20 | 0.85 | 4.38 | 19.3 |
| `min-cost-flow` | 15.1 ± 8.1 | −11.5 ± 5.3, better on 3 of 20 | 0.80 | 4.28 | 12.1 |
| `no-op` | −37.0 ± 10.1 | −63.7 ± 8.0, better on 0 of 20 | 0.62 | 4.70 | 0.0 |

Every episode is in the `*-comparison.csv` files in [results/](results/), with its seed, all metrics and each reward term. The
`*-episode.json` files show one of these episodes in detail, with a row for each request or vehicle. `evaluate` and `benchmark`
write such a file for every episode. You can recompute the counts, waiting times and delays from it.

These are results of PPO with nearly default settings on small synthetic networks. Nobody tuned the
hyperparameters, and three runs are few. They show that the tasks can be learned. They do
not rank algorithms.

## Tasks

All numbers in observations are scaled to 0–1. `env.schema()` names the entries, for example the order of the zones.
Actions outside the action space raise an error. Choices that are impossible at the moment, such as sending a busy taxi,
are refused, counted in `refused_choices` and listed in `info["action"]`.

| | TaxiDispatch-v0 | EVCharging-v0 | TrafficSignal-v0 | TaxiRebalancing-v0 |
| --- | --- | --- | --- | --- |
| Decision interval | 30 s | 120 s | 5 s | 300 s |
| Episode | 1 h, 120 decisions | 3 h, 90 decisions | 30 min, 360 decisions | 1 h, 12 decisions |
| Fleet or demand | 6 taxis, 100 requests/h | 8 taxis, 90 requests/h | 1,700 vehicles/h | 12 taxis, 150 requests/h |
| Default scenario | `four-zone` | `four-zone-charging` | `intersection` | `four-zone` |
| New York (`nyc-rl`) | with `zones=` | with `zones=` and `stations=` | no | with `zones=` |
| Controlled by the task | dispatching, repositioning, charging | dispatching, repositioning, charging | signals | dispatching, repositioning, charging |
| Ends early | never | never | never | never |

These episodes end at the horizon with `truncated=True`. Both `decision_seconds` and `horizon_seconds` must be positive
whole multiples of the simulator step (normally 0.2 s). The horizon must also contain a whole number of decisions.
For example, a 5 s decision interval allows a 10 s horizon. A 6 s horizon raises `ConfigurationError` before launch.
Measure elapsed episode time by subtracting the `time_s` returned by `reset()` from the latest `info["time_s"]`.
Fleet setup can advance the simulator clock before the episode begins.

### Taxi dispatch

- **Action**: one number per taxi, `MultiDiscrete([7] * 6)`. `0` waits. `k` takes the request that this taxi can reach k-th fastest,
  among the six that have waited longest. If several taxis choose the same request, the fastest one gets it.
- **Observation**: for each taxi and choice, the pickup time, how long the request has waited, its place in line and how many
  taxis are faster. Also each taxi's zone, which taxis are idle, waiting requests per zone, and the time.
- **Reward** per decision: `pickups − 0.1 · waiting_min − 2 · abandoned − 0.2 · empty_km`
- **Rules**: `matching` finds the pairs with the lowest total pickup time. `nearest-taxi` serves the longest-waiting request first.

Requests give up after five minutes without a taxi. `waiting_min` counts the minutes that all requests together waited for their
pickup, including those that already have a taxi.

The rider boards at the entrance of the pickup road (`taxiPickupLocation="roadEntry"`).
The pickup estimate and `empty_km` exclude that road. Drop-off occurs at the far end of the destination road.
Estimates use free-flow road costs, so traffic and turns available from the taxi's lane can change the actual pickup time.

After a dead-end drop-off, `query_taxi()` includes `lastDeparturableRoadId` and `deadEndRecoverySeconds`.
For example, if a taxi drove from B into a dead end C in 20 seconds, the next route starts from the end of B
after a 20-second return. The estimate adds no extra distance for the return. Both fields are absent during
normal operation. A zero delay with a road ID means the taxi has already returned to that junction.

### EV charging

- **Action**: one number per taxi, `MultiDiscrete([5] * 8)`. `0` stays in service. `1 + 2 · station + type` drives to a station, with type 0 for Level 2 (10 kW)
  and 1 for DC fast (100 kW).
- **Observation**: charge level, idle and charging taxis, travel time to each station, free chargers and queues by
  station and type, the price now and in ten minutes, waiting requests, and the time.
- **Reward** per decision: `pickups − abandoned − 0.05 · waiting_min − charging_cost − 0.5 · missing_kwh − 5 · stranded`
- **Rules**: `price-aware` charges early while energy is cheap and late in the peak. `charge-below` drives to the nearest DC fast charger below a
  fixed level. `charge-spread` does too, but avoids stations whose fast chargers are taken.

A fixed rule matches taxis with requests, so policies differ only in charging. Requests give up after eight minutes. Energy costs $0.25 (Level 2) or $0.50 (DC fast) per kWh, and
2.5 times as much in the middle hour. `missing_kwh` is counted once, at the end: it is the energy that the batteries hold less
than at the start, so draining them saves nothing. Batteries hold only 12 kWh. With real battery sizes, charging would hardly matter
within three hours.

While the task controls charging, private EVs and buses do not charge on their own. The task
sends them to a charger at the simulator's own recharge levels.

### Traffic signal

- **Action**: `Discrete(4)`, the phase to show: north–south through and right, north–south left, east–west through and right, east–west left.
- **Observation**: queued and approaching vehicles in eight lane groups, vehicles on the four exits, the current phase, how long it
  has been green, and whether a change is allowed.
- **Reward** per decision: `−0.1 · queue_veh`, the vehicles slower than 5 km/h on the approaches at the end of the interval. The terms `switches` and `completed` have weight 0.
- **Rules**: `longest-queue` serves the phase with the longest queue. `max-pressure` also subtracts vehicles on the exits. `fixed-time` repeats one cycle.

Every change shows 3 s of yellow and 2 s of all-red. A phase stays green for at least 10 s, and earlier requests to change are ignored.
The two directions peak at different times.

### Taxi rebalancing

- **Action**: one number per zone in `[−1, 1]`, the share of idle taxis that the zone should have. The task turns shares into whole taxis and
  moves them over the shortest total distance.
- **Observation**: idle taxis, waiting requests, arriving taxis and the expected number of requests per zone, and the time. The expected number is
  the true average of the demand model, not the requests that will come.
- **Reward** per decision: `pickups − 0.1 · waiting_min − abandoned − 0.1 · empty_km`
- **Rules**: `greedy-rebalancing` splits taxis in proportion to waiting and expected requests. `min-cost-flow` only covers expected shortages, over the
  lowest distance. It knows the distances between zones, solves the flow exactly with SciPy and breaks ties by zone order.

A fixed rule serves requests with taxis from the same zone. Requests give up after seven minutes.

### Metrics

`info["metrics"]` and the result tables use these definitions:

| Metric | Definition |
| --- | --- |
| `served` | Requests that were picked up, whether or not they have arrived |
| `abandoned` | Requests that gave up before a pickup |
| `not_servable` | Requests removed because a taxi endpoint was invalid or a route was unavailable. The simulator reports these as `not servable` in `RequestLog` when aggregate output is enabled. |
| `service_rate` | `served / (served + abandoned)`. Excludes pending and unservable requests. Undefined when the denominator is zero. |
| `mean_wait_min` | Mean over **all** requests of the time from the request to pickup, removal, giving up or the end of the episode |
| `empty_km` | Distance driven without a passenger because of the task's decisions |
| `energy_kwh` | Energy that the taxis used |
| `mean_delay_s` | Time of each vehicle beyond free flow, including vehicles that are still on their way |
| `mean_queue_veh` | Mean over decisions of the vehicles slower than 5 km/h on the approaches |

## Change a task

Parameters are keyword arguments, and new weights replace the old ones:

```python
env = metsr.make("TrafficSignal-v0", vehicles_per_hour=1200, reward_weights={"switches": -0.5})
```

Compute the reward yourself. The simulated traffic does not change:

```python
def reward(terms, info):
    return -terms["queue_veh"] ** 1.5

env = metsr.make("TrafficSignal-v0", reward_fn=reward)
```

Run a task on New York. The city has 258 zones and as many charging stations, so choose some of them. These are four neighboring
zones in Midtown Manhattan:

```python
env = metsr.make("TaxiRebalancing-v0", "nyc-rl", zones=[99, 225, 159, 156], requests_per_hour=120)
```

Charging also needs `stations=[...]`. The station of zone 98 has the ID −98. Many stations have no DC fast charger, which the
built-in rules rely on.

A [map of your own](maps.md) works by its name if it has what the task needs. The taxi and charging tasks need zones, and
stations for charging. The signal tasks know the roads and travel times of one junction. For another one with the same
road names, `N_in`, `N_out` and so on, register a variant with its travel times without any delay:

```python
from dataclasses import replace
from metsr.envs.signals import TrafficSignalEnv

class OurJunction(TrafficSignalEnv):
    free_flow_seconds = {"right": 41.0, "through": 40.2, "left": 43.5}

metsr.register_task(replace(metsr.get_task("TrafficSignal-v0"), id="OurJunction-v0", entry_point=OurJunction,
                            scenarios=("our-junction",), default_scenario="our-junction"))
env = metsr.make("OurJunction-v0")
```

A controller of your own needs one method. It can hold a rule, an optimizer or a trained network:

```python
class Alternate(metsr.Policy):
    name = "alternate"

    def reset(self, seed=None):
        self.phase = 0

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        self.phase = (self.phase + 1) % 4
        return self.phase, state

print(metsr.benchmark(["fixed-time", Alternate()], "TrafficSignal-v0", seeds=3))
```

`benchmark` gives every policy the same episodes and the same observations. Each result names its seed, and `episode.log` points
to a file with every request, order and phase of that episode, so any number can be traced. An episode that fails is
listed as failed and never repeated in silence.

To write a task of your own, start from [custom_task.py](../tutorials/custom_task.py). The file defines a task and two
rules, registers them, runs a benchmark, and works from any folder. Packages can publish tasks with an entry point in
the group `metsr.tasks`.

## Observe through a radio

`ConnectedTrafficSignal-v0` is the junction of `TrafficSignal-v0` with a radio receiver in its middle. Vehicles report
position, speed and heading, and each report can be late or get lost.

| `mode=` | The policy sees | The policy decides |
| --- | --- | --- |
| `"monitor"` | The true queues, as in `TrafficSignal-v0`. The radio only collects evidence. | Phase |
| `"observe"` (default) | Its own signal and the messages received by now | Phase |
| `"control"` | The same | Phase, and how often vehicles send: every 1, 2 or 5 s |

```python
env = metsr.make("ConnectedTrafficSignal-v0", radio={"backend": "builtin", "penetration": 0.5})
```

- **Observation**: up to 64 rows with position, speed, heading and age of the newest message of each vehicle, a mask for unused
  rows, the queues that these messages imply, and the signal. Messages older than 5 s disappear. A message counts from the moment
  of its reception: one that arrives exactly at a decision is visible, one that arrives later is not.
- **Hidden from the policy**: the true queue. `info["truth"]` has it, and the reward uses it.
- **Coverage** — `info["metrics"]["known_share"]` is the fraction of vehicles currently on the road within radio range
  whose messages are still valid at this decision. It is `None` when no vehicles are in range. The policy can remember
  a vehicle's last message until it expires, even after the vehicle leaves the area.
- **Reward**: as in `TrafficSignal-v0`. In control mode each message costs 0.0005, and `message_budget=` can limit messages per decision.
- **Rules**: `message-queue` serves the phase with the most slow vehicles among the messages. `fixed-time` ignores them.
- **Radio**: any [backend](v2x.md#run-a-radio). None of them has roadside units, so the receiver is modeled as a vehicle that never
  moves, 5 m above the ground.

`radio/decisions.jsonl` in the run directory lists the messages behind each decision, and `radio/trace.jsonl` has every packet. Together
they show what the policy knew at any time. A message that somebody sends from the dashboard during an episode is marked as
manual and never reaches the policy.

The formula of the `builtin` backend and simulated 802.11p packets give the policy different knowledge of the same traffic. This is
one 60 s episode with `fixed-time`, seed 4 and radio seed 3:

| `radio=` | Messages | Received | Lost | Still on the way at the end | Delay, median and 95% |
| --- | --- | --- | --- | --- | --- |
| `{"backend": "builtin", "seed": 3}` | 711 | 682 | 4 | 25 | 11.2 ms, 14.7 ms |
| `{"backend": "veins", "seed": 3}` | 711 | 653 | 33 | 25 | 0.48 ms, 0.99 ms |

Traffic and reward are equal here, because `fixed-time` ignores the messages. A policy that reads them can decide differently. The numbers
of `builtin` come from a model and are labeled as such everywhere.

## Train faster and watch it

`metsr.make_vec_env("TrafficSignal-v0", n_envs=4)` returns a Stable-Baselines3 vector environment. Each worker is a process with
its own simulator, port, seed and output folder. `env.unwrapped.reset_infos` names the seeds of the episodes that are running.
Pass one action per worker to `env.step(actions)`. A batch of the wrong length raises `ConfigurationError` before any worker advances.
`train(..., n_envs=4)` and `metsr train --workers 4` use the same class.

| Simulators | Windows and Docker Desktop: decisions/s | One Linux container: decisions/s | Memory for each |
| --- | --- | --- | --- |
| 1 | 74–80 | 193 | 72 MiB Python, 300–340 MiB simulator |
| 2 | 138–171 | – | |
| 4 | 141–214 | 380 | |
| 8 | 44–63 | 387 | |
| 12 | – | 398–434 | |
| 16 | – | 289 | |

These are random actions on `TaxiDispatch-v0`, without a learner, on the machine named below. Four simulators are a good choice on one computer.

If a simulator dies, `on_failure="close"` stops everything with an error that names the worker. `on_failure="restart"` replaces it.
Its open episode then ends as truncated with `info["worker_error"]`.

`metsr train TrafficSignal-v0 --dashboard` shows learning curves, throughput and the simulators while they train. You can open
the map of one worker. In our measurements that slowed training by about a quarter, in single runs by up to half. While no page
shows a map, nothing is drawn. The page can only watch.

A checkpoint restores the network, optimizer, step counters and reward scaling: `train(..., resume="final.zip")`. It holds no simulator
state, so training goes on with new episodes.

## Seeds

`reset(seed=n)` picks the demand of an episode. Equal seeds and actions give equal results, also in a new process.
`simulator_seed` picks the behavior of the drivers. It is 42 unless you change it, stays the same while a simulator runs and is reported in `info`.

Training uses seeds below 1,000,000. `evaluate` and `benchmark` start at 1,000,000 and refuse seeds that a policy was trained on.

## Repeat these results

On Windows and macOS, run training inside one Linux container. Requests from the host to Docker's virtual machine
are slow. Training ran more than twice as fast in the container on our machine.

The training container includes the [published simulator](installation.md#choose-a-simulator-image).
Use `--pull` when building it to get the latest Java 25 image. The December measurements used an earlier revision, so expect
different pickup times, energy use and rewards. Rerun every policy on the same image for comparison.

```bash
docker build --pull -t metsr-train docker/training
docker run --rm --init --shm-size 1g -v "$PWD:/repo" metsr-train \
    python tutorials/train_policy.py TrafficSignal-v0 --runs 3 --backend java
```

On Linux you can also train outside the container. Leave out `--backend java`. If you use the container there, add
`--user "$(id -u):$(id -g)"` so that the results belong to you.

| | TaxiDispatch-v0 | EVCharging-v0 | TrafficSignal-v0 | TaxiRebalancing-v0 |
| --- | --- | --- | --- | --- |
| Steps per run | 300,000 | 120,000 | 300,000 | 30,000 |
| `n_steps`, `batch_size` | 360, 240 | 270, 216 | 720, 240 | 120, 120 |
| Time for three runs with evaluations | 33 min | 44 min | 38 min | 26 min |

- **Algorithm**: PPO from Stable-Baselines3 with `MultiInputPolicy`, two hidden layers of 128 units, learning rate 3e-4, 10 epochs, `gamma` 0.99, `gae_lambda` 0.95, entropy coefficient 0.005 and normalized rewards
- **Workers**: four, each with its own simulator. More workers hardly help on one machine
- **Seeds**: runs start at 0, 100,000 and 200,000. Curves use 1,000,000–1,000,009 and the final comparison uses 2,000,000–2,000,019
- **Software**: Python 3.12, PyTorch 2.13.0 (CPU), Stable-Baselines3 2.9.2, Gymnasium 1.3.0
- **Simulator**: `ghcr.io/umnilab/mets-r_sim@sha256:1c7809667660cb7fdae9c28abf044ac0e34c98bd05f9308846b1795041ae04ee`
- **Machine**: Intel Core i9-12900K, Docker Desktop with 24 virtual CPUs, December 30, 2026

A run directory holds `evaluations.csv`, `training.csv`, `episodes.csv`, `checkpoints/` and `final.zip`. Use the last one wherever a
policy name is accepted, for example `metsr.evaluate("final.zip", "TrafficSignal-v0", seeds=5)`. A checkpoint stores the order of
zones and taxis and refuses an environment that differs. Checkpoints contain Python pickles, so load only files that you trust.

## Data and licenses

`four-zone`, `four-zone-charging` and `intersection` are synthetic networks written for METS-R (CC BY 4.0), and they come with the package. The New York
scenarios need the `data/NYC` folder of this repository. See the [data notice](../data/NOTICE.md).
