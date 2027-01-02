# Read Kafka telemetry and run V2X radio experiments

Two separate parts carry messages out of a simulation. Use either one, both or none.

| Part | Python | What it is |
| --- | --- | --- |
| Telemetry | `telemetry=metsr.Telemetry(...)` | The simulator publishes vehicle and road records to Kafka. No radio is involved, and nothing gets lost on the air. |
| Radio | `v2x=metsr.V2X(...)` | Vehicles send messages to each other through a radio model that decides delay and loss. No Kafka is involved. |

The examples need the [installed package](installation.md) and Docker.

## Read telemetry

```bash
python -m pip install -e ".[kafka]"
```

```python
import metsr

telemetry = metsr.Telemetry(service="docker", sensor="cv2x")
with metsr.launch("four-zone", seed=1, telemetry=telemetry, traffic={"vehicles": 10}) as session:
    session.advance_seconds(20)
    telemetry.settle()
    print(telemetry.records("bsm", limit=1))
    print(telemetry.summary())
```

`service="docker"` starts a private broker for this run and removes it afterwards. For a broker
that is already running, pass its address: `metsr.Telemetry("localhost:29092")`. It keeps
running, and missing topics are created. Vehicles have no sensor at first, and only vehicles with
one report. `sensor=` equips all of them. `session.update_vehicle_sensor_type([1, 2], "cv2x", True)`
equips single ones.

| Topic | Sent by | When | Fields |
| --- | --- | --- | --- |
| `bsm` | `dsrc`, `cv2x` | Every tick | `vehicle`, `kind`, `sensor`, `speed_mps`, `heading_deg`, `longitude`, `latitude`, `true_longitude`, `true_latitude` |
| `link_tt` | `mobile_device` | A vehicle leaves a road | `vehicle`, `simulator_id`, `kind`, `road`, `travel_time_s`, `length_m`, `speed_mps` |
| `link_energy` | `mobile_device`, taxis and buses only | A vehicle leaves a road | `vehicle`, `simulator_id`, `kind`, `road`, `energy_kwh` |

Every record also has `topic`, `epoch`, `tick` and `time_s`. These rules turn the simulator's raw
messages into such records:

- **Run.** Raw messages do not name their run. `Telemetry` remembers the offsets at launch and reads
  from there. It locks a shared broker, so two runs on this computer cannot mix their records. Use one
  broker for each simulation that runs at the same time.
- **Epoch.** A reset starts a new epoch and ticks begin at zero again.
- **Tick.** A `bsm` with tick *T* shows the vehicle at the beginning of that tick.
- **Vehicle.** Link records of private vehicles carry only the simulator's own number, so
  `vehicle` is `None` there. `simulator_id` has the number.
- **Travel time.** The simulator calls the raw value seconds, but it counts ticks. `travel_time_s`
  is converted. The older `KafkaDataProcessor` passes the raw value on.
- **Duplicates** are recognized by their offset, left out and counted.

Records are read in the background and written to `telemetry/records.jsonl`. The last 10,000 stay in
memory (`keep=`). Call `settle()` before a decision that needs every record up to now. If reading falls
200,000 records behind, the simulation waits. `metsr.telemetry.read_records(run_dir)` reads a finished run.

### When the broker fails

The simulator tries each record for up to 0.1 seconds and then drops it. An outage makes a run slow, but
simulated time and traffic stay the same. `on_failure="continue"` (default) warns, goes on and lists the
gap in `summary()["outages"]`. `on_failure="stop"` ends the run with a `TelemetryError`. After a broker
restart, records sent in between are missing, and `summary()["complete"]` is false.

### Older configurations

In JSON files, `"v2x": true` has always meant Kafka telemetry, not radio. It still does. `metsr.launch`
then uses the broker in `kafka_bootstrap_servers`, or `localhost:29092`. An explicit `telemetry=` wins
over the file, and `telemetry=False` turns it off. `launch(v2x=True)` is refused with an explanation,
because `v2x=` is the radio.

The [Compose file](https://github.com/umnilab/METS-R_HPC/blob/master/docker/docker-compose.yml) starts
ZooKeeper and a broker at `localhost:29092`. In a notebook that runs from the repository root:

```python
from utils.util import start_kafka

print(start_kafka())
```

Stop only what you started, with `docker compose -f docker/docker-compose.yml stop kafka zookeeper`.

## Run a radio

```python
import metsr

radio = metsr.V2X("builtin", interval_s=0.2, radius_m=300, max_vehicles=30, seed=1)
with metsr.launch("four-zone", seed=1, v2x=radio, record=1,
                  traffic={"vehicles": 40, "trips_per_hour": 600}) as session:
    session.advance_seconds(30)
    sender = radio.vehicles[0]
    warning = radio.broadcast(sender, {"text": "slippery road"})
    session.advance_seconds(1)
    print(warning["message"])  # For example: Sent to 4 receivers
    for packet in radio.outbox(sender):
        if packet.manual:
            print(packet.receiver, packet.status, packet.latency_ms)
    print(radio.summary())
```

In every interval the radio takes the vehicle positions of that tick, sends the messages and delivers what
has arrived. A message appears in an inbox once the simulation clock has passed its time of reception,
never earlier. `radio.inbox(name)` lists what a vehicle has heard and `radio.outbox(name)` what it has sent, up to the last
1,000 packets each. A message to or from a vehicle that has no radio or has left is
`rejected`, and its record says why.

| Backend | Model | Needs |
| --- | --- | --- |
| `builtin` | Delay and loss from a formula. Labeled *modeled* everywhere. | Nothing |
| `abstract` | The same kind of formula inside OMNeT++, also *modeled* | OMNeT++ |
| `veins` | IEEE 802.11p packets with interference, from Veins 5.3.1 | OMNeT++, Veins, INET |
| `sim5g_pc5` | LTE device-to-device multicast, scheduled by a base station. Not C-V2X Mode 4 or NR-V2X Mode 2. | OMNeT++, INET, Simu5G 1.4.4 |
| `sim5g_uu` | Each message passes a 5G base station | OMNeT++, INET, Simu5G 1.4.4 |

Follow the [bridge setup guide](../omnetpp_bridge/README.md) to
build the last four on Linux or in WSL2. Then set `METSR_BRIDGE_DIR` to the `omnetpp_bridge` folder with its sources and your
build, on Windows to its path inside WSL. Each run and each reset starts a fresh bridge process. A backend that is
missing, or that answers with another implementation, raises `V2XError`. It is never replaced by another one.

### Choose who sends

| `traffic=` | Messages |
| --- | --- |
| `"broadcast"` | Each vehicle sends one message per interval to all others within `radius_m` |
| `"all-pairs"` | Each vehicle sends one message per receiver |
| `"ego-neighbors"` | Only between `ego=` and the vehicles near it |
| `"stations"` | Vehicles broadcast, and only the packets to fixed `stations=` are followed |
| `"none"` | Only your own `send_bsm(sender, receiver, payload)` and `broadcast(sender, payload)` |

`max_vehicles` and `max_pairs` limit each interval. Messages beyond the limit are counted as `suppressed`.
`penetration=0.4` gives 40% of the vehicles a radio, chosen by the seed. Vehicles are named `private:12` or
`public:3`, because a taxi and a private car can have the same number. The dashboard has a map of the
messages, an inbox for every vehicle and a form to send one.

### Read the results

| Value in `summary()` | Definition |
| --- | --- |
| `requested_deliveries` | Packets. A broadcast to five receivers counts five. |
| `modeled_transmissions` or `physical_transmissions` | Messages on the air. A broadcast counts once. |
| `received`, `dropped` | Packets that have ended |
| `pending` | Packets on their way. They stay pending if the run ends first. |
| `delivery_rate` | received / (received + dropped), or `None` before any packet has ended |
| `latency_p50_ms`, `latency_p95_ms` | Median and 95th percentile of the last 10,000 received packets. `latency_count` says how many there were. |
| `manual_messages`, `rejected_messages` | Your own messages that were sent, and those that could not be sent |
| `duplicates`, `late`, `unmatched` | Repeated deliveries, packets from before a reset, unknown packets. None of them counts as received. |

`radio/trace.jsonl` in the run directory has every packet with sender, receiver, times, payload and the reason
for a loss. `metsr.v2x.read_trace(path)` rebuilds the packets and the summary from it alone. The log of the bridge is in
`radio/bridge_0/native.log`, with a new number after each reset. `native_results=True` also keeps the result files of OMNeT++,
about 1.5 MB per simulated second with Simu5G.

### Use a bridge that is already running

`metsr.V2X("veins", host="localhost", port=9099)` connects to your own bridge process and leaves it running.
Its clock goes on from one run to the next, so start a new process for independent trials.

### Encode messages as SAE J2735

Payloads are JSON with J2735 field names by default. For ASN.1 UPER, install the `v2x` extra and pass the
schema files that you have a license for:

```python
radio = metsr.V2X("builtin", codec="uper", asn1_files=["J2735.asn", "Common.asn"])
```

The radio then uses the size of the encoded message. A value outside the schema stops the run with its name.
The [encoding guide](https://github.com/umnilab/METS-R_HPC/blob/master/omnetpp_bridge/j2735_uper.md) lists
required fields and schema revisions.

## Learn from messages

`ConnectedTrafficSignal-v0` controls a traffic light with what a roadside receiver has heard. See
[observe through a radio](reinforcement-learning.md#observe-through-a-radio).

## Start the bridge separately

The bridge also works on its own. From the repository root in Bash, build and start one backend:

```bash
cd omnetpp_bridge
bash ./build_veins.sh
bash ./run_veins_80211p.sh
```

For PC5, use `build_sim5g.sh` and `run_sim5g_pc5.sh`. Only one backend can listen on a port. From a second
terminal, the [Town05 example](https://github.com/umnilab/METS-R_HPC/blob/master/demo/v2x_veins_example.py)
sends five ticks of messages between four fixed vehicles, without a METS-R simulation:

```bash
python -m metsr.demo.v2x_veins_example --vehicle_source town05_seed --ticks 5
```

This Python example uses the installed package and its bundled configuration. For live positions
use `--vehicle_source metsr --metsr_port 4000` with a running simulator and four active vehicles.
