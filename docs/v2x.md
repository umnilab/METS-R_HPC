# Stream Kafka events and run V2X experiments

Use Kafka for simulator telemetry. For radio delivery and latency experiments,
the OMNeT++ bridge accepts vehicle states and messages over a separate TCP
connection. The static bridge example below runs without a METS-R simulation.

## Start the Kafka services

Install the optional Python dependency and verify that the Docker Compose
plugin is available.

```bash
python -m pip install kafka-python
docker compose version
```

In a notebook running from the HPC root, start the services from the
[Compose file](https://github.com/umnilab/METS-R_HPC/blob/master/docker/docker-compose.yml).

```python
from utils.util import start_kafka

print(start_kafka())
```

The helper starts ZooKeeper, Kafka and the topic initializer. It waits for
the broker at `localhost:29092` by default. Set `v2x` to `true` in your
[run configuration](run-configuration.md) before preparing the simulator.
Use the [Kafka consumer](https://github.com/umnilab/METS-R_HPC/blob/master/clients/KafkaDataProcessor.py)
to consume `bsm`, `link_tt` or `link_energy` data. After a dedicated run,
stop the services you started with
`docker compose -f docker/docker-compose.yml stop kafka zookeeper`.

## Choose one radio backend

Follow the [radio bridge setup guide](https://github.com/umnilab/METS-R_HPC/blob/master/omnetpp_bridge/README.md)
to install the toolchain on Linux or under WSL2.

| Backend | Model |
| --- | --- |
| `AbstractOmnetpp` | Analytical queue and contention model for quick checks |
| `Veins80211p` | Veins 5.3.1 IEEE 802.11p MAC and PHY |
| `Sim5gCv2xPc5` | Simu5G 1.4.4 LTE D2D multicast scheduled by an eNodeB |
| `Sim5gCellularUu` | Infrastructure-mediated NR Uu traffic through the cellular network |

From the HPC root in Bash, build and start Veins.

```bash
cd omnetpp_bridge
bash ./build_veins.sh
bash ./run_veins_80211p.sh
```

For a PC5 experiment, use the following commands in place of the Veins
commands. Only one backend can listen on the selected port at a time.

```bash
cd omnetpp_bridge
bash ./build_sim5g.sh
bash ./run_sim5g_pc5.sh
```

## Send five ticks of test traffic

Leave the backend running. From a second terminal in the HPC repository
root, run the [Town05 example](https://github.com/umnilab/METS-R_HPC/blob/master/demo/v2x_veins_example.py).

```bash
python demo/v2x_veins_example.py -r configs/metsr_config/run_v2x_veins_Template.json --vehicle_source town05_seed --ticks 5
```

The example uses four static vehicles and reports communication records
for receivers. The [bridge configuration](https://github.com/umnilab/METS-R_HPC/blob/master/configs/metsr_config/run_v2x_veins_Template.json)
sets `veins_host` and `veins_port`, which default to `127.0.0.1` and `9099`.
To source mobility from a running simulator, choose `--vehicle_source metsr`
and provide its host and port. See `python demo/v2x_veins_example.py --help`
for connection options.

The default payload is J2735-aligned JSON. To use ASN.1 UPER, install
`asn1tools`, supply revision-matched SAE schema files and set
`veins_j2735_codec` to `"uper"`. Follow the
[J2735 encoding guide](https://github.com/umnilab/METS-R_HPC/blob/master/omnetpp_bridge/j2735_uper.md) for the
required fields and supported schema revisions.
