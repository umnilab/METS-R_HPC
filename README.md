# METS-R HPC

Run [METS-R SIM](https://github.com/umnilab/METS-R_SIM) experiments from Python.
Launch one or more simulators with Docker, advance the clock, inspect traffic,
control vehicles and compare results across random seeds.

[Documentation](https://umnilab.github.io/METS-R_doc/) ·
[First simulation](https://umnilab.github.io/METS-R_doc/Started.html) ·
[Python tutorials](tutorials/) · [Demos](demo/)

## Run your first simulation

Install Python 3.10 or newer and start Docker. On Docker Desktop, enable
**Settings → Resources → Network → Enable host networking** and restart Docker.
The container includes Java and the simulator.

```bash
git clone https://github.com/umnilab/METS-R_HPC.git
cd METS-R_HPC
python -m pip install networkx "websockets>=14"
python tutorials/first_run.py
```

The [example](tutorials/first_run.py) starts one Town05 simulation, advances
the clock by **10 ticks** and stops its container. It needs neither CARLA
nor Kafka. See the [walkthrough](https://umnilab.github.io/METS-R_doc/Started.html)
or [installation guide](docs/installation.md) if the simulator fails to connect.

## Explore the notebook

```bash
python -m pip install -r requirements.txt jupyterlab
python -m jupyterlab tutorials/basic_tutorial.ipynb
```

Start with **Setup** and **Section 1**. The notebook calls `clear_all()`, which
can stop other METS-R containers. Use a dedicated Docker environment or skip
those calls. [Notebook instructions](docs/installation.md) cover port 4000
and running without Kafka.

## Next steps

| Goal | Guide |
| --- | --- |
| Choose a network, set seeds or launch parallel simulations | [Run configuration](docs/run-configuration.md) |
| Query state and change vehicle behavior | [Python client](docs/client.md) · [Advanced notebook](tutorials/advanced_commands.ipynb) |
| Stream or replay a simulation | [Visualization](docs/visualization.md) |
| Connect another simulator or service | [CARLA and Scenic](docs/carla.md) · [Kafka and V2X](docs/v2x.md) |
| Extend the client or run tests | [Development](docs/development.md) |

## Local model weights

Keep each local checkpoint, including its tokenizer and configuration, in a
separate folder under `pretrained_weight/`. Git tracks only the empty directory
placeholder. The Scenic dashboard uses
[`pretrained_weight/Alpamayo2-Edge/`](demo/scenic_dashboard/README.md#nvidia-alpamayo-2-edge)
and [`pretrained_weight/3B_AD_finetune/`](demo/scenic_dashboard/README.md#impromptu-vla-experimental-carla-adapter).
An existing InternVL2-1B checkpoint belongs in `pretrained_weight/InternVL2-1B/`.
Simulation logs and results go in `output/`.

## License

Copyright © 2026 UMNILAB. Licensed under [Creative Commons Attribution 4.0 International](LICENSE).
