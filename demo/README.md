# Application demos

[Project README](../README.md) · [Package tutorials](../tutorials/README.md) · [CARLA setup](../docs/carla.md)

## Run from an installed package

Use the Python environment where you installed METS-R. For an existing editable installation,
rerun `python -m pip install -e .` once from the project root to register the demo modules.
For a wheel installation, run `python -m pip install ./metsr-2.0-py3-none-any.whl` in the
folder containing the wheel. To replace an older build of the same version in an environment
that already has its dependencies, add `--force-reinstall --no-deps`.
See [installation](../docs/installation.md) for optional dependencies.

From any writable folder, check the interpreter and list the V2X options without starting services.

```powershell
python -c "import metsr; print(metsr.__version__, metsr.__file__)"
python -m metsr.demo.v2x_veins_example --help
```

The wheel includes the Python launchers, simulation defaults, Town05 SUMO network,
Compose files, Scenic template and dashboard assets. A downloaded launcher also works
on its own with the same installation, for example `python v2x_veins_example.py --help`.
Relative command-line paths and output folders start in the directory where you run Python.

## Choose a demo

| Demo | Command | What to start or install first |
| --- | --- | --- |
| V2X with four fixed vehicles | `python -m metsr.demo.v2x_veins_example --vehicle_source town05_seed --ticks 5` | [Veins bridge](../docs/v2x.md#start-the-bridge-separately) on `127.0.0.1:9099` |
| CARLA Town05 | `python -m metsr.demo.cosim_example -v` | [Docker Compose, CARLA and its matching Python client](../docs/carla.md#launch-the-carla-demo) |
| Scenic experiment dashboard | `python -m metsr.demo.scenic_dashboard.main --pcla-dir /path/to/PCLA` | [Town12, Scenic and CARLA](scenic_dashboard/README.md#quick-start) for simulation |
| Autoware on Town01 | `python -m metsr.demo.autoware.launch_dashboard --carla-root G:/CARLA_0.9.16 --pcla-dir D:/Git/PCLA` | [Provisioned Windows stack](autoware/README.md) |

Replace the example paths with your own. For V2X using live positions, pass
`--vehicle_source metsr --metsr_port 4000` with at least four active vehicles on that server.
The V2X and CARLA demos accept `-r path/to/run.json` for custom settings.
For ordinary traffic experiments in a browser, use [`metsr dashboard`](../docs/dashboard.md).

## Notebooks and tests

Download the [security](security_examples.ipynb) and [Simu5G security](security_sim5g_v2x_examples.ipynb)
notebooks separately. Each lists the datasets and dependencies for its kernel.
The native bridge, CARLA, PCLA, Scenic fork, model weights and Autoware containers
are external installations. The `full` extra covers the Python features listed in
[installation](../docs/installation.md#add-optional-features).

From the source checkout, run the [offline checks](../docs/development.md#run-targeted-tests)
with `python demo/test_installed_demos.py -v`.
