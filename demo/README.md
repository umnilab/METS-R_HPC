# Application demos

Run these commands from the repository root with Python 3.10 or newer. The demos
use the existing `clients/METSRClient.py`, topic APIs in `models/`, and simulation
configuration, preparation, launch, and cleanup helpers in `utils/`.

| Demo | Start here | Guide |
| --- | --- | --- |
| Birmingham transit | `python -m demo.transit_dashboard --preview` | [Stop/line editing, demand JSON, simulation and scores](transit_dashboard/README.md) |
| Town12 transit + Scenic/CARLA | `python -m demo.transit_cosim --preview` | [Visualization, vehicle switching and waiting passengers](transit_cosim/README.md) |
| Scenic experiment dashboard | `python demo/scenic_dashboard/main.py --pcla-dir /path/to/PCLA` | [Startup guide](scenic_dashboard/README.md) |
| Autoware LiDAR and signal tests on CARLA Town01 | `python -m demo.autoware.launch_dashboard --carla-root G:/CARLA_0.9.16 --pcla-dir D:/Git/PCLA` | [Installed Windows stack and manual startup](autoware/README.md) |

The Birmingham dashboard opens at <http://127.0.0.1:8090> and Town12 at
<http://127.0.0.1:8091>. Preview mode supports planning and demand inspection;
service scores remain unavailable until connected to METS-R. If a map is missing,
preview explicitly labels its schematic fallback. Map files must be supplied for
live runs; Birmingham data is intentionally excluded from Git.

To run Birmingham against an owned Docker simulator:

```powershell
python -m pip install -r requirements.txt
python -m demo.transit_dashboard --launch
```

For Town12, start a CARLA server with the matching Town12 map and install the
additional dependencies described in its guide, then run:

```powershell
python -m demo.transit_cosim --launch --waiting-passengers
```

Both transit demos share the same dashboard and `utils/transit.py` service layer.
The Town12 extension uses `utils/transit_cosim.py` to schedule Scenic steps and
mirror native buses in CARLA. METS-R owns movement and passenger service. Selecting
a bus changes the followed vehicle; waiting-passenger models are visual only.

Run the focused checks without simulation servers:

```powershell
python -m unittest discover -s demo/transit_dashboard/tests
python -m unittest discover -s demo/transit_cosim/tests
```

The METS-R Scenic dashboard, its assets, examples, and tests live in
[`demo/scenic_dashboard/`](scenic_dashboard/README.md). Its simulation adapters
are included in `scenic_dashboard/support/`. Shared dashboard utilities and the
Scenic runtime remain available in their existing locations. Other examples, including the
[security teaching suite](security_demos/README.md), remain in `demo/`.
