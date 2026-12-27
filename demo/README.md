# Application demos

Run these commands from the repository root with Python 3.10 or newer. The demos
use the existing `clients/METSRClient.py`, topic APIs in `models/`, and simulation
configuration, preparation, launch, and cleanup helpers in `utils/`.

| Demo | Start here | Guide |
| --- | --- | --- |
| Scenic experiment dashboard | `python demo/scenic_dashboard/main.py --pcla-dir /path/to/PCLA` | [Startup guide](scenic_dashboard/README.md) |
| Autoware LiDAR and signal tests on CARLA Town01 | `python -m demo.autoware.launch_dashboard --carla-root G:/CARLA_0.9.16 --pcla-dir D:/Git/PCLA` | [Installed Windows stack and manual startup](autoware/README.md) |

Run the focused checks without simulation servers:

```powershell
python -m unittest discover -s demo/scenic_dashboard/tests
```

The METS-R Scenic dashboard, its assets, examples, and tests live in
[`demo/scenic_dashboard/`](scenic_dashboard/README.md). Its simulation adapters
are included in `scenic_dashboard/support/`. Shared dashboard utilities and the
Scenic runtime remain available in their existing locations. Other examples, including the
[security](security_examples.ipynb) and [Simu5G security](security_sim5g_v2x_examples.ipynb)
notebooks, remain in `demo/`.
