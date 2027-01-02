# Compatibility, sizes and licenses

These checks cover METS-R 2.0 and the earlier development builds labeled `metsr 0.1.0`.
The [validation report](validation.md) records build digests, commands and test counts.

## Tested versions

| Part | Tested | Not tested |
| --- | --- | --- |
| Python | 3.10.6, 3.10.18, 3.11.4 and 3.12.12 on Windows, 3.10.22 and 3.12.16 on Linux | 3.13 and newer |
| Operating system | Windows 11 with Docker Desktop 29, Debian 13 in containers | macOS, native Linux desktops |
| METS-R SIM | [Published Java 25 image at `fe26eb2`](validation.md#published-simulator-check-on-2-january-2027) for the quickstart, [local `e1cd514` build](installation.md#build-the-local-simulator) for reference tests | Full test suite on `fe26eb2` |
| Launch | Docker with host networking. Apptainer 1.6.1, and Java 25 without either, in a Debian 13 container. | A real cluster, Singularity |
| Browser | Chrome 159 on Windows, Chromium 156 on Linux | Firefox, Safari |
| Gymnasium | 1.3.0 and 1.4.0 | Below 1.3 |
| Stable-Baselines3 with PyTorch | 2.9.2 with 2.13.0 and 2.16.0, on the CPU | Training on a GPU |
| Kafka | Broker 7.9.1 (Confluent image), kafka-python 3.0.13 | |
| Radio | OMNeT++ 6.1, INET 4.5, Veins 5.3.1 and Simu5G 1.4.4 on Ubuntu 22.04 in WSL | |
| SAE J2735 in UPER | asn1tools 0.169.0 with a small schema written for the tests | The licensed SAE schemas |
| CARLA | Server and client 0.9.15 with Town03, Town05 and Town07. Map alignment also with Town12. | 0.9.16. The adapter refuses the large maps Town11 to Town13, on which CARLA 0.9.15 can crash. |
| Scenic | The co-simulation fork used by the [Scenic dashboard](../demo/scenic_dashboard/README.md) | Upstream Scenic |

A newer simulator image can move vehicles differently. Results from different images should not be compared. `run.json` names the
image of every run, and `METSR_DOCKER_IMAGE` or `docker_image=` selects another one.

Some combinations cannot work, and the package says so before it starts anything:

| Combination | Reason |
| --- | --- |
| A task and a scenario without its zones, stations or signals | `IncompatibleTaskError` lists what is missing |
| Two clients on one simulator | The simulator accepts one |
| A task that chooses radio settings together with another radio | One run has one radio. Use the `radio=` option of the task. |
| A map without a road network and traffic | Such a map is for display only |
| CARLA and a map of another town | Road positions are compared at the start |

## Time and memory

Measured with the `metsr 0.1.0` development build on an Intel i9-12900K with 64 GB of memory, Windows 11 and Docker Desktop. The run has 20 to 60 vehicles,
12 taxis and 120 ride requests per hour on `four-zone`. A tick is 0.2 simulated seconds. The last column is the most that a release may
cost on this machine.

| Features | Time per tick | Requests per tick | Python | Simulator | Budget per tick |
| --- | --- | --- | --- | --- | --- |
| None | 0.42 ms | 0.07 | 71 MiB | 312 MiB | 1 ms |
| Recording once per second | 1.24 ms | 1.23 | 71 MiB | 279 MiB | 2 ms |
| Open dashboard | 0.59 ms | 0.33 | 79 MiB | 322 MiB | 1.5 ms |
| Recording and an open dashboard | 1.58 ms | 1.40 | 80 MiB | 302 MiB | 2.5 ms |
| Built-in radio, 20 vehicles | 7.3 ms | 4.03 | 102 MiB | 299 MiB | 8 ms |
| Kafka telemetry | 6.7 ms | 0.87 | 122 MiB | 333 MiB | 8 ms |
| Radio and telemetry | 14.3 ms | 4.67 | 127 MiB | 365 MiB | 15 ms |
| All of these | 18.7 ms | 6.46 | 164 MiB | 382 MiB | 25 ms |

- The same build needs more or less time from one day to the next, because the processor changes its clock with the load. The
  built-in radio took 5.1 ms per tick on one day and 7.3 ms on the next. Compare a change with the old version in the same hour.
- `four-zone` and Town05 start in 4 to 6 seconds, New York City in 30 to 48 seconds.
- Several simulators at once: [training speed](reinforcement-learning.md#train-faster-and-watch-it).
- A run of ten simulated minutes on `four-zone` with recording takes about 0.7 MB on disk.
- The wheel is 1.4 MB, the local simulator image takes about 600 MB, and PyTorch about 200 MB (CPU) to several GB (CUDA).

`python -m metsr.tests.speed session workers` in a checkout repeats the measurements.

## What the package contains

| Part | Source | License |
| --- | --- | --- |
| Python code, dashboard page, `Synthetic` networks, configuration files | This repository | CC BY 4.0, UMNILAB |
| Map viewer | [METS-R Vis](https://github.com/umnilab/METSR_VIS) at `6df2d59` with the [changes](../viewer/README.md) in this repository | CC BY 4.0, UMNILAB |
| JavaScript packages in the viewer | deck.gl, luma.gl, math.gl, loaders.gl, React, D3 and others | MIT, BSD and ISC. All texts are in [LICENSES.txt](../src/metsr/dashboard/static/viewer/LICENSES.txt). |
| Town05 road network | Converted from the CARLA town, © Computer Vision Center, Universitat Autònoma de Barcelona | CC BY 4.0 |

`metsr datasets download` fetches these files from this repository, with fixed digests:

| Dataset | Size | Source and license |
| --- | --- | --- |
| `carla-towns`, `carla-town12` | 14 MB, 100 MB | Converted from the CARLA towns, CC BY 4.0 |
| `nyc` | 124 MB | Prepared by UMNILAB from public New York City data, published here under CC BY 4.0. Check the original sources before you pass it on. |

The package installs these from the Python Package Index and does not contain them: networkx, websockets, NumPy, SciPy and PyTorch (BSD), Gymnasium,
Stable-Baselines3, pyproj, asn1tools and Pillow (MIT), kafka-python (Apache 2.0) and Matplotlib (its own BSD-like license).
`imageio-ffmpeg` in the `carla` extra downloads an FFmpeg program under the GPL. It runs as a separate process.

Not included, because their owners license them separately: METS-R SIM and its [notices](https://github.com/umnilab/METS-R_SIM/blob/master/THIRD-PARTY-NOTICES.txt),
CARLA, Scenic, OMNeT++ (free for academic use only), Veins, INET, Simu5G, the Kafka image and the SAE J2735 schemas. The package has no model weights.

## Known limits

- **For offline Docker runs**, [cache the image and set `docker_pull="never"`](installation.md#choose-a-simulator-image).
  Maps have a plain background because the street map of the hosted viewer needs a Mapbox account.
- **`sim5g_pc5`** delivers about a third of the messages at 300 m in our test, because it models LTE device-to-device links.
- **Ctrl+C** can hit the moment at which a run with `traffic=` asks for new trips. The run then ends with a `TypeError`, and `run.json`
  says `failed` instead of `interrupted`. The simulator is stopped and the files can be read. In a notebook, start a new session.
- **CARLA's Python client** can end the whole Python process if its server disappears. If it does not, the session raises `CoSimulationError`. Either way, the simulator is stopped and the recording can be read.
- **Docker Desktop for Windows** cannot read run folders more than 16 levels below the drive.
- **SUMO networks** need `highway` or `driving` in the `type` of every edge. The [map guide](maps.md#prepare-the-files) shows how.
