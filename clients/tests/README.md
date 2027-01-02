# Simulator compatibility checks

[Project README](../../README.md) · [Test guide](../../docs/development.md) · [Package validation](../../docs/validation.md)

Run offline checks from the repository root after installing `requirements.txt`:

```bash
python -m unittest discover -s models/tests
python -m unittest discover -s clients/tests
python -m unittest discover -s utils/tests
python -m unittest discover -s demo/scenic_dashboard/tests
```

The live check uses the [local simulator image](../../docs/installation.md#build-the-local-simulator) and requires Docker with host networking enabled.

```bash
python clients/tests/smoke_latest_sim.py
python clients/tests/smoke_latest_sim.py --image metsr-sim:e1cd514 --report output/latest_sim_validation.json
```

It uses the ordinary run-directory and Docker launch code, a free local port,
read-only input mounts, and an owned container. No existing simulator, CARLA,
Kafka service, or container is stopped. The report and simulator artifacts stay
under `output/`; the test container is removed. A failed startup is reported
with the actual Docker console error before trying client operations.

The live check creates EVs, forecasts a queued departure, verifies route
and active-segment responses, and checks passenger waiting limits. It tests
partial lane queries and controls, advances past a timed bus lane rule,
and restores a snapshot. Charging checks cover automatic and explicit
charger selection and errors for unavailable or invalid types. The test
also decodes a complete v9 visualization frame and checks the recorded
trajectory chunks and manifest.

## Historical simulator checks

These dated checks refer to specific simulator images. For the current package,
see the [validation report](../../docs/validation.md). Record new package results there.

### December 29, 2026 verification

The Java 25 image for [SIM `d9e6ed7`](https://github.com/umnilab/METS-R_SIM/commit/d9e6ed792050053b84c4ba7764fed43a26efacdf)
passed the Town05 quick start and the live check through tick 85. Four
additional Town05 runs verified vehicle motion with HERMAN, KRAUSS,
WIEDEMANN74 and WIEDEMANN99 alongside the default IDM run. The four
offline suites above had **689 passes and 39 skips**.

The verified image is
`ghcr.io/umnilab/mets-r_sim@sha256:1c7809667660cb7fdae9c28abf044ac0e34c98bd05f9308846b1795041ae04ee`.

### December 27, 2026 verification

Code was compared against upstream commit
[`80bffa2`](https://github.com/umnilab/METS-R_SIM/commit/80bffa2d93958c68fc6d9fa3ecf0a849a59d4418),
which reorganizes the simulator without changing its messages. Two scripted runs
gave identical replies on this image and the one below, so the client needed no
change: Town05 with private cars, taxis, trip requests, charging and facility
removals (634 replies over 605 ticks), and New York with taxis and buses
(50 replies over 1,200 ticks). Offline results: **677 passed, 40 skipped**
across the four suites above, without CARLA and Scenic.

The live check **passed** against `ghcr.io/umnilab/mets-r_sim:java25`, digest:

```text
sha256:40d1afdba11dca18161bbbb098017092e2676673250542df7e17e4525ab20f83
```

### December 26, 2026 verification

Code was compared against upstream commit
[`26fee49`](https://github.com/umnilab/METS-R_SIM/commit/26fee491e94b0ec4ce270ea17536fdde527ff0f5).
Offline results: **676 passed, 36 skipped** across the four suites above,
without CARLA and Scenic.

The live check **passed** against `ghcr.io/umnilab/mets-r_sim:java25`, digest:

```text
sha256:d0c81124ca2d917ed8575d4594775fa125d13e02fb16f1225e3939328bc3ceec
```

### December 3, 2026 verification

Code was compared against upstream commit
[`87df1ad`](https://github.com/umnilab/METS-R_SIM/commit/87df1ad2bdb48c907c0e5d9945a5307f52f6863b).
Offline results: **561 passed, 21 skipped** across these suites and those of the
transit dashboard, which has since been removed.

The live check **passed** against `ennuilei/mets-r_sim:latest`, digest:

```text
sha256:1495810c348cea53d5b389641de5bec3ed2d2e0da1767cb2f7311a093916b657
```

`output/latest_sim_validation.json` records the successful checks, output paths,
image digest, and removal of the test container. The vehicle drove on Town05;
CARLA and PCLA were not launched by this simulator-focused check.

The locally patched visualization worker was also executed under Node against
the actual v9 live frame, two recorded simulator frames, and fixtures for all
seven vehicle groups. It retained their IDs, road IDs, and trailing fields. A
200-frame v8 recording decoded identically with the original and patched
workers. Results are in `output/viewer_v9_check/verification.json`.
