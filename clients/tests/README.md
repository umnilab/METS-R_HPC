# Simulator compatibility checks

Run offline checks from the repository root after installing `requirements.txt`:

```bash
python -m unittest discover -s models/tests
python -m unittest discover -s clients/tests
python -m unittest discover -s utils/tests
python -m unittest discover -s demo/scenic_dashboard/tests
```

The live check is opt-in and requires Docker with host networking enabled:

```bash
python clients/tests/smoke_latest_sim.py
python clients/tests/smoke_latest_sim.py --image ghcr.io/umnilab/mets-r_sim:java25 --report output/latest_sim_validation.json
```

It uses the ordinary run-directory and Docker launch code, a free local port,
read-only input mounts, and an owned container. No existing simulator, CARLA,
Kafka service, or container is stopped. The report and simulator artifacts stay
under `output/`; the test container is removed. A failed startup is reported
with the actual Docker console error before trying client operations.

The checks cover canonical route and active-segment responses, EV creation and
departure, partial lane-query/control responses, a timed bus/microtransit lane
rule, stepping past the rule boundary, sending EVs to charge with and without a
chosen charger type and station, the error codes for charger types that cannot
be used, and snapshot restoration. The test also
receives and decodes a real v9 visualization WebSocket frame through its final
byte and checks populated simulator trajectory chunks and manifest metadata.

## December 27, 2026 verification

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

## December 26, 2026 verification

Code was compared against upstream commit
[`26fee49`](https://github.com/umnilab/METS-R_SIM/commit/26fee491e94b0ec4ce270ea17536fdde527ff0f5).
Offline results: **676 passed, 36 skipped** across the four suites above,
without CARLA and Scenic.

The live check **passed** against `ghcr.io/umnilab/mets-r_sim:java25`, digest:

```text
sha256:d0c81124ca2d917ed8575d4594775fa125d13e02fb16f1225e3939328bc3ceec
```

## December 3, 2026 verification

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
