# Simulator compatibility checks

Run offline checks from the repository root after installing `requirements.txt`:

```bash
python -m unittest discover -s models/tests
python -m unittest discover -s clients/tests
python -m unittest discover -s utils/tests
python -m unittest discover -s demo/transit_dashboard/tests
python -m unittest discover -s demo/scenic_dashboard/tests
```

The live check is opt-in and requires Docker with host networking enabled:

```bash
python clients/tests/smoke_latest_sim.py
python clients/tests/smoke_latest_sim.py --image ennuilei/mets-r_sim:latest --report output/latest_sim_validation.json
```

It uses the ordinary run-directory and Docker launch code, a free local port,
read-only input mounts, and an owned container. No existing simulator, CARLA,
Kafka service, or container is stopped. The report and simulator artifacts stay
under `output/`; the test container is removed. A failed startup is reported
with the actual Docker console error before trying client operations.

The checks cover canonical route and active-segment responses, EV creation and
departure, partial lane-query/control responses, a timed bus/microtransit lane
rule, stepping past the rule boundary, and snapshot restoration. The test also
receives and decodes a real v9 visualization WebSocket frame through its final
byte and checks populated simulator trajectory chunks and manifest metadata.

## December 3, 2026 verification

Code was compared against upstream commit
[`87df1ad`](https://github.com/umnilab/METS-R_SIM/commit/87df1ad2bdb48c907c0e5d9945a5307f52f6863b).
Offline results: **561 passed, 21 skipped** across the five suites above.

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
