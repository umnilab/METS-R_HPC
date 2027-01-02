# The packaged map viewer

[Project README](../README.md) · [Custom maps](../docs/maps.md) · [Dashboard](../docs/dashboard.md)

The dashboard, replays and `metsr maps preview` show traffic with
[METS-R Vis](https://github.com/umnilab/METSR_VIS). The Python package ships an
offline build of it in `src/metsr/dashboard/static/viewer`, so a map opens
without Internet access and without a hosted page.

This folder rebuilds those files:

| File | Purpose |
| --- | --- |
| `build.py` | Clones METSR_VIS at a pinned commit, applies the patch, runs the viewer's tests and builds |
| `runtime-maps.patch` | The changes to METSR_VIS |
| `package-lock.json` | Exact versions of the npm packages |

```bash
python viewer/build.py
```

The build needs Git, Node.js 20 and Internet access, and takes two to three
minutes. Add `--work FOLDER` to keep the sources and `node_modules` for the next
build. Equal inputs give equal files, and `build.json` lists their digests.

## What the patch changes

- **Maps load at run time.** `?MapConfig=/maps/my-city/map.json` opens a map that
  someone added after the build. The [map guide](../docs/maps.md) describes the file.
- **Roads match by ID.** The road index is rebuilt for every map, so reordered roads keep
  their own speed, flow and energy. A road without a record shows no values.
- **The view fits the map.** Initial load, map changes and **Reset view** share one rule: the
  center and zoom in `map.json`, or else the whole network.
- **The last choice wins.** A slow map that was chosen earlier cannot replace a later one.
- **A selected vehicle can be followed.**
- **Problems are shown.** A missing file, an unknown map ID or an unsupported version stops with
  a message. The viewer never falls back to another map.
- **No Mapbox.** The offline build has neither Mapbox GL nor an access token, so it draws roads
  on a plain background. The hosted viewer keeps its street map.

## Address parameters

| Parameter | Effect |
| --- | --- |
| `MapConfig` | Address of a `map.json` |
| `Map` | Number or name of a map. The numbers are the same as in the hosted viewer, for example 8 for Town05 |
| `Replay` | Address of a recording's folder |
| `StreamURL` | WebSocket address of a live simulation |
| `VehicleID`, `VehicleType` | Select a vehicle, for example `VehicleID=12&VehicleType=private` |
| `Follow=1` | Keep the selected vehicle in the middle |
| `Sidebar=0` | Start with the controls folded, for small embedded views |
| `MapIndex` | Address of another list of maps |

A page that embeds the viewer can call `window.METSRVis`: `connectStream`,
`disconnectStream`, `loadHistory`, `resetView`, `setFollowing`, `seek`,
`setPlaying` and `getPlayback`. `window.METSRVis.build` names the build, for
example `6df2d59+maps.2`.

## Change the viewer

1. Run `python viewer/build.py --work FOLDER` and edit `FOLDER/METSR_VIS`.
   Its own tests run with `node --test tests`.
2. Save the difference with `git -C FOLDER/METSR_VIS diff COMMIT > viewer/runtime-maps.patch`.
   New files need `git add -N` first. Leave `package-lock.json` out of the patch.
3. Raise `PATCH_NUMBER` in `build.py`, build again and run
   `python -m unittest metsr.tests.test_viewer`, which needs Chrome, Chromium or Edge.

To move to a newer METSR_VIS, change `COMMIT` and repeat these steps. Once METSR_VIS has
these changes itself, the patch can go.
