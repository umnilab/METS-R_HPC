# Convert OpenDRIVE and OpenStreetMap for METS-R

[Project README](../../README.md) · [Register a custom map](../../docs/maps.md)

Run from the METS-R_HPC root with Python 3.10 or newer. The bundled
CARLA networks are ready to use. Regenerate them only when the source
or converter changes.

```bash
python -m utils.map_converter --all-carla --force
python -m utils.map_converter data/CARLA/Town05/facility/road/Town05.xodr --force
python -m utils.map_converter streets.osm
python -m utils.map_converter city.osm.xml -o data/city.net.xml --verbose
```

Each conversion reads the source, builds a temporary network, checks the
serialized result and publishes one `.net.xml` next to the source. Town10HD
keeps its configured name `Town10.net.xml`. Existing XML is never an input.
Use `--force` to allow replacement. A failure leaves that map's previous file
in place. Batch conversion publishes each successful map independently.

## Dependencies

Install Shapely and pyproj from the project requirements. OpenDRIVE also
requires the CARLA Python package for the target map version. No running
CARLA server is needed. Use a current [SUMO installation](https://sumo.dlr.de/docs/Installing/index.html)
with [netconvert](https://sumo.dlr.de/docs/netconvert.html). The bundled
maps were built with SUMO 1.29.0 and the CARLA 0.9.15 Python API. The converter looks for
`.local/map-tools/sumo/bin/netconvert` (or `netconvert.exe`) under this
repository, then on PATH. Use `--netconvert PATH` to choose a different
installation. Keep the matching SUMO data directory alongside its bin
directory. Older releases may lack `--junctions.endpoint-shape`.

## What comes from the source

**OpenDRIVE** uses numeric road IDs and CARLA driving lanes. The converter
follows lane links in travel order across renumbered sections, restores
missing movements and removes inferred turns on approaches with explicit
source movements before netconvert builds the final signal and conflict
tables. The compiler also supplies network IDs and non-driving lanes.

The converter samples three-dimensional lane and turn centerlines through
CARLA's offline map API. It reverses CARLA's Y coordinate and applies the
network offset. `--resolution` sets maximum station spacing in metres
(default 1). The converter refines curved segments using a 5 mm midpoint
tolerance down to 2 cm station spacing. At a real junction the incoming
lane end and outgoing lane start anchor the complete turn. Where only the
compiler splits a road, up to 10 cm from each adjacent section forms the
through connector, capped at a quarter of the section for very short lanes.
A dropped terminal taper can extend a linked lane that ends there.

**OpenStreetMap** accepts XML extracts (`.osm` and `.osm.xml`). It uses
the [OSM importer](https://sumo.dlr.de/docs/Networks/Import/OpenStreetMap.html)
for motor-vehicle connectivity, lane counts, access and turn restrictions,
signals and junction cuts. The converter projects the original way nodes,
including numeric elevations, into the network CRS and restores intermediate
geometry in travel order. Lane positions are estimates from road widths
and offsets. Where the offset cannot be matched to the junction cuts, the
compiler's lane shape is retained. At a point split, up to 5 cm of each
adjoining lane is transferred to the connector to keep its length positive.
OSM generally supplies road reference
lines without surveyed lane centers or turn curves.

## Checking a conversion

Each output line on stdout is a JSON summary. Use `--verbose` for compiler
diagnostics and individual IDs. Use `--strict` to block publication on any
review item. In Python, `from utils.map_converter import convert_map` and
`report = convert_map("map.xodr")` return the detailed result.

Checks cover references, signal indices, conflict-table dimensions, 3D
polyline lengths and continuity through internal lanes. OpenDRIVE checks
also compare lane endpoints and sample the serialized geometry between
coarse stations. Endpoint and join discrepancies over 1 mm, or sampled
horizontal errors over 25 mm, fail conversion. The checks measure sampled
positions only.

Review items are grouped by cause.

- `omitted_sections` and `unmatched_movements` identify unrepresented driving geometry.
- `shared_movements` lists alternative source paths for the same lane pair.
  The network can store one movement per pair.
- `inferred_paths` identifies turns without an explicit source curve.
- `source_seams_m` reports discrepancies above 5 cm between the source turn
  and its approach endpoints. The output connects those endpoints.
- `crossings_without_foes` flags newly intersecting turn centerlines in plan
  view with no matching conflict bit. Inspect these before relying on
  right-of-way behavior. A planar intersection alone cannot establish priority.
- `unresolved_ways` lists compiled edges that could not be matched to a
  unique directed OSM way segment.

Run `python -m unittest utils.tests.test_map_converter` for offline tests.
