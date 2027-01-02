# Bring your own map

A map package describes a road network for the viewer and, if you want traffic
on it, for the simulator. Once it is registered, you can use its name wherever
a scenario name works: in Python, on the command line and in the dashboard.

## Register a map

You need a SUMO network, a GeoJSON file with the roads, or both.

| Files | What you get |
| --- | --- |
| SUMO `.net.xml` | Traffic and a picture. The roads are drawn from the network. |
| GeoJSON and SUMO | Traffic, drawn with your own geometry |
| GeoJSON | A picture only. Starting traffic on it is refused with an explanation. |

```bash
metsr maps check village.geojson --network village.net.xml --id-field road
metsr maps import village.geojson --network village.net.xml --id-field road --name village
metsr run village --seconds 60
```

`check` reads the files and registers nothing. It reports how many roads match,
how far apart they are and which feature is wrong. The dashboard's **Maps** page
does the same with uploaded files. There you can also set the center and the zoom with
which the map opens, and see drawn roads and network edges on top of each other.

The Python calls have the same options.

```python
import metsr

item = metsr.import_map("village.net.xml", name="village", center=(-86.91, 40.42), zoom=14)
print(item.bounds(), item.validate()["warnings"])

with metsr.launch("village", seed=1, traffic={"vehicles": 20, "trips_per_hour": 300}) as session:
    session.advance_seconds(60)
```

![A run on an imported map, which opens with the center and zoom chosen at the import](images/map-imported-live.png)

## Prepare the files

**GeoJSON roads**

- Coordinates are WGS84 `[longitude, latitude]` in decimal degrees. Swapped axes and
  projected meters are reported with the number of the feature.
- Use `LineString` or `MultiLineString` in the direction of travel.
- Each road needs an ID that equals the SUMO edge ID. IDs are text, so `-007` keeps its
  minus sign and zeros. Name another property with `--id-field`.
- A road without an ID is an error. Zones and charging stations without one are numbered by
  their position in the file, with a warning. Buildings need no ID.

**SUMO network**

- METS-R SIM loads only edges whose `type` contains `highway` or `driving`. The report
  counts the others.
- `projParameter` and `netOffset` in the network's `<location>` convert its meters to degrees.
  Transverse Mercator and UTM work without extra packages. Other projections need
  `python -m pip install "metsr[viz]"`.

**Optional layers** are GeoJSON files too. In a package they are listed in `map.json`.

| Layer | Used for | Properties |
| --- | --- | --- |
| `zones` | Ride-hailing zones, placed at the middle of each feature | `name`, `capacity`, `type` |
| `charging_stations` | Charging stations | `name`, `l2`, `dcfc`, `bus` (number of chargers), `price_l2`, `price_dcfc` |
| `buildings` | Display | |
| `thumbnail` | A small picture for lists (PNG or JPEG) | |

A map with `zones` supports ride-hailing tasks. One with traffic lights supports signal tasks.

## Check the alignment

```bash
metsr maps preview village
```

The preview is one HTML file that draws the GeoJSON roads over the SUMO edges. The
report compares the ends of matching roads in meters. A median shift above 5 meters
gives a warning, because vehicles would then drive beside the roads.

If the preview shows a consistent shift, check that the GeoJSON conversion used the
same projection and offset as the SUMO network. Traffic follows the SUMO network.
All nine bundled CARLA towns have a median endpoint distance below 2 meters.

## Three settings that do not move the map

| Setting | Meaning | If you leave it out |
| --- | --- | --- |
| `center`, `zoom` | What the viewer shows first | The whole map |
| `origin` | Offset for the positions in recordings (`initial_x`, `initial_y`) | The value of the run, or zero |
| `projParameter`, `netOffset` | Where the SUMO network lies on Earth. Part of the `.net.xml` file. | |

`(0, 0)` is a valid center and a valid origin. It is not the same as leaving the setting out.

## Share a map

```bash
metsr maps export village --to village.zip
metsr maps import village.zip      # on the other computer
```

The ZIP file has a `map.json` and the files that it names, with relative paths:

```json
{
  "format": "metsr-map", "format_version": 1,
  "name": "village", "title": "Village", "version": "2",
  "geojson": "village.geojson", "network": "village.net.xml", "id_field": "road",
  "view": {"center": [-86.91, 40.42], "zoom": 14}, "trajectory_origin": null,
  "layers": {"zones": "zones.geojson"},
  "attribution": "Your name", "license": "CC-BY-4.0"
}
```

Registered maps are copied to `~/.metsr/maps`, or to the folder in `METSR_HOME`. A new
version is stored beside the old ones and becomes the current one. Replacing the same
version needs `--replace`. An import that fails leaves the registered map as it was.

Packages may have up to 64 files and 1 GB. Paths that leave the package, missing members
and duplicate names are refused. Each run records the name, version and SHA-256 digest of
its map.

## Bundled maps

`metsr list maps` shows what is installed. `Grid4x4`, `Intersection` and `Town05` come
with the package. The others are in the repository or can be downloaded:

| Data set | Maps | Size |
| --- | --- | --- |
| `carla-towns` | Town01 to Town07, Town10 | 14 MB |
| `carla-town12` | Town12 | 100 MB |
| `nyc` | New York City, with zones, stations and travel demand | 124 MB |

```bash
metsr datasets download carla-towns
```

Downloads are checked against SHA-256 digests. An interrupted or damaged download never
replaces data that is already there. `metsr list datasets` names the license of each set.
`metsr datasets register my-city FOLDER` adds a data folder of your own, laid out like
the repository's `data/` folder.
