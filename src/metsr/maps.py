"""Portable map packages: road geometry to display, and optionally a SUMO network to drive on.

A package is a folder or ZIP file with a ``map.json``. Coordinates are WGS84
``[longitude, latitude]`` in decimal degrees.
"""

from contextlib import contextmanager
from dataclasses import dataclass, field, replace as _replace
from functools import lru_cache
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import statistics
import tempfile
from xml.etree import ElementTree
import zipfile

from . import resources
from .errors import MapError
from .recording import patiently, read_json
from .projection import projection

FORMAT_VERSION = 1
LAYERS = ("zones", "charging_stations", "buildings", "thumbnail")
MAX_FILES, MAX_BYTES = 64, 1024 * 1024 * 1024
# SUMO edges without one of these words in their type are dropped by METS-R SIM.
_DRIVABLE = ("highway", "driving")
_SHIFT_LIMIT_M = 5.0
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")


# SUMO networks
# -------------

@dataclass(frozen=True)
class Network:
    """Edges of a SUMO network, in its own meters, with the conversion to degrees."""

    projection_text: str
    offset: tuple
    edges: dict
    skipped: tuple
    signals: int

    def to_wgs84(self, x, y):
        return projection(self.projection_text).inverse(x - self.offset[0], y - self.offset[1])

    def from_wgs84(self, lon, lat):
        x, y = projection(self.projection_text).forward(lon, lat)
        return x + self.offset[0], y + self.offset[1]


def _shape(text):
    return [tuple(map(float, point.split(",")[:2])) for point in text.split()]


@lru_cache(maxsize=4)
def _read_network(path, _stamp):
    location, edges, skipped, signals = {}, {}, [], 0
    source = open(path, "rb")  # Python 3.10 would keep a file that is refused open.
    try:
        context = ElementTree.iterparse(source, events=("start", "end"))
        _, root = next(context)
        if root.tag != "net":
            raise MapError(f"{path} is not a SUMO network (its root element is <{root.tag}>)")
        for event, item in context:
            if event == "start":
                continue
            if item.tag == "location":
                location = dict(item.attrib)
            elif item.tag == "tlLogic":
                signals += 1
            elif item.tag == "edge" and item.get("function") not in ("internal", "crossing", "walkingarea"):
                if any(word in item.get("type", "") for word in _DRIVABLE):
                    lanes = [_shape(lane.get("shape", "")) for lane in item.iter("lane")]
                    edges[item.get("id")] = {"reference": _shape(item.get("shape", "")), "lanes": lanes,
                                             "from": item.get("from"), "to": item.get("to")}
                else:
                    skipped.append(item.get("id"))
            if item.tag in ("edge", "junction", "connection", "tlLogic"):
                root.clear()
    except ElementTree.ParseError as exc:
        raise MapError(f"{path} is not valid XML: {exc}") from exc
    finally:
        source.close()
    offset = tuple(map(float, location.get("netOffset", "0,0").split(",")))
    return Network(location.get("projParameter", ""), offset, edges, tuple(skipped), signals)


def read_network(path):
    """Parse a ``.net.xml`` file. Results are cached until the file changes."""
    path = Path(path).resolve()
    if not path.is_file():
        raise MapError(f"SUMO network not found: {path}")
    stat = path.stat()
    return _read_network(str(path), (stat.st_mtime_ns, stat.st_size))


def _center_line(edge):
    """Average the lanes of an edge, or use its reference line."""
    lanes = [lane for lane in edge["lanes"] if len(lane) > 1]
    if not lanes:
        return edge["reference"]
    if len({len(lane) for lane in lanes}) > 1:
        return lanes[len(lanes) // 2]
    return [(sum(p[0] for p in points) / len(points), sum(p[1] for p in points) / len(points))
            for points in zip(*lanes)]


def geojson_from_network(path):
    """Convert the drivable edges of a SUMO network to a GeoJSON FeatureCollection."""
    network, features = read_network(path), []
    for identifier, edge in network.edges.items():
        line = [[round(value, 7) for value in network.to_wgs84(*point)] for point in _center_line(edge)]
        if len(line) > 1:
            features.append({"type": "Feature", "properties": {"id": identifier},
                             "geometry": {"type": "LineString", "coordinates": line}})
    if not features:
        raise MapError(_no_edges(path, network))
    return {"type": "FeatureCollection", "features": features}


def _no_edges(path, network):
    return (f"{Path(path).name} has no edge that METS-R SIM would load. It keeps edges whose type contains "
            f"{' or '.join(map(repr, _DRIVABLE))} and would drop all {len(network.skipped)} here. "
            "Set edge types in SUMO, for example highway.residential.")


# GeoJSON
# -------

def _feature_name(index, identifier):
    return f"feature {index}" + (f" (id {identifier!r})" if identifier not in (None, "") else "")


def _check_position(point, label):
    if not isinstance(point, (list, tuple)) or len(point) < 2 or any(
            isinstance(value, bool) or not isinstance(value, (int, float)) for value in point[:2]):
        raise MapError(f"{label}: {point!r} is not a [longitude, latitude] pair")
    lon, lat = point[:2]
    if not (math.isfinite(lon) and math.isfinite(lat)):
        raise MapError(f"{label}: coordinates must be finite, got {point!r}")
    if abs(lon) > 180 or abs(lat) > 90:
        if abs(lat) <= 180 and abs(lon) <= 90:
            raise MapError(f"{label}: {point!r} looks like [latitude, longitude]. Write longitude first.")
        raise MapError(f"{label}: {point!r} is outside the range of degrees and looks like projected meters. "
                       "Convert the file to WGS84 (EPSG:4326).")
    return lon, lat


_DEPTH = {"Point": 0, "MultiPoint": 1, "LineString": 1, "MultiLineString": 2, "Polygon": 2, "MultiPolygon": 3}


def _positions(coordinates, depth, label):
    if depth == 0:
        yield _check_position(coordinates, label)
        return
    if not isinstance(coordinates, (list, tuple)) or not coordinates:
        raise MapError(f"{label}: the geometry has no coordinates")
    for item in coordinates:
        yield from _positions(item, depth - 1, label)


def _identifier(value):
    """Keep IDs exactly as written. Numbers become text without a decimal part."""
    if value is None or isinstance(value, (bool, dict, list)):
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value).strip() or None


def normalize_geojson(document, id_field="id", layer="roads"):
    """Validate a layer and copy its ID field to ``properties.id`` as text.

    Roads need a unique ID and line geometry. Zones and charging stations
    without an ID are numbered by position. Building IDs are optional.
    Returns the normalized document, its bounds and a list of warnings.
    """
    if not isinstance(document, dict) or document.get("type", "FeatureCollection") != "FeatureCollection" \
            or not isinstance(document.get("features"), list):
        raise MapError(f"The {layer} layer must be a GeoJSON FeatureCollection")
    if not document["features"]:
        raise MapError(f"The {layer} layer has no features")
    crs = json.dumps(document.get("crs") or "")
    if crs != '""' and not re.search(r"CRS84|4326", crs):
        raise MapError(f"The {layer} layer declares another coordinate system: {crs}. Convert it to WGS84.")
    allowed = ("LineString", "MultiLineString") if layer == "roads" else tuple(_DEPTH)
    features, warnings, seen = [], [], {}
    west = south = math.inf
    east = north = -math.inf
    numbered = 0
    for index, item in enumerate(document["features"]):
        if not isinstance(item, dict) or not isinstance(item.get("geometry"), dict):
            raise MapError(f"{layer} feature {index} has no geometry")
        properties = dict(item.get("properties") or {})
        raw = properties.get(id_field, item.get("id") if id_field == "id" else None)
        identifier = _identifier(raw)
        label = f"{layer} {_feature_name(index, identifier)}"
        if identifier is None:
            if layer == "roads":
                raise MapError(f"{label} has no {id_field!r} property. Roads need an ID to receive traffic data.")
            if layer != "buildings":
                identifier, numbered = str(index), numbered + 1
        if identifier is not None and layer != "buildings":
            if identifier in seen:
                raise MapError(f"{label} repeats the ID of feature {seen[identifier]}")
            seen[identifier] = index
        kind = item["geometry"].get("type")
        if kind not in allowed:
            raise MapError(f"{label} is a {kind}. Use {' or '.join(allowed)}.")
        for lon, lat in _positions(item["geometry"].get("coordinates"), _DEPTH[kind], label):
            west, east, south, north = min(west, lon), max(east, lon), min(south, lat), max(north, lat)
        lines = {"LineString": [item["geometry"]["coordinates"]],
                 "MultiLineString": item["geometry"]["coordinates"]}.get(kind, ())
        if any(len(line) < 2 for line in lines):
            raise MapError(f"{label} has a line with fewer than two points")
        if identifier is not None:
            properties["id"] = identifier
        features.append({"type": "Feature", "properties": properties, "geometry": item["geometry"]})
    if numbered:
        warnings.append(f"{numbered} {layer} features had no {id_field!r} and were numbered by position")
    if max(abs(south), abs(north)) > 85:
        warnings.append("Latitudes reach beyond 85 degrees. Check that each pair is [longitude, latitude].")
    return {"type": "FeatureCollection", "features": features}, (west, south, east, north), warnings


# Map packages
# ------------

def _pair(value, label):
    if value is None:
        return None
    if not isinstance(value, (list, tuple)) or len(value) != 2 or any(
            isinstance(item, bool) or not isinstance(item, (int, float)) or not math.isfinite(item)
            for item in value):
        raise MapError(f"{label} must be two finite numbers, got {value!r}")
    return tuple(float(item) for item in value)


@dataclass(frozen=True)
class Map:
    """A named, versioned map.

    ``center`` and ``zoom`` set the opening view; leave them out to fit the
    whole map. ``origin`` is the offset used to encode recorded positions
    (``initial_x`` and ``initial_y``). None of them moves the geometry. None
    means "not given", which differs from ``(0, 0)``.
    """

    name: str
    version: str = "1"
    geojson: Path = None
    network: Path = None
    title: str = None
    id_field: str = "id"
    center: tuple = None
    zoom: float = None
    origin: tuple = None
    layers: dict = field(default_factory=dict)
    attribution: str = None
    license: str = None
    lane_offset: int = 0

    def __post_init__(self):
        if not _NAME.fullmatch(self.name or ""):
            raise MapError(f"Map names use letters, digits, dots, dashes and underscores, got {self.name!r}")
        if not _NAME.fullmatch(str(self.version)):
            raise MapError(f"Map versions use letters, digits, dots, dashes and underscores, got {self.version!r}")
        if self.geojson is None and self.network is None:
            raise MapError(f"Map {self.name!r} needs a GeoJSON file, a SUMO network or both")
        unknown = set(self.layers) - set(LAYERS)
        if unknown:
            raise MapError(f"Unknown map layers: {', '.join(sorted(unknown))}. Choose from {', '.join(LAYERS)}.")
        center = _pair(self.center, "center")
        if center is not None:
            _check_position(center, "center")
        zoom = self.zoom
        if zoom is not None and (isinstance(zoom, bool) or not isinstance(zoom, (int, float)) or not 0 <= zoom <= 24):
            raise MapError(f"zoom must be between 0 and 24, got {zoom!r}")
        object.__setattr__(self, "version", str(self.version))
        object.__setattr__(self, "center", center)
        object.__setattr__(self, "origin", _pair(self.origin, "origin"))
        for name in ("geojson", "network"):
            if getattr(self, name) is not None:
                object.__setattr__(self, name, Path(getattr(self, name)))
        object.__setattr__(self, "layers", {key: Path(value) for key, value in self.layers.items()})

    @property
    def launchable(self):
        """True when the map includes a network that traffic can run on."""
        return self.network is not None

    # Geometry
    # --------

    def roads(self):
        """Return the normalized road layer, built from the network when there is no GeoJSON."""
        return self._layer("roads")[0]

    def bounds(self):
        """Return ``(west, south, east, north)`` of the roads in degrees."""
        return self._layer("roads")[1]

    def layer(self, name):
        """Return a normalized optional layer, or None when the map lacks it."""
        return self._layer(name)[0] if name in self.layers else None

    def _layer(self, name):
        path = self.geojson if name == "roads" else self.layers[name]
        source = path or self.network
        if not source.is_file():
            raise MapError(f"Map {self.name!r}: file not found: {source}")
        stat = source.stat()
        return _load_layer(str(source), path is None, self.id_field if name == "roads" else "id", name,
                           (stat.st_mtime_ns, stat.st_size))

    def view(self):
        """Return the opening view, or bounds to fit when no center was given."""
        west, south, east, north = self.bounds()
        return {"center": list(self.center) if self.center is not None else None,
                "zoom": self.zoom, "bounds": [west, south, east, north]}

    # Checks
    # ------

    def compare(self):
        """Compare GeoJSON roads with SUMO edges by ID and position, in meters.

        The shift is the median offset of road endpoints from the nearest of
        the edge's reference line and lane lines. A large one means the two
        files disagree about where the roads are.
        """
        if self.geojson is None or self.network is None:
            return None
        network = read_network(self.network)
        roads = {item["properties"]["id"]: item["geometry"] for item in self.roads()["features"]}
        matched = [identifier for identifier in roads if identifier in network.edges]
        ignored = set(roads) & set(network.skipped)
        east, north, distance, worst = [], [], [], []
        for identifier in matched:
            edge, geometry = network.edges[identifier], roads[identifier]
            lines = geometry["coordinates"] if geometry["type"] == "MultiLineString" else [geometry["coordinates"]]
            ends = [network.from_wgs84(*lines[0][0][:2]), network.from_wgs84(*lines[-1][-1][:2])]
            candidates = [line for line in (edge["reference"], _center_line(edge), *edge["lanes"]) if len(line) > 1]
            best = min(candidates, key=lambda line: math.dist(ends[0], line[0]) + math.dist(ends[1], line[-1]))
            for end, target in zip(ends, (best[0], best[-1])):
                east.append(end[0] - target[0])
                north.append(end[1] - target[1])
                distance.append(math.dist(end, target))
            worst.append((max(distance[-2:]), identifier))
        shift = (statistics.median(east), statistics.median(north)) if east else None
        report = {
            "roads": len(roads), "edges": len(network.edges), "matched": len(matched),
            "only_in_geojson": sorted(set(roads) - set(network.edges) - ignored),
            "only_in_network": sorted(set(network.edges) - set(roads)),
            "never_driven": sorted(ignored),  # Their type makes METS-R SIM leave them out.
            "median_shift_m": None if shift is None else [round(value, 2) for value in shift],
            "median_distance_m": round(statistics.median(distance), 2) if distance else None,
            "max_distance_m": round(max(distance), 2) if distance else None,
            "farthest": [{"id": identifier, "distance_m": round(value, 2)}
                         for value, identifier in sorted(worst, reverse=True)[:5]],
            "projection": network.projection_text.strip(), "net_offset": list(network.offset),
        }
        report["aligned"] = bool(shift) and math.hypot(*shift) <= _SHIFT_LIMIT_M
        return report

    def validate(self):
        """Check every file. Returns errors, warnings, bounds and the alignment report."""
        errors, warnings, bounds, comparison = [], [], None, None
        try:
            _, bounds, notes = self._layer("roads")
            warnings += notes
        except MapError as exc:
            errors.append(str(exc))
        for name in self.layers:
            if name == "thumbnail":
                if not self.layers[name].is_file():
                    errors.append(f"thumbnail not found: {self.layers[name]}")
                continue
            try:
                warnings += self._layer(name)[2]
            except MapError as exc:
                errors.append(str(exc))
        if self.network is not None:
            try:
                network = read_network(self.network)
                if not network.edges:
                    errors.append(_no_edges(self.network, network))
                projection(network.projection_text)
                comparison = self.compare() if not errors else None
                if network.skipped and network.edges and not (comparison and len(comparison["never_driven"]) == len(network.skipped)):
                    warnings.append(f"METS-R SIM will ignore {len(network.skipped)} edges whose type is not a road "
                                    f"for cars, for example {', '.join(network.skipped[:3])}")
            except MapError as exc:
                errors.append(str(exc))
        if comparison:
            if not comparison["matched"]:
                errors.append("No road ID appears in both the GeoJSON file and the SUMO network. "
                              "Check id_field, which is " + repr(self.id_field))
            elif not comparison["aligned"]:
                shift = comparison["median_shift_m"]
                warnings.append(f"The GeoJSON roads sit {math.hypot(*shift):.1f} m from the SUMO edges "
                                f"({shift[0]:+.1f} m east, {shift[1]:+.1f} m north at the median)")
            for key, what in (("only_in_geojson", "exist only in the GeoJSON file"), ("only_in_network", "exist only in the SUMO network"),
                              ("never_driven", "are drawn but never have traffic, because METS-R SIM ignores their edge type")):
                if comparison[key] and comparison["matched"]:
                    warnings.append(f"{len(comparison[key])} roads {what}, for example {', '.join(comparison[key][:3])}")
        if bounds and self.center is not None:
            west, south, east, north = bounds
            if not (west - 1 <= self.center[0] <= east + 1 and south - 1 <= self.center[1] <= north + 1):
                warnings.append(f"The opening view {self.center} is more than one degree away from the roads")
        return {"name": self.name, "version": self.version, "valid": not errors, "launchable": self.launchable
                and not errors, "errors": errors, "warnings": warnings, "bounds": bounds, "alignment": comparison}

    def check(self):
        """Raise MapError with every problem, or return the validation report."""
        report = self.validate()
        if report["errors"]:
            raise MapError(f"Map {self.name!r}: " + "\n".join(report["errors"]))
        return report

    # Use
    # ---

    def scenario(self):
        """Return a scenario that runs traffic on this map."""
        from .scenarios import Scenario
        if not self.launchable:
            raise MapError(f"Map {self.name!r} is for display only. Add a SUMO network to run traffic on it.")
        features = ["private_trips"]
        if read_network(self.network).signals:
            features.append("signals")
        settings = {"name": self.name, "network_file": str(self.network.resolve()), "map": self.name,
                    "jvm_options": "-Xss8M -Xms256M -Xmx2G"}
        if self.origin is not None:
            settings.update(initial_x=self.origin[0], initial_y=self.origin[1])
        facilities = {}
        for layer, target in (("zones", "zones"), ("charging_stations", "charging_stations")):
            if layer in self.layers:
                facilities[target] = [_facility(item, layer) for item in self.layer(layer)["features"]]
                features.append(target)
        if facilities:
            settings["facilities"] = facilities
            features += ["ride_hailing"] if "zones" in facilities else []
        return Scenario(self.name, self.title or self.name, settings=settings, map=self.name, features=tuple(features))

    def descriptor(self, base="", origin=None):
        """Describe the map for METS-R Vis. ``base`` prefixes the asset addresses."""
        resolved = self.origin if self.origin is not None else origin
        return {"format": "metsr-map", "format_version": FORMAT_VERSION, "name": self.name,
                "title": self.title or self.name, "version": self.version, "geojson": f"{base}roads.geojson",
                "id_field": "id", "view": self.view(),
                "trajectory_origin": None if resolved is None else list(resolved),
                "layers": {name: f"{base}{name}.geojson" for name in self.layers if name != "thumbnail"},
                "lane_offset": self.lane_offset, "attribution": self.attribution, "fingerprint": self.fingerprint()}

    def fingerprint(self):
        """Hash the map's files, so that a run can name exactly what it used."""
        digest = hashlib.sha256()
        for name, path in sorted({"geojson": self.geojson, "network": self.network, **self.layers}.items()):
            if path is not None:
                digest.update(name.encode() + b"\0" + _file_digest(path).encode())
        return digest.hexdigest()

    def manifest(self):
        """Return the ``map.json`` content with paths relative to the package."""
        names = self._members()
        return {"format": "metsr-map", "format_version": FORMAT_VERSION, "name": self.name, "title": self.title,
                "version": self.version, "geojson": names.get("geojson"), "network": names.get("network"),
                "id_field": self.id_field, "view": {"center": self.center, "zoom": self.zoom},
                "trajectory_origin": self.origin, "lane_offset": self.lane_offset,
                "layers": {key: names[key] for key in self.layers},
                "attribution": self.attribution, "license": self.license}

    def _members(self):
        """Choose package file names. Two layers can have files with the same name."""
        names = {}
        for key, path in {"geojson": self.geojson, "network": self.network, **self.layers}.items():
            if path is not None:
                names[key] = path.name if path.name not in names.values() else f"{key}_{path.name}"
        return names

    def write(self, folder):
        """Write the package to a folder."""
        folder = Path(folder)
        folder.mkdir(parents=True, exist_ok=True)
        for key, name in self._members().items():
            shutil.copyfile(getattr(self, key, None) or self.layers[key], folder / name)
        (folder / "map.json").write_text(json.dumps(self.manifest(), indent=2) + "\n", encoding="utf-8")
        return folder

    def export(self, path):
        """Write a ZIP package that another machine can import."""
        path = Path(path)
        self.check()
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=path.parent) as folder:
            package = Path(folder) / "package.zip"
            with zipfile.ZipFile(package, "w", zipfile.ZIP_DEFLATED) as archive:
                archive.writestr("map.json", json.dumps(self.manifest(), indent=2) + "\n")
                for key, name in self._members().items():
                    archive.write(getattr(self, key, None) or self.layers[key], name)
            os.replace(package, path)
        return path

    def preview(self, path=None):
        """Write a standalone page that overlays the roads and the SUMO edges."""
        from .map_preview import write_preview
        return write_preview(self, path)


def _facility(item, layer):
    """Turn a map feature into an ``add_zone`` or ``add_charging_station`` record in degrees."""
    kind, coordinates = item["geometry"]["type"], item["geometry"]["coordinates"]
    points = list(_positions(coordinates, _DEPTH[kind], layer))
    lon, lat = (statistics.fmean(axis) for axis in zip(*points))
    properties = item["properties"]
    record = {"name": properties.get("name") or properties["id"], "x": lon, "y": lat, "degrees": True}
    keys = ("capacity", "type") if layer == "zones" else ("l2", "dcfc", "bus", "price_l2", "price_dcfc")
    record.update({key: properties[key] for key in keys if properties.get(key) is not None})
    return record


@lru_cache(maxsize=8)
def _load_layer(path, is_network, id_field, layer, _stamp):
    if is_network:
        document, id_field = geojson_from_network(path), "id"
    else:
        try:
            with open(path, encoding="utf-8-sig") as source:
                document = json.load(source)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise MapError(f"{Path(path).name} is not valid JSON: {exc}") from exc
    return normalize_geojson(document, id_field, layer)


@lru_cache(maxsize=64)
def _cached_digest(path, _stamp):
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _file_digest(path):
    stat = Path(path).stat()
    return _cached_digest(str(path), (stat.st_mtime_ns, stat.st_size))


def load_map(folder):
    """Read a package folder. Every path in ``map.json`` has to stay inside it."""
    folder = Path(folder).resolve()
    manifest_path = folder / "map.json"
    if not manifest_path.is_file():
        raise MapError(f"{folder} has no map.json")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MapError(f"map.json is not valid JSON: {exc}") from exc
    if not isinstance(manifest, dict) or manifest.get("format") != "metsr-map":
        raise MapError('map.json must contain "format": "metsr-map"')
    if manifest.get("format_version") != FORMAT_VERSION:
        raise MapError(f"map.json has format version {manifest.get('format_version')!r}. "
                       f"This release reads version {FORMAT_VERSION}.")
    if not isinstance(manifest.get("name"), str):
        raise MapError("map.json has no name")

    def member(name, key):
        if name is None:
            return None
        if not isinstance(name, str):
            raise MapError(f"map.json: {key} must be a file name")
        _check_member(name)
        path = (folder / name).resolve()
        if not path.is_relative_to(folder):
            raise MapError(f"map.json: {key} points outside the package: {name}")
        if not path.is_file():
            raise MapError(f"map.json lists {name!r} for {key}, but the package does not contain it")
        return path

    view = manifest.get("view") or {}
    layers = manifest.get("layers") or {}
    return Map(manifest["name"], manifest.get("version", "1"), member(manifest.get("geojson"), "geojson"),
               member(manifest.get("network"), "network"), manifest.get("title"), manifest.get("id_field", "id"),
               view.get("center"), view.get("zoom"), manifest.get("trajectory_origin"),
               {key: member(name, key) for key, name in layers.items() if name},
               manifest.get("attribution"), manifest.get("license"), manifest.get("lane_offset", 0))


# Registry
# --------

def _maps_dir():
    return resources.user_dir() / "maps"


def _bundled():
    """Map packages in the checkout, the wheel and downloaded datasets."""
    from .datasets import cache_dir
    roots = [resources.data_root(), cache_dir() / "carla-towns", cache_dir() / "carla-town12"]
    found = {}
    for name in ("Grid4x4", "Intersection"):
        stem = resources.data_root() / "Synthetic" / name / "facility" / "road" / name
        found[name] = Map(name, "1", None, Path(f"{stem}.net.xml"), attribution="UMNILAB", license="CC-BY-4.0")
    towns = ["Town01", "Town02", "Town03", "Town04", "Town05", "Town06", "Town07", "Town10", "Town12"]
    for name in towns:
        for root in roots:
            base = root / "CARLA" / name / "facility" / "road" / name
            if Path(f"{base}.net.xml").is_file() and Path(f"{base}.geojson").is_file():
                found[name] = Map(name, "1", Path(f"{base}.geojson"), Path(f"{base}.net.xml"),
                                  title=f"CARLA {name}", origin=(0, 0), lane_offset=1,
                                  attribution="CARLA, CVC and UMNILAB", license="CC-BY-4.0")
                break
    return found


def _registered():
    maps = {}
    for current in sorted(_maps_dir().glob("*/current.json")):
        version = read_json(current)["version"]
        maps[current.parent.name] = load_map(current.parent / version)
    return maps


def list_maps():
    """Return bundled, downloaded and registered maps."""
    return list({**_bundled(), **_registered()}.values())


def get_map(name, version=None):
    """Return a map by name, or a package from its folder path."""
    if isinstance(name, Map):
        return name
    if isinstance(name, Path) or (isinstance(name, str) and (Path(name) / "map.json").is_file()):
        return load_map(name)
    folder = _maps_dir() / str(name)
    if version is not None and (folder / str(version) / "map.json").is_file():
        return load_map(folder / str(version))
    maps = {**_bundled(), **_registered()}
    found = maps.get(name) or next((item for key, item in maps.items() if key.lower() == str(name).lower()), None)
    if found is None or (version is not None and found.version != str(version)):
        raise MapError(f"Unknown map {name!r}" + (f" version {version}" if version is not None else "")
                       + f". Available: {', '.join(maps)}")
    return found


def register_map(item, replace=False):
    """Copy a map into the user folder and make its version the current one.

    Older versions stay available through ``get_map(name, version)``.
    """
    item.check()
    folder = _maps_dir() / item.name
    target = folder / item.version
    if item.name in _bundled():
        raise MapError(f"{item.name!r} is the name of a bundled map. Choose another name.")
    if target.exists() and not replace:
        raise MapError(f"Map {item.name!r} version {item.version} already exists. Use another version, or replace=True.")
    folder.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".new-", dir=folder))
    old = None
    try:
        item.write(staging / "map")
        load_map(staging / "map")
        if target.exists():
            old = staging / "old"
            os.replace(target, old)
        try:
            os.replace(staging / "map", target)
        except OSError:
            if old is not None:
                os.replace(old, target)
            raise
        pointer = staging / "current.json"
        pointer.write_text(json.dumps({"version": item.version}), encoding="utf-8")
        patiently(lambda: os.replace(pointer, folder / "current.json"))
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return load_map(target)


def remove_map(name):
    """Delete every registered version of a map."""
    if not (_maps_dir() / name / "current.json").is_file():
        raise MapError(f"{name!r} is not a registered map")
    shutil.rmtree(_maps_dir() / name)


def _check_member(name):
    path = PurePosixPath(name)
    if not name or "\\" in name or ":" in name or "\0" in name or path.is_absolute() or ".." in path.parts:
        raise MapError(f"Unsafe file name in the map package: {name!r}")


def unpack(package, folder):
    """Extract a ZIP package after checking names, count and size."""
    try:
        archive = zipfile.ZipFile(package)
    except (OSError, zipfile.BadZipFile) as exc:
        raise MapError(f"{package} is not a ZIP map package: {exc}") from exc
    with archive:
        members = [item for item in archive.infolist() if not item.is_dir()]
        if len(members) > MAX_FILES:
            raise MapError(f"The package has {len(members)} files. The limit is {MAX_FILES}.")
        if sum(item.file_size for item in members) > MAX_BYTES:
            raise MapError(f"The package is larger than {MAX_BYTES // 1024**2} MB when unpacked")
        names = set()
        for item in members:
            _check_member(item.filename)
            if (item.external_attr >> 16) & 0o170000 == 0o120000:
                raise MapError(f"The package contains a link: {item.filename!r}")
            if item.filename.lower() in names:
                raise MapError(f"The package lists {item.filename!r} twice")
            names.add(item.filename.lower())
        for item in members:
            target = Path(folder) / item.filename
            target.parent.mkdir(parents=True, exist_ok=True)
            remaining = item.file_size
            with archive.open(item) as source, open(target, "wb") as output:
                while block := source.read(1024 * 1024):
                    remaining -= len(block)
                    if remaining < 0:
                        raise MapError(f"{item.filename!r} is larger than the package says")
                    output.write(block)
    return Path(folder)


@contextmanager
def opened_map(path, *, name=None, network=None, **settings):
    """Read a package, a package folder or a GeoJSON or SUMO file for a moment, without registering it."""
    path = Path(path)
    with tempfile.TemporaryDirectory(prefix="metsr-map-") as folder:
        if path.is_dir():
            item = load_map(path)
        elif path.suffix.lower() == ".zip":
            item = load_map(unpack(path, Path(folder) / "package"))
        elif path.name.lower().endswith((".geojson", ".json")):
            item = Map(name or path.stem, geojson=path, network=network)
        elif path.name.lower().endswith((".net.xml", ".xml")):
            item = Map(name or path.name.split(".")[0], network=path)
        else:
            raise MapError(f"Cannot import {path.name}. Use a .zip package, a folder, .geojson or .net.xml.")
        changes = {key: value for key, value in {"name": name, "network": network, **settings}.items() if value is not None}
        yield _replace(item, **changes)


def import_map(path, *, name=None, version=None, id_field=None, network=None, replace=False, **settings):
    """Register a map from a package, a package folder or a GeoJSON or SUMO file.

    Nothing is registered, and no earlier version changes, unless every check passes.
    """
    with opened_map(path, name=name, version=version, id_field=id_field, network=network, **settings) as item:
        return register_map(item, replace=replace)
