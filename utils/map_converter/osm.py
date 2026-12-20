"""Keep OSM road reference lines, directions and elevations in the projected network."""

from collections import defaultdict
import math
import xml.etree.ElementTree as ET

from .network import length, original, points, shape, write_lane


def records(path, tag):
    """Stream the two passes so a regional extract need not reside in memory."""
    with path.open("rb") as stream:
        events = ET.iterparse(stream, events=("start", "end"))
        _, root = next(events)
        if root.tag != "osm":
            raise ValueError("Expected an OSM XML extract")
        for event, item in events:
            if event != "end" or item.tag not in ("node", "way", "relation"):
                continue
            if item.tag == tag:
                yield item
            root.clear()


def source_sections(path, net):
    by_way = defaultdict(list)
    for edge in net.edges.values():
        by_way[original(edge.find("lane"))].append(edge)
    sections, nodes = {}, {}
    for way in records(path, "way"):
        edges = by_way.get(way.get("id"))
        if not edges:
            continue
        refs = [nd.get("ref") for nd in way.findall("nd")]
        # Splits are bounded by actual OSM node IDs. Keep intermediate nodes
        # even when SUMO would simplify a nearly straight stretch.
        positions = defaultdict(list)
        for i, node in enumerate(refs):
            positions[node].append(i)
        for edge in edges:
            reverse = edge.get("id").startswith("-")
            pairs = [(i, j) for i in positions[edge.get("from")] for j in positions[edge.get("to")]
                     if (i > j if reverse else i < j)]
            if len(pairs) != 1:
                continue
            a, b = pairs[0]
            ids = refs[b:a+1][::-1] if reverse else refs[a:b+1]
            sections[edge.get("id")] = ids
            nodes.update(dict.fromkeys(ids))
    from pyproj import Transformer
    projection = net.root.find("location").get("projParameter")
    project = Transformer.from_crs("EPSG:4326", projection, always_xy=True)
    for node in records(path, "node"):
        k = node.get("id")
        if k not in nodes:
            continue
        x, y = project.transform(float(node.get("lon")), float(node.get("lat")), errcheck=True)
        ele = node.find("tag[@k='ele']")
        try:
            z = float(ele.get("v")) if ele is not None else 0.0
        except ValueError:
            z = 0.0
        nodes[k] = (x+net.offset[0], y+net.offset[1], z if math.isfinite(z) else 0.0)
    return sections, nodes


def lane_shape(line, offset, old):
    """Offset the source polyline between the compiler's two junction cuts."""
    from shapely.geometry import LineString, Point

    if len(line) <= 2:
        return old
    reference = LineString(line)
    # A centered lane can accumulate sub-nanometre roundoff from summing
    # lane widths. Such offsets can fail inside GEOS on ordinary bends.
    shifted = reference.parallel_offset(abs(offset), "left" if offset > 0 else "right",
                                        join_style=2) if abs(offset) > 1e-8 else reference
    if shifted.is_empty or shifted.geom_type != "LineString":
        return old
    coords = list(shifted.coords)
    if math.dist(coords[0][:2], line[0][:2]) > math.dist(coords[-1][:2], line[0][:2]):
        coords.reverse()
        shifted = LineString(coords)
    start, end = (shifted.project(Point(p[:2])) for p in (old[0], old[-1]))
    if start >= end or max(shifted.distance(Point(p[:2])) for p in (old[0], old[-1])) > .1:
        return old  # Nonstandard spread, taper or overlapping junction cuts.
    length = 0.0
    result = [old[0]]
    for a, b in zip(coords, coords[1:-1]):
        length += math.dist(a[:2], b[:2])
        if start + .001 < length < end - .001:
            z = reference.interpolate(reference.project(Point(b[:2]))).z
            result.append((*b[:2], z))
    return result + [old[-1]]


def rebuild(path, net):
    sections, nodes = source_sections(path, net)
    unresolved, changed, joins = [], set(), []
    for k, edge in net.edges.items():
        refs = sections.get(k)
        if not refs or any(nodes[n] is None for n in refs):
            unresolved.append(k)
            continue
        line = [nodes[n] for n in refs]
        edge.set("shape", shape(line))
        lanes = edge.findall("lane")
        widths = [float(l.get("width", "3.2")) for l in lanes]
        offset = -sum(widths) / (2 if edge.get("spreadType") == "center" else 1)
        for lane, width in zip(lanes, widths):
            curve = lane_shape(line, offset+width/2, list(points(lane)))
            write_lane(lane, curve)
            changed.add(lane.get("id"))
            offset += width
    paths, cuts = [], set()
    for src, dst, c in net.connections:
        chain = net.chain(c, dst)
        if not chain:
            continue
        paths.append((src, dst, c, chain))
        if any(length(points(net.lanes[k])) < 1e-6 for k in chain):
            cuts.update(((src, -1), (dst, 0)))

    # A through junction can have a coincident start and end. Transfer a
    # short piece of each adjoining lane to it once, even for shared ends.
    for k, end in sorted(cuts):
        line = list(points(net.lanes[k]))
        if end == -1:
            line.reverse()
        while len(line) > 1 and line[0] == line[1]:
            line.pop(0)
        if len(line) < 2:
            raise ValueError(f"Degenerate approach {k}")
        t = min(.25, .05 / math.dist(line[0], line[1]))
        line[0] = tuple(a+(b-a)*t for a, b in zip(*line[:2]))
        write_lane(net.lanes[k], line[::-1] if end == -1 else line)
        changed.add(k)

    for src, dst, c, chain in paths:
        if (src, -1) in cuts or (dst, 0) in cuts:
            line = [p for k in chain for p in points(net.lanes[k])]
            if (src, -1) in cuts:
                line.insert(0, list(points(net.lanes[src]))[-1])
            if (dst, 0) in cuts:
                line.append(next(points(net.lanes[dst])))
            net.set_path(c, chain, line)
        else:
            for via in chain:
                write_lane(net.lanes[via], list(points(net.lanes[via])))
        changed.update(chain)
        joins.append((src, dst, chain))
    return dict(source_edges=len(net.edges)-len(unresolved), unresolved_ways=unresolved,
                cut_lane_ends=len(cuts)), changed, joins
