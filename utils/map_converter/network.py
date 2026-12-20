"""Lane and connection operations shared by the source translators."""

from collections import defaultdict
from itertools import combinations, pairwise
import math
import xml.etree.ElementTree as ET


def points(lane):
    for item in lane.get("shape", "").split():
        p = tuple(map(float, item.split(",")))
        yield p if len(p) == 3 else (*p, 0.0)


def shape(line):
    return " ".join(",".join(f"{v:.6f}" for v in p) for p in line)


def length(line):
    return sum(math.dist(a, b) for a, b in pairwise(line))


def write_lane(lane, line):
    lane.set("shape", shape(line))
    # Length must follow the serialized line, including elevation.
    size = length(points(lane))
    if not math.isfinite(size) or size < 1e-6:
        raise ValueError(f"Degenerate lane {lane.get('id')}")
    lane.set("length", f"{size:.6f}")


def partition(line, weights):
    """Split a 3D path at the old relative stop positions, with shared vertices."""
    size = length(line)
    total = sum(weights)
    if size <= 0 or total <= 0:
        raise ValueError("Cannot split a zero-length path")
    stops = [size * sum(weights[:i]) / total for i in range(1, len(weights))]
    parts = [[line[0]]]
    s = 0
    for a, b in pairwise(line):
        step = math.dist(a, b)
        if step == 0:
            continue
        while stops and stops[0] <= s + step:
            t = (stops.pop(0) - s) / step
            p = tuple(x + (y-x)*t for x, y in zip(a, b))
            parts[-1].append(p)
            parts.append([p])
        if parts[-1][-1] != b:
            parts[-1].append(b)
        s += step
    if len(parts) != len(weights):
        raise ValueError("Invalid internal subdivision")
    return parts


def lane_id(connection, side):
    return connection.get(side) + "_" + connection.get(side + "Lane")


def original(lane):
    param = lane.find("param[@key='origId']")
    if param is None:
        return None
    return param.get("value")


class Network:
    def __init__(self, root):
        self.root = root
        self.edges = {e.get("id"): e for e in root.findall("edge") if not e.get("function")}
        self.lanes = {l.get("id"): l for l in root.findall("edge/lane")}
        self.nodes = {j.get("id"): j for j in root.findall("junction")}
        self.offset = tuple(map(float, root.find("location").get("netOffset").split(",")))
        self.links = defaultdict(list)
        self.connections = []
        for c in root.findall("connection"):
            src, dst = lane_id(c, "from"), lane_id(c, "to")
            if c.get("from") in self.edges:
                self.connections.append((src, dst, c))
            else:
                self.links[src, dst].append(c.get("via"))

    def chain(self, connection, dst):
        current = connection.get("via")
        path = []
        while current:
            if current in path or current not in self.lanes:
                raise ValueError(f"Invalid internal path at {current}")
            path.append(current)
            choices = self.links[current, dst]
            if len(choices) != 1:
                raise ValueError(f"Expected one continuation from {current} to {dst}")
            current = choices[0]
        return path

    def set_path(self, connection, chain, line):
        weights = [max(1e-5, length(points(self.lanes[k]))) for k in chain]
        for k, part in zip(chain, partition(line, weights)):
            write_lane(self.lanes[k], part)
            # Internal junctions mark the stop positions between via lanes.
            if k != chain[0] and k in self.nodes and self.nodes[k].get("type") == "internal":
                for name, value in zip("xyz", part[0]):
                    self.nodes[k].set(name, f"{value:.6f}")
        if "shape" in connection.attrib:
            connection.set("shape", shape(line))


def check_topology(net):
    """Verify every link, signal index, and conflict row in the final file."""
    if not net.edges or not net.lanes:
        raise ValueError("Empty road network")
    for tag, entries in (("edge/lane", net.lanes), ("junction", net.nodes)):
        if len(net.root.findall(tag)) != len(entries):
            raise ValueError(f"Duplicate {tag} identifiers")
    programs = defaultdict(list)
    for signal in net.root.findall("tlLogic"):
        programs[signal.get("id")].extend(len(p.get("state")) for p in signal.findall("phase"))
    for c in net.root.findall("connection"):
        for side in ("from", "to"):
            k = lane_id(c, side)
            if k not in net.lanes:
                raise ValueError(f"Connection references missing lane {k}")
        if c.get("via") and c.get("via") not in net.lanes:
            raise ValueError(f"Missing via lane {c.get('via')}")
        if c.get("tl"):
            widths = programs[c.get("tl")]
            if not widths or not 0 <= int(c.get("linkIndex", "-1")) < min(widths):
                raise ValueError(f"Invalid link index for traffic light {c.get('tl')}")
    tables = {}
    for j in net.nodes.values():
        internal = j.get("intLanes", "").split()
        for k in internal + j.get("incLanes", "").split():
            if k not in net.lanes:
                raise ValueError(f"Junction {j.get('id')} references missing lane {k}")
        rows = j.findall("request")
        if not rows:
            continue
        n = len(internal)
        if sorted(int(row.get("index")) for row in rows) != list(range(n)):
            raise ValueError(f"Inconsistent conflict indices at junction {j.get('id')}")
        for row in rows:
            for attr in ("response", "foes"):
                bits = row.get(attr, "")
                if len(bits) != n or set(bits) - set("01"):
                    raise ValueError(f"Malformed {attr} at junction {j.get('id')}")
            i = int(row.get("index"))
            tables[internal[i]] = j.get("id"), i, row.get("foes")[::-1]
    return tables


def new_crossings(net, joins, before):
    """Flag newly crossing movements without inferring priority from a 2D test."""
    from shapely.geometry import LineString

    tables = check_topology(net)
    movements = defaultdict(list)
    for src, dst, chain in joins:
        if chain[-1] in tables:
            junction, i, foes = tables[chain[-1]]
            line = LineString([p for k in chain for p in points(net.lanes[k])])
            movements[junction].append((src, dst, i, foes, chain[0], line))
    crossings = []
    for group in movements.values():
        for a, b in combinations(group, 2):
            src, dst, i, foes, k, line = a
            src2, dst2, j, foes2, other, line2 = b
            if src == src2 or dst == dst2 or foes[j] == "1" or foes2[i] == "1":
                continue
            if line.crosses(line2) and not LineString(before[k]).crosses(LineString(before[other])):
                crossings.append((k, other))
    return crossings


def validate(path, changed, joins):
    net = Network(ET.parse(path).getroot())
    tables = check_topology(net)
    for k in changed:
        line = list(points(net.lanes[k]))
        n = float(net.lanes[k].get("length"))
        if not (len(line) >= 2 and n > 0 and abs(length(line) - n) < .001):
            raise ValueError(f"Invalid 3D length on {k}")
    gap = 0.0
    for src, dst, chain in joins:
        for a, b in pairwise([src, *chain, dst]):
            error = math.dist(list(points(net.lanes[a]))[-1], next(points(net.lanes[b])))
            if error > .001:
                raise ValueError(f"Broken join from {a} to {b}: {error:.4f} m")
            gap = max(gap, error)
    return dict(edges=len(net.edges), lanes=len(net.lanes), conflict_rows=len(tables),
                signals=len(net.root.findall("tlLogic")), checked_lengths=len(changed),
                checked_paths=len(joins), max_join_gap_m=gap)
