"""Build lane centerlines and directed movement paths from the source XODR."""

from collections import defaultdict
from itertools import pairwise
import math
import xml.etree.ElementTree as ET

from .network import Network, new_crossings, original, points, write_lane


def key_of(lane):
    value = original(lane)
    if value:
        road, sep, lane_id = value.rpartition("_")
        if sep and road.isdigit() and lane_id.lstrip("-").isdigit():
            return road, int(lane_id)
    return None


def identify(lane, key):
    param = lane.find("param[@key='origId']")
    if param is None:
        param = ET.SubElement(lane, "param", key="origId")
    param.set("value", f"{key[0]}_{key[1]}")


def driving(lane):
    return lane.get("type") == "driving"


def route_key(src, dst):
    a, i = src.rsplit("_", 1)
    b, j = dst.rsplit("_", 1)
    return {"from": a, "to": b, "fromLane": i, "toLane": j}


class OpenDrive:
    def __init__(self, source, resolution):
        import carla

        text = source.read_text(encoding="utf-8-sig")
        root = ET.fromstring(text)
        self.roads = {r.get("id"): r for r in root.findall("road")}
        if not self.roads or not all(k.isdigit() for k in self.roads):
            raise ValueError("CARLA requires an OpenDRIVE map with numeric road IDs")
        self.sections = {}
        self.bounds = {}
        self.physical = set()
        for road, r in self.roads.items():
            sections = r.findall("lanes/laneSection")
            self.sections[road] = sections
            self.bounds[road] = [float(s.get("s")) for s in sections] + [float(r.get("length"))]
            if r.get("junction") == "-1":
                for i, s in enumerate(sections):
                    for lane in s.findall("*/lane[@type='driving']"):
                        self.physical.add((road, i, int(lane.get("id"))))
        self.junctions = {j.get("id") for j in root.findall("junction")}
        self.turns = defaultdict(list)
        self.unresolved = []
        for j in root.findall("junction"):
            for c in j.findall("connection"):
                road = c.get("connectingRoad")
                if road not in self.roads:
                    continue
                for link in c.findall("laneLink"):
                    lane = int(link.get("to"))
                    path, target = self.follow(road, lane)
                    if not path:
                        continue
                    if not target:
                        self.unresolved.append(f"{road}_{lane}")
                        continue
                    src = c.get("incomingRoad"), int(link.get("from"))
                    self.turns[j.get("id"), src, target].append(path)
        self.map = carla.Map(source.stem, text)
        self.resolution = resolution
        self.offset = (0, 0)

    def follow(self, road, lane):
        """Follow lane renumbering across every section in driving order."""
        direction = "successor" if lane < 0 else "predecessor"
        indices = range(len(self.sections[road]))
        spans = []
        for i in (indices if lane < 0 else reversed(indices)):
            item = self.sections[road][i].find(f"*/lane[@id='{lane}']")
            if item is None or not driving(item):
                return spans, None
            spans.append((road, i, lane))
            link = item.find("link/" + direction)
            if link is None:
                return spans, None
            lane = int(link.get("id"))
        exit_link = self.roads[road].find("link/" + direction)
        if exit_link is None:
            return spans, None
        return spans, (exit_link.get("elementId"), lane)

    def point(self, span, s):
        road, index, lane = span
        lo, hi = self.bounds[road][index:index+2]
        # CARLA takes a float station. Stay on the owning side of a section
        # boundary even when rounding a long road's station to float32.
        for delta in (1e-5, 1e-4, .001, .01):
            eps = min(delta, (hi-lo)/4)
            wp = self.map.get_waypoint_xodr(int(road), lane, min(hi-eps, max(lo+eps, s)))
            if wp is not None and wp.section_id == index:
                p = wp.transform.location
                return p.x + self.offset[0], self.offset[1] - p.y, p.z
        raise ValueError(f"No CARLA waypoint for section {span} at {s:.5f} m")

    def sample(self, span, trim_start=0, trim_end=0):
        road, index, lane = span
        lo, hi = self.bounds[road][index:index+2]
        if lane > 0:
            lo, hi = hi, lo
        sign = 1 if lane < 0 else -1
        start, end = lo+sign*trim_start, hi-sign*trim_end
        n = max(1, math.ceil(abs(end-start) / self.resolution))
        p = self.point(span, start)
        line = [p]

        # A fixed pitch can miss sharp turns and steep transitions. Refine
        # until the 3D midpoint is within 5 mm of its interpolated position.
        def refine(a, b, left, right):
            if abs(a-b) > .02:
                m = (a+b) / 2
                middle = self.point(span, m)
                if math.dist(middle, tuple((x+y)/2 for x, y in zip(left, right))) > .005:
                    refine(a, m, left, middle)
                    refine(m, b, middle, right)
                    return
            line.append(right)

        for i in range(n):
            a = start + (end-start) * i/n
            b = start + (end-start) * (i+1)/n
            refine(a, b, line[-1], self.point(span, b))
        return line

    def expected(self, net):
        """Map each source lane link to the two directed external lane IDs."""
        ends = {}
        for edge in net.edges.values():
            for lane in edge.findall("lane[@type='driving']"):
                for side in ("to", "from"):
                    ends[side, edge.get(side), key_of(lane)] = lane.get("id")
        expected = defaultdict(list)
        unresolved = list(self.unresolved)
        for (junction, incoming, outgoing), choices in self.turns.items():
            src = ends.get(("to", junction, incoming))
            dst = ends.get(("from", junction, outgoing))
            if src and dst:
                expected[src, dst].extend(choices)
            else:
                unresolved.extend(f"{path[0][0]}_{path[0][2]}" for path in choices)
        return expected, unresolved

    def compile(self, run, temp):
        # Keep the compiler's signal and conflict indexing. Recompile missing
        # XODR links *before* that indexing is finalized. A newly explicit
        # connection can suppress a previously guessed turn on the same edge.
        additions, deletions, edge_deletions = set(), set(), set()
        for _ in range(6):
            patch = temp / "source.con.xml"
            options = []
            if additions or deletions:
                links = ET.Element("connections")
                for a, b in sorted(edge_deletions):
                    ET.SubElement(links, "delete", {"from": a, "to": b})
                for pair in sorted(deletions):
                    key = route_key(*pair)
                    if (key["from"], key["to"]) not in edge_deletions:
                        ET.SubElement(links, "delete", key)
                for pair in sorted(additions):
                    ET.SubElement(links, "connection", route_key(*pair))
                ET.ElementTree(links).write(patch)
                options = ["--connection-files", str(patch)]
            net = run(options)
            expected, unresolved = self.expected(net)
            missing = set(expected) - {(s, d) for s, d, _ in net.connections}
            # Only prune guessed turns from approaches with explicit XODR
            # movements. An incomplete source must never strand an approach.
            approaches = {s for s, d in expected}
            extra = {(s, d) for s, d, _ in net.connections if s in approaches
                     and driving(net.lanes[d]) and (s, d) not in expected}
            if not (missing or extra):
                return net, expected, unresolved, len(additions), sorted(deletions)
            # The compiler can regenerate the last lane on an inferred
            # edge-to-edge turn. Block that turn only if no source lane
            # (including non-driving lanes) connects these edges.
            def edges(pair):
                return tuple(k.rsplit("_", 1)[0] for k in pair)

            protect = {edges(pair) for pair in expected}
            for s, d, c in net.connections:
                if c.get("via") and key_of(net.lanes[c.get("via")]):
                    protect.add(edges((s, d)))
            remove = {edges(pair) for pair in extra} - protect
            if missing <= additions and extra <= deletions and remove <= edge_deletions:
                break
            edge_deletions.update(remove)
            additions.update(missing)
            deletions.update(extra)
        raise ValueError(f"OpenDRIVE lane links differ: missing {sorted(missing)[:5]}, extra {sorted(extra)[:5]}")

    def rebuild(self, net, expected, unresolved):
        self.offset = net.offset
        # The compiler reads the XODR geoReference and removes unavailable
        # optional geoid grids. CARLA supplies local elevation directly.
        paths = []
        trims = set()
        for src, dst, c in net.connections:
            if not (driving(net.lanes[src]) and driving(net.lanes[dst])):
                continue
            junction = net.edges[c.get("from")].get("to")
            chain = net.chain(c, dst)
            if not chain:
                continue
            # A SUMO-only subdivision gets a short, positive through path
            # taken from the adjoining source sections. Never trim a real turn.
            direct = junction not in self.junctions
            if direct:
                trims.update(((src, True), (dst, False)))
            paths.append((src, dst, chain, c, direct))

        physical = {}
        endpoints = {}
        raw_ends = {}
        for edge in net.edges.values():
            section = int(edge.get("id").partition("#")[2] or 0)
            for lane in edge.findall("lane[@type='driving']"):
                k = lane.get("id")
                road, number = key_of(lane)
                span = road, section, number
                if span not in self.physical:
                    raise ValueError(f"Cannot resolve OpenDRIVE section for {k}: {span}")
                a, b = self.bounds[road][section:section+2]
                trim = min(.10, (b-a)/4)
                left = trim if (k, False) in trims else 0
                right = trim if (k, True) in trims else 0
                line = self.sample(span, left, right)
                write_lane(lane, line)
                physical[k] = span, left, right
                endpoints[k] = line[0], line[-1]
                raw_ends[k] = (self.point(span, a if number < 0 else b),
                               self.point(span, b if number < 0 else a))

        # A zero-width taper may be dropped during topology compilation.
        # Keep the missing tail on the preceding terminal lane when the
        # XODR link is explicit and no downstream movement uses that end.
        missing = self.physical - {v[0] for v in physical.values()}
        outgoing = {src for src, _, _ in net.connections}
        terminal = {v[0]: k for k, v in physical.items() if k not in outgoing}
        extended = {}
        for span in sorted(missing):
            road, i, lane = span
            item = self.sections[road][i].find(f"*/lane[@id='{lane}']")
            prev, nxt = ("predecessor", "successor") if lane < 0 else ("successor", "predecessor")
            link = item.find("link/" + prev)
            if link is None or item.find("link/" + nxt) is not None:
                continue
            prior = road, i + (-1 if lane < 0 else 1), int(link.get("id"))
            k = terminal.get(prior)
            tail = self.sample(span)
            if k and math.dist(endpoints[k][1], tail[0]) < .01:
                line = list(points(net.lanes[k])) + tail[1:]
                write_lane(net.lanes[k], line)
                extended[k] = span
                missing.remove(span)

        before = {chain[0]: [pt for k in chain for pt in points(net.lanes[k])]
                  for _, _, chain, _, _ in paths}
        aliases, inferred, seams = [], [], {}
        changed, joins, sampled = set(physical), [], {}
        for src, dst, chain, c, direct in paths:
            start, end = endpoints[src][1], endpoints[dst][0]
            choices = expected.get((src, dst), ())
            if direct:
                line = [start, raw_ends[src][1], raw_ends[dst][0], end]
            elif choices:
                # A SUMO connection is unique per endpoint pair.
                hint = key_of(net.lanes[chain[0]])
                path = next((p for p in choices if (p[0][0], p[0][2]) == hint), choices[0])
                aliases.extend(f"{p[0][0]}_{p[0][2]}" for p in choices if p != path)
                line = [p for span in path for p in self.sample(span)]
                delta = max(math.dist(start, line[0]), math.dist(end, line[-1]))
                if delta > .05:
                    seams[chain[0]] = delta
                # Short joins also retain the curve when XODR endpoints
                # themselves are discontinuous.
                line = [start, *line[1:-1], end] if delta <= .001 else [start, *line, end]
                sampled[chain[0]] = path
                for element in (c, net.lanes[chain[0]]):
                    identify(element, (path[0][0], path[0][2]))
            else:
                inferred.append(chain[0])
                # A turn inferred by the compiler has no source lane curve.
                # Keep the turn continuous with both measured approach tangents.
                line = interpolate(net.lanes[src], net.lanes[dst], self.resolution)
            if changed.intersection(chain):
                raise ValueError(f"Shared internal lane on {src} to {dst}")
            net.set_path(c, chain, line)
            changed.update(chain)
            joins.append((src, dst, chain))
        report = dict(physical_sections=len(physical), sampled_movements=len(sampled),
                      direct_links=sum(p[-1] for p in paths), omitted_sections=sorted(missing),
                      terminal_extensions=extended, crossings_without_foes=new_crossings(net, joins, before),
                      unmatched_movements=unresolved, shared_movements=aliases,
                      inferred_paths=inferred, source_seams_m=seams)
        return report, changed, joins, physical, sampled

    def validate(self, candidate, physical, sampled, joins, extended):
        """Cross-check serialized geometry at stations between the coarse samples."""
        from shapely.geometry import LineString, Point
        net = Network(ET.parse(candidate).getroot())
        max_position = 0.0
        max_lane = 0.0
        max_turn = 0.0

        def error(span, curve, left=0, right=0):
            road, i, lane = span
            a, b = self.bounds[road][i:i+2]
            if lane > 0:
                a, b = b, a
            sign = 1 if lane < 0 else -1
            a, b = a + sign*left, b - sign*right
            count = max(1, math.ceil(abs(b-a) / self.resolution))
            return max(curve.distance(Point(self.point(span, a+(b-a)*(j+.5)/count)[:2]))
                       for j in range(count))

        for k, (span, left, right) in physical.items():
            line = list(points(net.lanes[k]))
            road, i, lane = span
            a, b = self.bounds[road][i:i+2]
            if lane > 0:
                a, b = b, a
            sign = 1 if lane < 0 else -1
            tip = self.point(span, b-sign*right)
            if k in extended:
                extra = extended[k]
                tip = self.sample(extra)[-1]
                max_lane = max(max_lane, error(extra, LineString(line)))
            max_position = max(max_position, math.dist(self.point(span, a+sign*left), line[0]),
                               math.dist(tip, line[-1]))
            max_lane = max(max_lane, error(span, LineString(line), left, right))
        for _, _, chain in joins:
            if chain[0] in sampled:
                curve = LineString([p for k in chain for p in points(net.lanes[k])])
                for span in sampled[chain[0]]:
                    max_turn = max(max_turn, error(span, curve))
        if max_position > .001 or max(max_lane, max_turn) > .025:
            raise ValueError(f"Source geometry error (m): {max_position}, {max_lane}, {max_turn}")
        return dict(max_endpoint_m=max_position, max_lane_sample_m=max_lane, max_turn_sample_m=max_turn)


def interpolate(src, dst, resolution):
    a, b = list(points(src))[-2:]
    c, d = list(points(dst))[:2]
    size = math.dist(b, c)
    controls = [b, tuple(y+(y-x)*size/(3*math.dist(a,b)) for x,y in zip(a,b)),
                tuple(x+(x-y)*size/(3*math.dist(c,d)) for x,y in zip(c,d)), c]
    n = max(2, math.ceil(size/resolution))
    def point(t):
        pts = controls
        while len(pts) > 1:
            pts = [tuple(x*(1-t)+y*t for x,y in zip(a,b)) for a,b in pairwise(pts)]
        return pts[0]
    return [point(i/n) for i in range(n+1)]
