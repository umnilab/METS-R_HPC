"""Rebuild the synthetic SUMO networks. SUMO's netconvert has to be installed.

    python data/Synthetic/build_networks.py [NETCONVERT]

Then refresh the GeoJSON files with: metsr maps from-net NETWORK GEOJSON
"""
import re, subprocess, sys, tempfile
from pathlib import Path

PROJ = "+proj=tmerc +lat_0=0 +lon_0=0 +k=1 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs"


def xml(tag, rows):
    return f"<{tag}>\n" + "\n".join("  " + r for r in rows) + f"\n</{tag}>\n"


def grid(n=4, block=300.0, speed=13.89):
    """n x n junctions joined by two-way, one-lane streets, centred on the origin."""
    half = (n - 1) * block / 2
    nodes = [f'<node id="J{r}{c}" x="{c * block - half}" y="{r * block - half}" type="priority"/>'
             for r in range(n) for c in range(n)]
    edges = []
    for r in range(n):
        for c in range(n):
            for dr, dc in ((0, 1), (1, 0)):
                if r + dr < n and c + dc < n:
                    a, b = f"{r}{c}", f"{r + dr}{c + dc}"
                    for x, y in ((a, b), (b, a)):
                        edges.append(f'<edge id="E{x}_{y}" from="J{x}" to="J{y}" type="highway.residential" numLanes="1" speed="{speed}" priority="2"/>')
    return nodes, edges, [], ["--no-turnarounds.except-deadend", "true"]


def intersection(arm=400.0, speed=13.89):
    """One signalised crossing. Lane 0 serves through and right, lane 1 serves left."""
    ends = {"N": (0, arm), "E": (arm, 0), "S": (0, -arm), "W": (-arm, 0)}
    nodes = ['<node id="C" x="0" y="0" type="traffic_light"/>'] + [
        f'<node id="{k}" x="{x}" y="{y}" type="dead_end"/>' for k, (x, y) in ends.items()]
    edges, conns = [], []
    order = "NESW"
    for i, k in enumerate(order):
        edges.append(f'<edge id="{k}_in" from="{k}" to="C" type="highway.secondary" numLanes="2" speed="{speed}" priority="2"/>')
        edges.append(f'<edge id="{k}_out" from="C" to="{k}" type="highway.secondary" numLanes="2" speed="{speed}" priority="2"/>')
        # Arriving from k and driving on the right: right turn, through, left turn.
        right, through, left = order[(i - 1) % 4], order[(i + 2) % 4], order[(i + 1) % 4]
        conns += [f'<connection from="{k}_in" to="{right}_out" fromLane="0" toLane="0"/>',
                  f'<connection from="{k}_in" to="{through}_out" fromLane="0" toLane="0"/>',
                  f'<connection from="{k}_in" to="{left}_out" fromLane="1" toLane="1"/>']
    return nodes, edges, conns, ["--no-turnarounds", "true"]


def build(name, parts, out, netconvert):
    nodes, edges, conns, extra = parts
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        (tmp / "n.nod.xml").write_text(xml("nodes", nodes))
        (tmp / "n.edg.xml").write_text(xml("edges", edges))
        # METS-R ignores edges whose type names neither "highway" nor "driving".
        (tmp / "n.typ.xml").write_text(xml("types", ['<type id="highway.residential"/>', '<type id="highway.secondary"/>']))
        args = ["-t", str(tmp / "n.typ.xml"), "-n", str(tmp / "n.nod.xml"), "-e", str(tmp / "n.edg.xml")]
        if conns:
            (tmp / "n.con.xml").write_text(xml("connections", conns))
            args += ["-x", str(tmp / "n.con.xml")]
        target = tmp / "out.net.xml"
        subprocess.run([netconvert, *args, "--offset.disable-normalization", "true", *extra, "-o", str(target)], check=True)
        text = target.read_text(encoding="utf-8")
    text = re.sub(r"<!--.*?-->\s*", "", text, flags=re.S)  # Drop the build time and machine paths.
    text, count = re.subn(r'projParameter="[^"]*"', f'projParameter="{PROJ}"', text)
    if count != 1:
        raise RuntimeError("expected one location element")
    target = out / name / "facility" / "road" / f"{name}.net.xml"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8", newline="\n")
    print(name, len(text), "bytes", text.count("<edge "), "edges")


if __name__ == "__main__":
    here = Path(__file__).resolve().parent
    netconvert = sys.argv[1] if len(sys.argv) > 1 else "netconvert"
    build("Grid4x4", grid(), here, netconvert)
    build("Intersection", intersection(), here, netconvert)
