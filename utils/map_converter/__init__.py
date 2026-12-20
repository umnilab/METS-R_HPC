"""Offline, source-driven conversion to the single network read by METS-R."""

import math
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4
import xml.etree.ElementTree as ET

from .network import Network, validate

CARLA_ROOT = Path(__file__).resolve().parents[2] / "data/CARLA"


def paired_xodr(network):
    network = Path(network)
    stem = network.name.removesuffix(".net.xml")
    path = network.with_name(stem + ".xodr")
    if not path.exists() and stem == "Town10":
        return network.with_name("Town10HD.xodr")
    return path


def destination(source):
    stem = source.stem.removesuffix(".osm")
    if stem == "Town10HD" and source.suffix.lower() == ".xodr":
        stem = "Town10"
    return source.with_name(stem + ".net.xml")


def compiler(executable):
    if executable is None:
        local = Path(__file__).resolve().parents[2] / ".local/map-tools/sumo/bin"
        tool = local / ("netconvert.exe" if os.name == "nt" else "netconvert")
        executable = tool if tool.is_file() else "netconvert"
    binary = shutil.which(str(executable))
    if not binary:
        raise FileNotFoundError(f"Cannot locate netconvert: {executable}")
    env = os.environ.copy()
    home = Path(binary).resolve().parent.parent
    if (home / "data/typemap").is_dir():
        env["SUMO_HOME"] = str(home)
        if (home / "data/proj/proj.db").is_file():
            env["PROJ_DATA"] = str(home / "data/proj")
    return binary, env


def publish(candidate, output, force):
    # A sibling inherits the map directory's permissions on Windows.
    staging = output.with_name(f".{output.name}.{uuid4().hex}.tmp")
    try:
        with candidate.open("rb") as src, staging.open("xb") as dst:
            shutil.copyfileobj(src, dst)
        if force:
            staging.replace(output)
        elif os.name == "nt":
            staging.rename(output)
        else:
            os.link(staging, output)
    finally:
        staging.unlink(missing_ok=True)


def convert_map(source, output=None, *, netconvert=None, resolution=1.0, force=False, strict=False):
    """Compile from one source. Existing XML is never used as an input."""
    source = Path(source)
    if not source.is_file():
        raise FileNotFoundError(source)
    xodr = source.suffix.lower() == ".xodr"
    if not xodr and not source.name.lower().endswith((".osm", ".osm.xml")):
        raise ValueError("Expected an .xodr, .osm or .osm.xml source")
    output = Path(output) if output else destination(source)
    if not output.name.endswith(".net.xml") or output.resolve() == source.resolve():
        raise ValueError("Use a distinct .net.xml output")
    if output.exists() and not force:
        raise FileExistsError(f"{output} exists. Use --force to regenerate.")
    if not math.isfinite(resolution) or resolution <= 0:
        raise ValueError("Resolution must be positive and finite")
    binary, env = compiler(netconvert)
    report = dict(source=source.name, output=str(output))
    if xodr:
        from .opendrive import OpenDrive
        od = OpenDrive(source, resolution)
        flags = ["--opendrive-files", str(source), "--opendrive.import-all-lanes",
                 "--no-turnarounds.except-deadend", "--junctions.endpoint-shape",
                 "--opendrive.internal-shapes", "--opendrive.curve-resolution", "1",
                 "--geometry.max-segment-length", "0.5", "--opendrive.min-width", "0"]
    else:
        flags = ["--osm-files", str(source), "--osm.elevation", "--osm.lane-access",
                 "--osm.turn-lanes", "--geometry.min-dist", "0", "--precision", "6",
                 "--no-turnarounds", "--keep-edges.by-vclass", "passenger,bus,truck"]
    with TemporaryDirectory() as temp:
        temp = Path(temp)
        raw = temp / "topology.net.xml"
        candidate = temp / "converted.net.xml"

        def run(options):
            command = [binary, *flags, "--output.original-names", *options, "-o", str(raw)]
            r = subprocess.run(command, env=env, capture_output=True, text=True, errors="replace")
            if r.returncode:
                raise ValueError(f"netconvert failed for {source}: {r.stderr or r.stdout}")
            report["diagnostics"] = r.stderr.splitlines()
            return Network(ET.parse(raw).getroot())

        if xodr:
            net, expected, missing, added, pruned = od.compile(run, temp)
            metrics, changes, joins, physical, sampled = od.rebuild(net, expected, missing)
            report.update(metrics, restored_links=added, removed_links=pruned)
        else:
            from .osm import rebuild
            net = run([])
            metrics, changes, joins = rebuild(source, net)
            report.update(metrics)
        ET.ElementTree(net.root).write(candidate, encoding="utf-8", xml_declaration=True)
        del net
        checks = validate(candidate, changes, joins)
        if xodr:
            checks.update(od.validate(candidate, physical, sampled, joins, metrics["terminal_extensions"]))
        report["validation"] = checks
        review = ("omitted_sections", "unmatched_movements", "shared_movements", "inferred_paths",
                  "source_seams_m", "unresolved_ways", "crossings_without_foes")
        report["review"] = {k: len(report[k]) for k in review if report.get(k)}
        if strict and report["review"]:
            raise ValueError(f"Map requires review: {report['review']}")
        output.parent.mkdir(parents=True, exist_ok=True)
        publish(candidate, output, force)
    return report
