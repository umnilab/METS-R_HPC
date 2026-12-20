"""Translate XODR or OSM into the canonical METS-R .net.xml file."""

import argparse
import json
from pathlib import Path
import xml.etree.ElementTree as ET

from . import CARLA_ROOT, convert_map, destination


def main():
    parser = argparse.ArgumentParser(prog="python -m utils.map_converter", description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("source", nargs="?", type=Path, help=".xodr, .osm or .osm.xml")
    group.add_argument("--all-carla", action="store_true", help="convert every bundled CARLA map")
    parser.add_argument("-o", "--output", type=Path, help="alternative .net.xml path for a single map")
    parser.add_argument("--netconvert", help="SUMO topology compiler 1.20+")
    parser.add_argument("--resolution", type=float, default=1.0, help="maximum XODR station spacing in metres")
    parser.add_argument("--force", action="store_true", help="replace existing networks after validation")
    parser.add_argument("--strict", action="store_true", help="require no geometric review items")
    parser.add_argument("--verbose", action="store_true", help="include diagnostics and review IDs in stdout JSON")
    args = parser.parse_args()
    if args.all_carla and args.output:
        parser.error("--output requires a single source")
    sources = sorted(CARLA_ROOT.glob("*/facility/road/*.xodr")) if args.all_carla else [args.source]
    if not sources or len({destination(p) for p in sources}) != len(sources):
        parser.error("No input maps or ambiguous destination names")
    for path in sources:
        try:
            report = convert_map(path, args.output, netconvert=args.netconvert, resolution=args.resolution,
                                 strict=args.strict, force=args.force)
        except (ValueError, OSError, ImportError, RuntimeError, ET.ParseError) as exc:
            parser.error(f"{path}: {exc}")
        if not args.verbose:
            report = {k: v for k, v in report.items() if not isinstance(v, (list, dict)) or k in ("validation", "review")}
        print(json.dumps(report, allow_nan=False), flush=True)


if __name__ == "__main__":
    main()
