"""Build the offline METS-R Vis bundle that ships with the Python package.

    python viewer/build.py [--work FOLDER]

It clones METSR_VIS at a pinned commit, applies ``runtime-maps.patch``, installs
the locked dependencies, runs the viewer's unit tests and builds. The result
replaces ``src/metsr/dashboard/static/viewer``. It needs Git and Node.js 20.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
TARGET = HERE.parent / "src" / "metsr" / "dashboard" / "static" / "viewer"
REPOSITORY = "https://github.com/umnilab/METSR_VIS.git"
COMMIT = "6df2d59ffb9b4fcc6ecf48dcbe8ffa0d3ddb13cb"
PATCH_NUMBER = 2
BUILD = f"{COMMIT[:7]}+maps.{PATCH_NUMBER}"


def run(*command, cwd, **options):
    program = shutil.which(command[0])
    if program is None:
        raise SystemExit(f"{command[0]} is not installed")
    print("$", *command, flush=True)
    return subprocess.run([program, *command[1:]], cwd=cwd, check=True, **options)


def licenses(source, stats):
    """Collect the licence of every npm package that webpack put into the bundle."""
    packages = sorted(set(re.findall(r"node_modules/((?:@[^/\"\\ ]+/)?[^/\"\\ @]+)/", stats)))
    parts = ["METS-R Vis is Copyright (c) UMNILAB and licensed under the Creative Commons Attribution 4.0\n"
             "International License (https://creativecommons.org/licenses/by/4.0/).\n"
             f"Source: {REPOSITORY[:-4]} at {COMMIT}, changed by viewer/runtime-maps.patch in METS-R_HPC.\n\n"
             "The bundle contains the packages below."]
    for name in packages:
        folder = source / "node_modules" / name
        if not (folder / "package.json").is_file():
            continue
        package = json.loads((folder / "package.json").read_text(encoding="utf-8"))
        text = next((path.read_text(encoding="utf-8", errors="replace").strip() for path in sorted(folder.iterdir())
                     if path.is_file() and re.match(r"(?i)(licen[cs]e|copying)", path.name)), "")
        parts.append(f"{name} {package.get('version')}: {package.get('license', 'see text')}\n\n{text}".strip())
    return ("\n\n" + "-" * 78 + "\n\n").join(parts) + "\n", packages


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--work", type=Path, help="keep the source and node_modules in this folder and reuse them next time")
    work = parser.parse_args().work or Path(tempfile.mkdtemp(prefix="metsr-vis-"))
    source = work / "METSR_VIS"
    fresh = not source.exists()
    if fresh:
        run("git", "clone", "--quiet", "--config", "core.autocrlf=false", REPOSITORY, str(source), cwd=HERE)
    run("git", "checkout", "--quiet", "--force", COMMIT, cwd=source)
    run("git", "clean", "-fdq", cwd=source)
    run("git", "apply", "--whitespace=nowarn", str(HERE / "runtime-maps.patch"), cwd=source)
    shutil.copyfile(HERE / "package-lock.json", source / "package-lock.json")
    if fresh:
        run("npm", "ci", "--ignore-scripts", "--no-audit", "--no-fund", "--loglevel=error", cwd=source)
    run("node", "--test", "tests", cwd=source)
    run("npx", "webpack", "--config", "./webpack.config.js", "--mode", "production", "--env", "offline",
        "--json=stats.json", cwd=source, env={**os.environ, "METSR_VIS_BUILD": BUILD})

    built = source / "dist-offline"
    shutil.copyfile(source / "offline" / "index.html", built / "index.html")
    shutil.copyfile(source / "dist" / "style.css", built / "style.css")
    text, packages = licenses(source, (source / "stats.json").read_text(encoding="utf-8"))
    if "mapbox-gl" in packages or b"pk.eyJ" in (built / "index.js").read_bytes():
        raise SystemExit("The offline bundle must not contain Mapbox GL or an access token")
    (built / "LICENSES.txt").write_text(text, encoding="utf-8", newline="\n")
    for extra in built.glob("*.LICENSE.txt"):
        extra.unlink()  # LICENSES.txt has the full texts.
    files = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted(built.iterdir())}
    (built / "build.json").write_text(json.dumps({
        "build": BUILD, "commit": COMMIT, "map_formats": [1], "trajectory_versions": [1, 3, 5, 6, 7, 8, 9],
        "files": files}, indent=2) + "\n", encoding="utf-8", newline="\n")
    if TARGET.exists():
        shutil.rmtree(TARGET)
    shutil.copytree(built, TARGET)
    print(f"Viewer {BUILD}: {len(files)} files, {len(packages)} packages in {TARGET}")


if __name__ == "__main__":
    main()
