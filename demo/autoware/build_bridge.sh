#!/usr/bin/env bash
# Build the Jazzy bridge in a separate work directory, preserving both source trees.
set -euo pipefail
src=$(realpath "${1:?provide the zenoh_carla_bridge source directory}")
out=${2:?provide a new build directory}
here=$(dirname "$(realpath "$0")")
mkdir "$out"
cp -r "$src"/{Cargo.toml,Cargo.lock,src} "$out/"
cd "$out"
export CARLA_VERSION=0.9.16
git apply --check "$here/carla-lidar.patch"
git apply "$here/carla-lidar.patch"
# carla-sys 0.13.0 maps the ring count to the scan angle. Patch a private
# copy only. Cargo's shared registry cache and other projects stay untouched.
crate=$(cargo metadata --locked --format-version 1 --filter-platform x86_64-unknown-linux-gnu | python3 -c '
import json, os, sys
pkg, = [p for p in json.load(sys.stdin)["packages"]
        if p["name"] == "carla-sys" and p["version"] == "0.13.0"]
print(os.path.dirname(pkg["manifest_path"]))')
cp -r "$crate" carla-sys
python3 - <<'PY'
from pathlib import Path
path = Path("carla-sys/csrc/carla_rust/sensor/data/lidar_measurement.hpp")
text = path.read_text()
bad = "uint32_t GetChannelCount() const { return inner_->GetHorizontalAngle(); }"
if text.count(bad) != 1:
    raise SystemExit("Unexpected carla-sys lidar wrapper. Recheck the upstream version.")
path.write_text(text.replace(bad, bad.replace("GetHorizontalAngle", "GetChannelCount")))
PY
printf '\n[patch.crates-io]\ncarla-sys = { path = "carla-sys" }\n' >> Cargo.toml
cargo build --offline --release -j "${JOBS:-8}"
