#!/usr/bin/env bash
# Run the server in the isolated NVIDIA environment from any working directory.
set -eu
here="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
python="$here/../../.local/alpamayo2-edge/upstream/.venv/bin/python"
if [[ ! -x "$python" ]]; then
  echo "Set up the Alpamayo environment first. See $here/README.md#nvidia-alpamayo-2-edge" >&2
  exit 1
fi
export OMP_NUM_THREADS="${OMP_NUM_THREADS:-4}"
# Ignore PYTHONHOME, PYTHONPATH and user packages inherited from PCLA/Conda.
# The NVIDIA source is installed in this venv by uv.
exec "$python" -I -u "$here/serve_alpamayo2_edge.py" "$@"
