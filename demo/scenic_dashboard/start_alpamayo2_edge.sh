#!/usr/bin/env bash
# Run the server in the isolated NVIDIA environment from any working directory.
set -eu
here="$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
root="$(CDPATH= cd -- "$here/../.." && pwd -P)"
python="$root/.local/alpamayo2-edge/upstream/.venv/bin/python"
if [[ ! -x "$python" ]]; then
  echo "Set up the Alpamayo environment first. See $here/README.md#nvidia-alpamayo-2-edge" >&2
  exit 1
fi
export OMP_NUM_THREADS="${OMP_NUM_THREADS:-4}"
# Python's -I does not isolate the Linux dynamic loader. On WSL the locked
# wheel supplies its own CPU/OpenMP and CUDA runtime libraries. Keep the WSL
# driver available without injecting another environment's native libraries.
if [[ -r /proc/sys/kernel/osrelease && $(</proc/sys/kernel/osrelease) == *[Mm]icrosoft* &&
      -r /usr/lib/wsl/lib/libcuda.so.1 ]]; then
  unset LD_PRELOAD TORCH_USE_RTLD_GLOBAL
  export LD_LIBRARY_PATH=/usr/lib/wsl/lib
fi
# Ignore PYTHONHOME, PYTHONPATH and user packages inherited from PCLA/Conda.
# The NVIDIA source is installed in this venv by uv.
exec "$python" -I -u "$here/serve_alpamayo2_edge.py" "$@"
