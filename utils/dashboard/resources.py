"""Read-only resource samples for CARLA capacity runs.

``auto`` samples the Windows host when called from WSL; ``local`` explicitly
samples this OS. For a remote CARLA server, run this sampler on that server's
desktop: a CARLA host address alone cannot provide its RAM/process counters.
GPU memory is whole-board usage, not CARLA's individual VRAM allocation.
Windows private memory is committed private bytes; Linux private memory is
resident private pages. RSS is the process working set/resident memory.
No optional Python packages, simulator connections, or settings changes occur.
"""

from __future__ import annotations

import base64
import csv
from datetime import datetime, timezone
import io
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess


_PROC_ROOT = Path("/proc")
_TIMEOUT_S = 5
_CARLA_NAME = re.compile(r"^Carla(?:UE4|UE5|Unreal)?(?:[-.]|$)", re.IGNORECASE)
_GPU_ARGUMENTS = [
    "--query-gpu=index,name,memory.total,memory.used,utilization.gpu",
    "--format=csv,noheader,nounits",
]
_WINDOWS_SCRIPT = r"""
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)
$sample = @{host=[Environment]::MachineName; ram=$null; carla_processes=@(); gpu_csv=@(); errors=@()}
try {
    $osInfo = Get-CimInstance Win32_OperatingSystem
    $sample.ram = @{total_mib=[double]$osInfo.TotalVisibleMemorySize/1024; available_mib=[double]$osInfo.FreePhysicalMemory/1024}
} catch { $sample.errors += 'Windows RAM: ' + $_.Exception.Message }
try {
    $sample.carla_processes = @(Get-Process | Where-Object { $_.ProcessName -match '^Carla(?:UE4|UE5|Unreal)?(?:[-.]|$)' } | ForEach-Object {
        @{pid=$_.Id; name=$_.ProcessName; rss_mib=$_.WorkingSet64/1MB; private_mib=$_.PrivateMemorySize64/1MB}
    })
} catch { $sample.errors += 'Windows CARLA processes: ' + $_.Exception.Message }
try {
    $gpuLines = @(& nvidia-smi --query-gpu=index,name,memory.total,memory.used,utilization.gpu --format=csv,noheader,nounits 2>&1)
    if ($LASTEXITCODE -ne 0) { throw ($gpuLines -join ' ') }
    $sample.gpu_csv = @($gpuLines | ForEach-Object { [string]$_ })
} catch { $sample.errors += 'Windows GPUs: ' + $_.Exception.Message }
$sample | ConvertTo-Json -Depth 5 -Compress
"""


def _is_wsl():
    if platform.system() != "Linux":
        return False
    if os.environ.get("WSL_INTEROP") or os.environ.get("WSL_DISTRO_NAME"):
        return True
    try:
        return "microsoft" in (_PROC_ROOT / "sys/kernel/osrelease").read_text().lower()
    except OSError:
        return False


def _run(arguments):
    try:
        result = subprocess.run(arguments, capture_output=True, text=True,
                                encoding="utf-8", errors="replace", timeout=_TIMEOUT_S,
                                check=False)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"{Path(arguments[0]).name} timed out after {_TIMEOUT_S} seconds") from None
    if result.returncode:
        detail = (result.stderr or result.stdout).strip()
        raise RuntimeError(f"exit {result.returncode}: {detail[:600]}")
    return result.stdout.lstrip("\ufeff")


def _number(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _gpus(csv_text, errors):
    result = []
    for row in csv.reader(io.StringIO(csv_text)):
        if not row:
            continue
        if len(row) != 5:
            errors.append("GPU query returned an unexpected CSV row: " + repr(row)[:200])
            continue
        try:
            index = int(row[0].strip())
        except ValueError:
            errors.append("GPU query returned an invalid device index: " + row[0][:80])
            continue
        result.append({
            "index": index, "name": row[1].strip(),
            "memory_total_mib": _number(row[2]),
            "memory_used_mib": _number(row[3]),
            "utilization_percent": _number(row[4]),
        })
        unavailable = [key for key, value in result[-1].items() if value is None]
        if unavailable:
            errors.append(f"GPU {index}: unavailable " + ", ".join(unavailable))
    return result


def _windows_sample(sample):
    executable = shutil.which("powershell.exe")
    if not executable and _is_wsl():
        candidate = Path("/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe")
        if candidate.is_file():
            executable = str(candidate)
    if not executable:
        raise RuntimeError("powershell.exe is unavailable; Windows host resources were not sampled")
    encoded = base64.b64encode(_WINDOWS_SCRIPT.encode("utf-16-le")).decode("ascii")
    data = json.loads(_run([executable, "-NoLogo", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded]))
    sample["host"] = data["host"]
    sample["ram"] = data["ram"]
    sample["carla_processes"] = data["carla_processes"]
    sample["errors"].extend(data["errors"])
    sample["gpus"] = _gpus("\n".join(data["gpu_csv"]), sample["errors"])


def _kib_fields(path):
    fields = {}
    for line in path.read_text().splitlines():
        key, separator, value = line.partition(":")
        if separator and value.strip().endswith("kB"):
            fields[key] = float(value.split()[0])
    return fields


def _linux_sample(sample):
    sample["host"] = platform.node()
    try:
        memory = _kib_fields(_PROC_ROOT / "meminfo")
        sample["ram"] = {"total_mib": memory["MemTotal"] / 1024,
                         "available_mib": memory["MemAvailable"] / 1024}
    except (OSError, KeyError, ValueError) as exc:
        sample["errors"].append("Local Linux RAM: " + str(exc))
    try:
        processes = list(_PROC_ROOT.iterdir())
    except OSError as exc:
        sample["errors"].append("Local Linux processes: " + str(exc))
        processes = []
    for process in processes:
        if not process.name.isdecimal():
            continue
        try:
            name = (process / "comm").read_text().strip()
            if not _CARLA_NAME.match(name):
                continue
            # /proc/comm truncates long names; use the executable argument when available.
            command = (process / "cmdline").read_bytes().split(b"\0", 1)[0]
            if command:
                name = Path(os.fsdecode(command)).name
            status = _kib_fields(process / "status")
        except (OSError, ValueError):
            continue  # Processes can exit or become unreadable between samples.
        private = None
        try:
            pages = _kib_fields(process / "smaps_rollup")
            private = sum(pages.get(key, 0) for key in ("Private_Clean", "Private_Dirty", "Private_Hugetlb")) / 1024
        except (OSError, ValueError) as exc:
            sample["errors"].append(f"CARLA PID {process.name} private memory unavailable: {exc}")
        sample["carla_processes"].append({
            "pid": int(process.name), "name": name,
            "rss_mib": status["VmRSS"] / 1024 if "VmRSS" in status else None,
            "private_mib": private,
        })
    try:
        sample["gpus"] = _gpus(_run(["nvidia-smi", *_GPU_ARGUMENTS]), sample["errors"])
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
        sample["errors"].append("Local GPUs: " + str(exc))


def sample_resources(scope="auto"):
    """Return JSON-safe OS/GPU counters; unavailable readings are null plus errors.

    ``scope`` is auto, local, windows, or none. Subprocess calls time out after
    five seconds. An unavailable Windows sample never falls back to WSL RAM.
    """
    if scope not in {"auto", "local", "windows", "none"}:
        raise ValueError("Resource scope must be auto, local, windows, or none")
    resolved = "windows" if scope == "auto" and _is_wsl() else "local" if scope == "auto" else scope
    sample = {"timestamp_utc": datetime.now(timezone.utc).isoformat(),
              "requested_scope": scope, "scope": resolved, "host": None,
              "ram": None, "carla_processes": [], "gpus": [], "errors": []}
    if resolved == "none":
        return sample
    try:
        if resolved == "windows" or platform.system() == "Windows":
            _windows_sample(sample)
        elif platform.system() == "Linux":
            _linux_sample(sample)
        else:
            sample["errors"].append("Local resource sampling supports Windows and Linux only")
    except (OSError, RuntimeError, subprocess.TimeoutExpired, ValueError, KeyError, TypeError) as exc:
        sample["errors"].append(f"{resolved} resource sampling: {exc}")
    sample["carla_processes"].sort(key=lambda process: process["pid"])
    return sample
