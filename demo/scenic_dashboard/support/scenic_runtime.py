"""Scenic export, CARLA sensor state, and METS-R connection helpers."""
from __future__ import annotations

import math
import os
from pathlib import Path
import time
import types
from typing import Any, Dict, Optional


def metsr_vis_map_for_town(town: str) -> int:
    text = str(town or "").strip().lower()
    if text.startswith("town"):
        digits = "".join(ch for ch in text if ch.isdigit())
        if digits:
            # The viewer's catalogue is sparse: Town10 and Town12 do not follow
            # the arithmetic used for Town01--Town07.
            return {1: 4, 2: 5, 3: 6, 4: 7, 5: 8, 6: 9, 7: 10,
                    10: 11, 12: 14}.get(int(digits), 12)
    return 12


def wsl_windows_host() -> Optional[str]:
    """Return the Windows host address when running under WSL NAT."""
    if os.name != "posix":
        return None
    try:
        release = Path("/proc/sys/kernel/osrelease").read_text(encoding="utf-8")
    except OSError:
        release = ""
    if "microsoft" not in release.lower() and "WSL_DISTRO_NAME" not in os.environ:
        return None

    try:
        route_lines = Path("/proc/net/route").read_text(encoding="utf-8").splitlines()
    except OSError:
        route_lines = []
    for line in route_lines[1:]:
        columns = line.split()
        if len(columns) < 4 or columns[1] != "00000000":
            continue
        try:
            gateway = int(columns[2], 16)
            flags = int(columns[3], 16)
        except ValueError:
            continue
        if flags & 0x2:
            address = ".".join(
                str((gateway >> (8 * index)) & 0xFF) for index in range(4)
            )
            if address != "0.0.0.0":
                return address

    try:
        resolv_lines = Path("/etc/resolv.conf").read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    for line in resolv_lines:
        columns = line.split()
        if len(columns) == 2 and columns[0] == "nameserver":
            return columns[1]
    return None


def first_float(*values: Any) -> Optional[float]:
    for value in values:
        if value is None or value == "":
            continue
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(parsed):
            return parsed
    return None


def patch_metsr_client_viz_compat(client: Any) -> None:
    if getattr(client, "_tracr_viz_compat_patched", False):
        return

    def wait_for_viz_stream_server(self: Any, host: str, server_port: int, startup_timeout: float = 3) -> None:
        from websockets.sync.client import connect

        connect_host = host if host not in ("", "0.0.0.0", "::") else "127.0.0.1"
        uri = f"ws://{connect_host}:{int(server_port)}"
        deadline = time.time() + max(0.1, float(startup_timeout or 0.1))
        last_error = None
        while time.time() <= deadline:
            try:
                try:
                    websocket = connect(uri, open_timeout=0.5)
                except TypeError:
                    websocket = connect(uri)
                with websocket:
                    return
            except Exception as exc:
                last_error = exc
                time.sleep(0.1)
        raise RuntimeError(f"METS-R Vis stream server did not become reachable at {uri}") from last_error

    client._wait_for_viz_stream_server = types.MethodType(wait_for_viz_stream_server, client)
    client._tracr_viz_compat_patched = True


class _CarlaSensorState:
    def __init__(self, vehicles: Dict[str, Any]):
        self.active_vehicles = vehicles
        self.display_vehicles: Dict[str, Any] = {}


def write_scenic_records(records: Dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        import pandas as pd
    except ImportError as exc:
        raise RuntimeError("pandas is required to export Scenic result records, matching run_test.py") from exc
    dataframe = pd.DataFrame({key: pd.Series(value) for key, value in records.items()})
    dataframe.to_csv(path, index=False)
