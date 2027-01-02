"""Ports for the servers that this package starts."""

import atexit
import random
import socket
import threading
import time

from .errors import LaunchError

# Outgoing connections get their ports from 32768 up on Linux and from 49152 up on Windows and macOS. A server opens
# its port seconds after the choice, so choose one that no connection can take meanwhile.
_RANGE = range(20000, 29000)
_RESERVED_S = 300.0  # Longer than any server needs to start.
_random = random.Random()  # A script may seed the shared generator, and two copies of it must not choose alike.
_reserved, _lock = {}, threading.Lock()


def _check(port):
    """Raise OSError when a server has ``port``."""
    for address in ("127.0.0.1", "0.0.0.0"):  # Windows lets these two have separate servers.
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind((address, port))


def _reserve(port):
    """Keep other METS-R processes away from ``port`` until its server runs. Raise OSError when one was faster.

    The mark is the UDP port with the same number. It is not in the way of a server, which uses TCP, and the
    system removes it when this process ends for any reason.
    """
    mark = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        mark.bind(("127.0.0.1", port))
    except OSError:
        mark.close()
        raise
    _reserved[port] = mark, time.monotonic()


@atexit.register
def _release(older_than_s=0.0):
    for port, (mark, since) in list(_reserved.items()):
        if time.monotonic() - since >= older_than_s:
            mark.close()
            del _reserved[port]


def free_ports(count):
    """Return distinct free ports for servers that start now. No other process gets them meanwhile."""
    found = []
    with _lock:
        _release(older_than_s=_RESERVED_S)
        for port in _random.sample(_RANGE, len(_RANGE)):
            try:
                _reserve(port)
            except OSError:
                continue
            try:
                _check(port)
            except OSError:
                _reserved.pop(port)[0].close()
                continue
            found.append(port)
            if len(found) == count:
                return found
        for port in found:
            _reserved.pop(port)[0].close()
    raise LaunchError(f"Could not find {count} free ports from {_RANGE.start} to {_RANGE.stop - 1}")


def free_port(port=None):
    """Check a requested port, or pick a free one."""
    reason = None
    for _ in range(1 if port else 20):
        chosen = port or free_ports(1)[0]
        try:
            _check(chosen)
        except OSError as exc:
            reason = exc
            continue
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
            client.settimeout(0.3)  # Docker Desktop answers on ports that look free from here.
            if client.connect_ex(("127.0.0.1", chosen)) != 0:
                return chosen
    if port:
        raise LaunchError(f"Port {port} is already in use. Choose another port, or omit port= "
                          "to let METS-R pick one.") from reason
    raise LaunchError("Could not find a free port") from reason
