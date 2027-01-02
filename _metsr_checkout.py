"""Resolve the checkout's clients, models and utils imports to src/metsr.

An old import such as ``clients.METSRClient`` returns the same module object as
``metsr.clients.METSRClient``, so patches and class identity keep working.
docs/migration.md states how long these aliases stay.
"""

import importlib
from pathlib import Path
import sys

_SOURCE = str(Path(__file__).resolve().parent / "src")
if "metsr" not in sys.modules and _SOURCE not in sys.path:
    sys.path.insert(0, _SOURCE)  # Prefer this checkout to an installed wheel.


def alias(name, target):
    """Make the importing module name refer to the packaged module."""
    sys.modules[name] = importlib.import_module(target)
