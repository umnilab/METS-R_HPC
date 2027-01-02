"""Locate bundled inputs in a source checkout or an installed package."""

import os
from pathlib import Path

_PACKAGE = Path(__file__).resolve().parent


def checkout_root():
    """Return the source tree containing this package, or None for an installed wheel."""
    if _PACKAGE.parent.name != "src":
        return None
    root = _PACKAGE.parents[1]
    marker = root / "data" / "Data.properties.Template"
    return root if marker.is_file() and (root / "configs" / "metsr_config").is_dir() else None


def bundle_root():
    """Read-only inputs shared by the checkout and installed package."""
    return checkout_root() or _PACKAGE


def data_root():
    """Directory with the property template and the small bundled inputs."""
    return bundle_root() / "data"


def config_dir():
    """Directory with the bundled run configurations."""
    return bundle_root() / "configs" / "metsr_config"


def user_dir():
    """Per-user folder for downloaded datasets and registered maps (METSR_HOME)."""
    configured = os.environ.get("METSR_HOME")
    return Path(configured).expanduser() if configured else Path.home() / ".metsr"


def paired_xodr(network):
    """Find the OpenDRIVE sibling of a SUMO network, including Town10HD."""
    network = Path(network)
    stem = network.name.removesuffix(".net.xml")
    path = network.with_name(stem + ".xodr")
    if not path.exists() and stem == "Town10":
        return network.with_name("Town10HD.xodr")
    return path
