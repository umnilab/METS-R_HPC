"""Checkout alias of metsr.utils.visualization.registry. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.visualization.registry import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.visualization.registry")
