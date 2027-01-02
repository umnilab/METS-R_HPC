"""Checkout alias of metsr.utils.dashboard.fleet. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.dashboard.fleet import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.dashboard.fleet")
