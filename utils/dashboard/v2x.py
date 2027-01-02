"""Checkout alias of metsr.utils.dashboard.v2x. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.dashboard.v2x import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.dashboard.v2x")
