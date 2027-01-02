"""Checkout alias of metsr.utils.dashboard.performance. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.dashboard.performance import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.dashboard.performance")
