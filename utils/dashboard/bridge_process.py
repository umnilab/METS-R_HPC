"""Checkout alias of metsr.utils.dashboard.bridge_process. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.dashboard.bridge_process import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.dashboard.bridge_process")
