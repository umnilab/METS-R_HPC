"""Checkout alias of metsr.utils.dashboard.security. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.dashboard.security import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.dashboard.security")
