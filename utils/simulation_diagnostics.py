"""Checkout alias of metsr.utils.simulation_diagnostics. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.simulation_diagnostics import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.simulation_diagnostics")
