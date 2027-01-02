"""Checkout alias of metsr.utils.dashboard.telemetry. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.dashboard.telemetry import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.dashboard.telemetry")
