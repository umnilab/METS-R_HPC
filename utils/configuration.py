"""Checkout alias of metsr.utils.configuration. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.configuration import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.configuration")
