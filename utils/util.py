"""Checkout alias of metsr.utils.util. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.util import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.util")
