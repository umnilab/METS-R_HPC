"""Checkout alias of metsr.utils.carla_util. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.carla_util import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.carla_util")
