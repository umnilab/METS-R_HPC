"""Checkout alias of metsr.clients.VeinsClient. New code should import from metsr."""
import _metsr_checkout
from metsr.clients.VeinsClient import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.clients.VeinsClient")
