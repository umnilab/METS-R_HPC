"""Checkout alias of metsr.models.query_APIs.query_zones. New code should import from metsr."""
import _metsr_checkout
from metsr.models.query_APIs.query_zones import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.models.query_APIs.query_zones")
