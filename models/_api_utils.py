"""Checkout alias of metsr.models._api_utils. New code should import from metsr."""
import _metsr_checkout
from metsr.models._api_utils import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.models._api_utils")
