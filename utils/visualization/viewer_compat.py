"""Checkout alias of metsr.utils.visualization.viewer_compat. New code should import from metsr."""
import _metsr_checkout
from metsr.utils.visualization.viewer_compat import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.utils.visualization.viewer_compat")
