"""Checkout alias of metsr.models.AnomalyDetector. New code should import from metsr."""
import _metsr_checkout
from metsr.models.AnomalyDetector import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.models.AnomalyDetector")
