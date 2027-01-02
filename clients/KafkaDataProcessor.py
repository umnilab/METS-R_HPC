"""Checkout alias of metsr.clients.KafkaDataProcessor. New code should import from metsr."""
import _metsr_checkout
from metsr.clients.KafkaDataProcessor import *  # noqa: F401,F403

_metsr_checkout.alias(__name__, "metsr.clients.KafkaDataProcessor")
