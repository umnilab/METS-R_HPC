"""Checkout alias of metsr.utils.dashboard. New code should import from metsr."""
import _metsr_checkout  # noqa: F401
from metsr.utils import dashboard as _package

__all__ = _package.__all__


def __getattr__(name):
    return getattr(_package, name)


def __dir__():
    return dir(_package)
