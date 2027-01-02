"""Stand-ins for packages that a test does not need for real."""
import sys
from contextlib import contextmanager


@contextmanager
def fake_modules(**fakes):
    """Put modules in place of others. None makes the import fail. "a__b" stands for "a.b".

    ``mock.patch.dict(sys.modules)`` would also forget every module that was imported in the meantime. Loading
    ``pyexpat`` a second time ends Python 3.10.
    """
    fakes = {name.replace("__", "."): module for name, module in fakes.items()}
    missing = object()
    originals = {name: sys.modules.get(name, missing) for name in fakes}
    sys.modules.update(fakes)
    try:
        yield
    finally:
        for name, original in originals.items():
            if original is missing:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = original
