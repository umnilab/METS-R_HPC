"""Replace simulator imports without undoing unrelated lazy imports."""
from contextlib import contextmanager
import sys


@contextmanager
def override_modules(replacements):
    # patch.dict(sys.modules) restores the entire registry, including modules
    # lazily imported by real dashboard code. Matplotlib retains references to
    # those classes and then fails type checks when their modules are reloaded.
    missing = object()
    previous = {name: sys.modules.get(name, missing) for name in replacements}
    sys.modules.update(replacements)
    try:
        yield
    finally:
        for name, original in previous.items():
            if original is missing:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = original
