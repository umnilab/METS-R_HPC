"""What an extension shows on a run's page: facts, pictures and choices.

The dashboard draws any panel without importing the extension behind it, so
CARLA or another optional program stays out of the general dashboard.
"""

from collections import deque
import io
import threading

from .errors import CommandRejectedError


class Picture:
    """The latest picture of a camera or another sensor.

    ``show`` replaces it from any thread and costs nothing more. The picture is
    encoded only for a browser that looks at it, on the browser's thread.
    """

    def __init__(self, name, label):
        self.name, self.label, self.version = name, label, 0
        self._pixels = self._encoded = None
        self._lock = threading.Lock()

    def show(self, pixels):
        """Take a height x width x 3 array of 8-bit RGB values that nobody changes afterwards."""
        with self._lock:
            self._pixels, self._encoded = pixels, None
            self.version += 1

    def clear(self):
        """Forget the picture, for example because its vehicle is gone."""
        with self._lock:
            self._pixels = self._encoded = None

    def jpeg(self):
        """Return the picture as a JPEG file, or None when there is none."""
        from PIL import Image
        with self._lock:
            pixels, encoded, version = self._pixels, self._encoded, self.version
        if encoded is None and pixels is not None:
            stream = io.BytesIO()
            Image.fromarray(pixels).save(stream, "JPEG", quality=80)
            encoded = stream.getvalue()
            with self._lock:
                if version == self.version:
                    self._encoded = encoded
        return encoded


class Choice:
    """A menu on the page. ``apply(value)`` runs on the clock's thread, between two ticks or during a pause."""

    def __init__(self, name, label, options, apply, value=None):
        self.name, self.label, self.options, self.apply, self.value = name, label, options, apply, value

    def values(self):
        """Return the options now. They can come from a function, for example the vehicles that exist."""
        return list(self.options() if callable(self.options) else self.options)


class Panel:
    """One panel. ``facts()`` returns ``(label, value)`` pairs and runs on the clock's thread while somebody looks."""

    def __init__(self, name, title, facts=None, pictures=(), choices=()):
        self.name, self.title, self._read = name, title, facts or (lambda: [])
        self.pictures, self.choices = list(pictures), list(choices)
        self.facts, self._wanted, self.problem = [], deque(), None

    # On the clock's thread
    # ---------------------

    @property
    def waiting(self):
        """True while a choice from the page has not been applied."""
        return bool(self._wanted)

    def work(self):
        """Apply what the page asked for."""
        while self._wanted:
            choice, value = self._wanted.popleft()
            try:
                choice.apply(value)
                choice.value, self.problem = value, None
            except Exception as exc:
                self.problem = f"{choice.label}: {exc}"

    def refresh(self):
        self.facts = [(str(label), value) for label, value in self._read()]

    # On web request threads
    # ----------------------

    def choose(self, name, value):
        """Ask for an option. The clock's thread applies it."""
        choice = next((item for item in self.choices if item.name == name), None)
        if choice is None:
            raise CommandRejectedError(f"{self.title} has no control named {name!r}.")
        if value not in choice.values():
            raise CommandRejectedError(f"{choice.label}: {value!r} is not available any more.")
        self._wanted.append((choice, value))

    def describe(self):
        return {"name": self.name, "title": self.title, "facts": self.facts, "problem": self.problem,
                "pictures": [{"name": item.name, "label": item.label, "version": item.version} for item in self.pictures if item.version],
                "choices": [{"name": item.name, "label": item.label, "options": item.values(), "value": item.value} for item in self.choices]}
