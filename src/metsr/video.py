"""H.264 videos whose frames lie on the simulation clock."""

import csv
import os
from pathlib import Path
import shutil
import subprocess

from .errors import MissingDependencyError, RecordingError


def find_ffmpeg():
    """Return the ffmpeg program: METSR_FFMPEG, the one on the path, or the one of imageio-ffmpeg."""
    program = os.environ.get("METSR_FFMPEG") or shutil.which("ffmpeg")
    if program:
        return program
    try:
        from imageio_ffmpeg import get_ffmpeg_exe
        return get_ffmpeg_exe()
    except (ImportError, RuntimeError):
        raise MissingDependencyError("Videos need the ffmpeg program. Run: pip install imageio-ffmpeg. Or set METSR_FFMPEG to your ffmpeg") from None


class Video:
    """One camera with one frame per tick. ``<name>.csv`` lists the tick and the source of each frame.

    The last picture fills a gap, so frame ``n`` always belongs to ``start_s + n * step_s``.
    ffmpeg runs beside Python and completes the file when its input ends, so
    the video survives if a co-simulator takes the Python process down.
    """

    def __init__(self, path, step_s):
        self.path, self.step_s, self.frames, self.start_s = Path(path), step_s, 0, None
        self._program, self._process, self._last, self._source, self._start = find_ffmpeg(), None, None, None, None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._table = open(self.path.with_suffix(".csv"), "w", newline="", encoding="utf-8")
        self._rows = csv.writer(self._table)
        self._rows.writerow(["frame", "tick", "time_s", "source_frame"])

    def add(self, pixels, tick, time_s, source=None):
        """Append a height x width x 3 array of 8-bit RGB values that was taken at ``tick``."""
        if self._process is None:
            height, width = pixels.shape[:2]
            self._last, self.start_s, self._start = pixels, time_s, tick
            self._process = subprocess.Popen(
                [self._program, "-loglevel", "error", "-y", "-f", "rawvideo", "-pix_fmt", "rgb24", "-s", f"{width}x{height}",
                 "-r", f"{1 / self.step_s:.6f}", "-i", "-", "-an", "-c:v", "libx264", "-preset", "veryfast", "-pix_fmt", "yuv420p",
                 "-vf", "pad=ceil(iw/2)*2:ceil(ih/2)*2", "-movflags", "+faststart", str(self.path)],
                stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        if pixels.shape != self._last.shape:
            raise RecordingError(f"{self.path.name}: a frame has the shape {pixels.shape} instead of {self._last.shape}")
        while self._start + self.frames < tick:
            self._write()
        self._last, self._source = pixels, source
        self._write()

    def _write(self):
        try:
            self._process.stdin.write(self._last.tobytes())
        except OSError as exc:
            raise RecordingError(f"{self.path.name}: {self._message() or exc}") from exc
        self._rows.writerow([self.frames, self._start + self.frames, round(self.start_s + self.frames * self.step_s, 6), self._source])
        self._table.flush()  # A co-simulator can end the process without warning.
        self.frames += 1

    def _message(self):
        return self._process.stderr.read().decode(errors="replace").strip() if self._process.poll() is not None else ""

    def close(self):
        """Complete the file."""
        self._table.close()
        if self._process is None:
            return
        try:
            self._process.stdin.close()
        except OSError:
            pass  # ffmpeg is gone, and its message says why.
        message = self._process.stderr.read().decode(errors="replace").strip()
        self._process.stderr.close()
        if self._process.wait(timeout=60):
            raise RecordingError(f"{self.path.name} is incomplete: {message}")
