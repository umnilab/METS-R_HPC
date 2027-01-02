"""Videos have one picture per tick, whatever the camera delivered. Needs ffmpeg."""

import csv
import subprocess
import sys
import time
import unittest
from unittest import mock

import numpy as np

from metsr.errors import MissingDependencyError, RecordingError
from metsr.tests.fake_modules import fake_modules
from metsr.tests.test_simulation import FakeCase
from metsr.video import Video, find_ffmpeg

try:
    FFMPEG = find_ffmpeg()
except MissingDependencyError:
    FFMPEG = None


@unittest.skipUnless(FFMPEG, "needs ffmpeg on PATH, METSR_FFMPEG or the imageio-ffmpeg package")
class VideoTest(FakeCase):
    def film(self, *ticks, size=(48, 64)):
        video = Video(self.folder / "clip.mp4", 0.1)
        for tick in ticks:
            video.add(np.full((*size, 3), 10 * tick, np.uint8), tick, tick / 10, 1000 + tick)
        video.close()
        with open(self.folder / "clip.csv", newline="", encoding="utf-8") as stream:
            return list(csv.DictReader(stream))

    def pixels(self):
        raw = subprocess.run([FFMPEG, "-v", "error", "-i", str(self.folder / "clip.mp4"), "-f", "rawvideo", "-pix_fmt", "gray", "-"], capture_output=True, check=True).stdout
        return [round(float(frame.mean())) for frame in np.frombuffer(raw, np.uint8).reshape(-1, 48, 64)]

    def test_one_picture_per_tick(self):
        rows = self.film(5, 6, 7)
        self.assertEqual([(row["frame"], row["tick"], row["time_s"], row["source_frame"]) for row in rows],
                         [("0", "5", "0.5", "1005"), ("1", "6", "0.6", "1006"), ("2", "7", "0.7", "1007")])
        for shown, wanted in zip(self.pixels(), (50, 60, 70), strict=True):
            self.assertAlmostEqual(shown, wanted, delta=4)

    def test_a_gap_repeats_the_last_picture(self):
        """The camera moved to another vehicle, or no vehicle was there."""
        rows = self.film(1, 2, 6)
        self.assertEqual([(row["tick"], row["source_frame"]) for row in rows], [("1", "1001"), ("2", "1002"), ("3", "1002"), ("4", "1002"), ("5", "1002"), ("6", "1006")])
        for shown, wanted in zip(self.pixels(), (10, 20, 20, 20, 20, 60), strict=True):
            self.assertAlmostEqual(shown, wanted, delta=4)

    def test_the_files_survive_the_end_of_the_process(self):
        """CARLA's library ends Python at once when its server goes away."""
        code = ("import os, sys, numpy as np; from metsr.video import Video; video = Video(sys.argv[1], 0.1)\n"
                "for tick in range(1, 31): video.add(np.zeros((48, 64, 3), np.uint8), tick, tick / 10, tick)\nos._exit(3)")
        program = subprocess.Popen([sys.executable, "-c", code, str(self.folder / "clip.mp4")], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        text, _ = program.communicate(timeout=60)  # Also waits for ffmpeg, which shares the output.
        self.assertEqual(program.returncode, 3, text)
        self.assertEqual(len((self.folder / "clip.csv").read_text(encoding="utf-8").splitlines()), 1 + 30)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            shown = subprocess.run([FFMPEG, "-i", str(self.folder / "clip.mp4"), "-f", "null", "-"], capture_output=True, text=True)
            if shown.returncode == 0:
                break
            time.sleep(0.1)
        self.assertRegex(shown.stderr, r"frame= *30 ")

    def test_the_picture_size_is_fixed(self):
        video = Video(self.folder / "clip.mp4", 0.1)
        video.add(np.zeros((48, 64, 3), np.uint8), 1, 0.1, 1)
        with self.assertRaisesRegex(RecordingError, r"shape \(40, 64, 3\) instead of \(48, 64, 3\)"):
            video.add(np.zeros((40, 64, 3), np.uint8), 2, 0.2, 2)
        video.close()


class MissingTest(unittest.TestCase):
    def test_the_error_names_the_ways_to_install_it(self):
        with mock.patch.dict("os.environ", {"METSR_FFMPEG": "", "PATH": ""}), fake_modules(imageio_ffmpeg=None), \
                self.assertRaisesRegex(MissingDependencyError, "METSR_FFMPEG|imageio-ffmpeg"):
            find_ffmpeg()


class InstallationTest(unittest.TestCase):
    def test_the_check_names_what_a_co_simulation_needs(self):
        from metsr.installation import check_installation
        with mock.patch("metsr.installation.find_spec", side_effect=lambda name: None if name == "carla" else object()), \
                mock.patch("metsr.installation.find_ffmpeg", side_effect=MissingDependencyError("none")):
            report = check_installation()
        self.assertEqual({name for name, feature in report["features"].items() if not feature["ready"]}, {"carla"})
        self.assertRegex(report["features"]["carla"]["hint"], r"\[carla\].*, then: pip install carla==<version of your CARLA server>")
        self.assertEqual(report["programs"]["ffmpeg"]["status"], "not found")
        with mock.patch("metsr.installation.find_ffmpeg", return_value="/opt/ffmpeg"):
            self.assertEqual(check_installation()["programs"]["ffmpeg"], {"path": "/opt/ffmpeg", "status": "found", "purpose": "Records the cameras of a co-simulation"})
