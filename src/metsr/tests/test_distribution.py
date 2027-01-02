"""What the built wheel and source distribution contain. Build them first:

    python -m build
    METSR_DIST=dist python -m unittest metsr.tests.test_distribution
"""

import json
import os
from pathlib import Path
import re
import tarfile
import unittest
import zipfile

from metsr import resources

FOLDER = os.environ.get("METSR_DIST")
NEEDED = {
    "": ("datasets.json", "dashboard/static/index.html", "dashboard/static/app.js", "dashboard/static/viewer/index.js",
         "dashboard/static/app.css", "dashboard/static/logo.png", "dashboard/static/network.svg",
         "dashboard/static/viewer/LICENSES.txt", "dashboard/static/viewer/build.json", "utils/visualization/live_motion.js"),
    "data": ("Data.properties.Template", "log4j.properties", "NOTICE.md", "CARLA/Town05/facility/road/Town05.net.xml",
             "CARLA/Town05/facility/road/Town05.geojson", "Synthetic/Grid4x4/facility/road/Grid4x4.net.xml",
             "Synthetic/Intersection/facility/road/Intersection.net.xml"),
    "configs/metsr_config": ("run_interactive_Template.json", "run_cosim_CARLAT5.json",
                              "run_v2x_veins_Template.json", "run_cosim_CARLAT12_20hz.json"),
    "configs/scenic_config/scenarios": ("traffic_template.scenic",),
    "docker": ("docker-compose.yml", "postgres/Dockerfile", "postgres/create_table.sql"),
    "demo": ("cosim_example.py", "v2x_veins_example.py", "scenic_dashboard/index.html",
             "scenic_dashboard/support/agent_benchmarks.json", "autoware/ros_startup.py",
             "scenic_dashboard/examples/autoware_town01_lidar.json"),
    "utils/dashboard": ("tracr.css",),
}
FORBIDDEN_NAMES = re.compile(r"(^|/)(tests?|output|__pycache__|pretrained_weight|\.git\w*|\.env)(/|$)"
                             r"|\.(pyc|ipynb|pt|pth|onnx|safetensors|bin|zip|log|asn1?|snet)$")
SECRETS = re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY|\bpk\.eyJ|\bghp_\w{20}|\bAKIA[0-9A-Z]{16}|\bsk-[A-Za-z0-9_-]{24}|\bhf_\w{24}")
LOCAL_PATHS = re.compile(rb"(?<![A-Za-z])[A-Za-z]:(/|\\{1,2})[A-Za-z0-9_][^\s\"']*|/Users/\w+")
EXAMPLES = (b"C:/data", b"C:/maps")
LIMIT = 3_000_000


def _contents(path):
    """Yield ``(name, bytes)`` for each file, without the top folder of a source distribution."""
    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as archive:
            yield from ((name, archive.read(name)) for name in archive.namelist())
    else:
        with tarfile.open(path) as archive:
            for member in archive:
                if member.isfile():
                    yield member.name.split("/", 1)[1], archive.extractfile(member).read()


@unittest.skipUnless(FOLDER, "METSR_DIST does not name a folder with a built wheel and source distribution")
class DistributionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = Path(FOLDER)
        cls.paths = {"wheel": next(folder.glob("metsr-*.whl")), "source": next(folder.glob("metsr-*.tar.gz"))}
        cls.files = {kind: dict(_contents(path)) for kind, path in cls.paths.items()}

    def test_everything_needed_is_there(self):
        for files in self.files.values():
            self.assertIn("scenic_integration/stop_sign/__init__.py", files)
            self.assertFalse(any("/autoware/runtime/" in name or "/autoware/test_" in name
                                 or name.endswith("/test_installed_demos.py") for name in files))
        for folder, names in NEEDED.items():
            for name in names:
                inside = f"{folder}/{name}" if folder else name
                self.assertIn(f"metsr/{inside}", self.files["wheel"])
                self.assertIn(inside if folder else f"src/metsr/{inside}", self.files["source"])
        self.assertTrue(any(name.endswith("licenses/LICENSE") for name in self.files["wheel"]))
        self.assertTrue(any(name.endswith("licenses/data/NOTICE.md") for name in self.files["wheel"]))

    def test_run_configs_match_the_checkout(self):
        """An exported script can load its scenario from the wheel while the dashboard uses the checkout."""
        for path in resources.config_dir().glob("*.json"):
            settings = json.loads(path.read_text(encoding="utf-8"))
            for kind, files in self.files.items():
                with self.subTest(kind=kind, config=path.name):
                    prefix = "metsr/" if kind == "wheel" else ""
                    self.assertEqual(json.loads(files[f"{prefix}configs/metsr_config/{path.name}"]), settings)

    def test_nothing_private_or_generated_is_there(self):
        for kind, files in self.files.items():
            with self.subTest(kind):
                self.assertLess(self.paths[kind].stat().st_size, LIMIT)
                self.assertEqual([name for name in files if FORBIDDEN_NAMES.search(name)], [])
                self.assertEqual([name for name, data in files.items() if SECRETS.search(data)], [])
                paths = {(name, match.group()) for name, data in files.items() if not name.endswith((".png", ".js", ".shp", ".dbf"))
                         for match in LOCAL_PATHS.finditer(data) if not match.group().startswith(EXAMPLES)}
                self.assertEqual(paths, set())


if __name__ == "__main__":
    unittest.main()
