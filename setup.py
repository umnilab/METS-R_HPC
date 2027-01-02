"""Copy the small shared inputs from data/ and configs/ into built distributions.

The checkout keeps one copy of these files. ``metsr.resources`` reads them there,
or from the installed package.
"""

import json
from pathlib import Path
import shutil

from setuptools import find_packages, setup
from setuptools.command.build_py import build_py
from setuptools.command.sdist import sdist

ROOT = Path(__file__).resolve().parent
BUNDLED = (
    "data/Data.properties.Template",
    "data/log4j.properties",
    "data/NOTICE.md",
    "data/Empty/**/*",
    "data/Synthetic/*/**/*",
    "data/CARLA/Town05/facility/road/Town05.net.xml",
    "data/CARLA/Town05/facility/road/Town05.geojson",
    "configs/metsr_config/*.json",
    "configs/scenic_config/scenarios/traffic_template.scenic",
    "docker/docker-compose.yml",
    "docker/postgres/Dockerfile",
    "docker/postgres/create_table.sql",
    "utils/dashboard/tracr.css",
)


def drop_local_paths(folder):
    """Remove ``carla_dir``, the place of CARLA on one computer, from copied configurations."""
    for path in Path(folder).glob("*.json"):
        settings = json.loads(path.read_text(encoding="utf-8"))
        if settings.pop("carla_dir", None):
            path.unlink()  # setuptools may have linked the original here.
            path.write_text(json.dumps(settings, indent=2) + "\n", encoding="utf-8")


class SourceWithoutLocalPaths(sdist):
    def make_release_tree(self, base_dir, files):
        super().make_release_tree(base_dir, files)
        drop_local_paths(Path(base_dir, "configs", "metsr_config"))


class BuildWithInputs(build_py):
    def find_package_modules(self, package, package_dir):
        return [item for item in super().find_package_modules(package, package_dir)
                if not item[1].startswith("test_")]

    def run(self):
        super().run()
        if self.editable_mode:
            return
        for pattern in BUNDLED:
            sources = [path for path in ROOT.glob(pattern) if path.is_file()]
            if not sources:
                raise FileNotFoundError(f"Nothing to bundle for {pattern}")
            for source in sources:
                target = Path(self.build_lib, "metsr", source.relative_to(ROOT))
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, target)
        drop_local_paths(Path(self.build_lib, "metsr", "configs", "metsr_config"))


# Keep the runnable sources in demo/ and the Scenic runtime at the import
# path used by Scenic scenarios. Never discover local simulator runtimes.
setup(
    packages=find_packages("src", exclude=["metsr.tests*"]) + [
        "metsr.demo", "metsr.demo.autoware", "metsr.demo.scenic_dashboard",
        "metsr.demo.scenic_dashboard.support", "scenic_integration", "scenic_integration.stop_sign",
    ],
    package_dir={"": "src", "metsr.demo": "demo", "scenic_integration": "scenic_integration"},
    cmdclass={"build_py": BuildWithInputs, "sdist": SourceWithoutLocalPaths},
)
