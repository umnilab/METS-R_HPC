"""Dependency boundaries for the shared runtime responsibilities."""
from pathlib import Path
import subprocess
import sys
import unittest

class RuntimeImportTests(unittest.TestCase):
    def test_configuration_and_runtime_imports_need_no_optional_dependencies(self):
        script = """
import importlib.abc
import os
import sys

class NoOptionalImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if (fullname.split('.')[0] in {'numpy', 'shapely', 'scenic', 'carla', 'PCLA', 'PIL', 'demo'}
                or fullname == 'utils.dashboard' or fullname.startswith('utils.dashboard.')):
            raise AssertionError('Unexpected optional import: ' + fullname)

sys.meta_path.insert(0, NoOptionalImports())
before = os.getcwd()
from scenic_integration import config, reporting, safety, scenario, sensors, timing
assert config.resolve_test_parameters()['stop_sign']['enabled'] is True
assert callable(scenario.ScenarioRuntime)
assert os.getcwd() == before
"""
        result = subprocess.run(
            [sys.executable, "-c", script],
            cwd=Path(__file__).resolve().parents[3],
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
