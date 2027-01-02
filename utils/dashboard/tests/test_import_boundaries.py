"""A second dashboard consumer must not load demo orchestration or simulators."""

import ast
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import textwrap
from types import SimpleNamespace
import unittest


PACKAGE = Path(__file__).resolve().parents[1]
REPO_ROOT = PACKAGE.parents[1]
SOURCES = REPO_ROOT / "src/metsr/utils/dashboard"
PUBLIC_API = (
    "NetworkMetricsSampler", "PanelVisibility", "RunPerformance", "RunVideoRecorder",
    "StartupTimings", "V2XCollector", "sample_resources", "render_with_records",
    "query_network_records", "ego_telemetry", "write_dashboard", "serve_dashboard",
)


class DashboardImportBoundaryTests(unittest.TestCase):
    def test_shared_code_has_no_reverse_dependency_on_demos(self):
        violations = []
        self.assertGreater(len(list(SOURCES.glob("*.py"))), 10)
        for path in SOURCES.glob("*.py"):
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                names = []
                if isinstance(node, ast.Import):
                    names = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and node.module:
                    names = [node.module]
                elif isinstance(node, ast.Call) and node.args:
                    function = node.func
                    name = (function.id if isinstance(function, ast.Name) else
                            function.attr if isinstance(function, ast.Attribute) else "")
                    if name in {"__import__", "import_module"}:
                        argument = node.args[0]
                        if isinstance(argument, ast.Constant) and isinstance(argument.value, str):
                            names = [argument.value]
                for name in names:
                    if name.split(".", 1)[0] in {"demo", "tutorials"}:
                        violations.append(f"{path.name}:{node.lineno}: {name}")
        self.assertEqual(violations, [], "Shared dashboard code must not import its consumers")

    def test_public_api_imports_without_demos_or_optional_runtime_packages(self):
        code = textwrap.dedent("""
            import importlib
            import importlib.abc
            import json
            import os
            from pathlib import Path
            import sys
            from unittest.mock import patch

            root, public_names = Path(sys.argv[1]), json.loads(sys.argv[2])
            sys.path.insert(0, str(root))
            before = Path.cwd()
            forbidden = {'demo', 'tutorials', 'carla', 'scenic', 'PCLA', 'pcla',
                         'numpy', 'torch', 'cv2', 'PIL', 'pyinstrument', 'websockets'}
            attempts = []

            class BlockRuntimeImports(importlib.abc.MetaPathFinder):
                def find_spec(self, fullname, path=None, target=None):
                    if fullname.split('.', 1)[0] in forbidden:
                        attempts.append(fullname)
                        raise ImportError('Unexpected dashboard import: ' + fullname)
                    return None

            sys.meta_path.insert(0, BlockRuntimeImports())
            with patch('os.chdir', side_effect=AssertionError('Import changed cwd')), \\
                 patch('subprocess.Popen', side_effect=AssertionError('Import started a process')):
                package = importlib.import_module('utils.dashboard')
                for path in sorted((root / 'utils' / 'dashboard').glob('*.py')):
                    if path.stem != '__init__':
                        importlib.import_module('utils.dashboard.' + path.stem)
                # Import submodules first: a lazy public export must still be a
                # callable, even when its implementation was already imported.
                for name in public_names:
                    value = getattr(package, name)
                    assert callable(value), (name, type(value))
                    assert value.__module__.startswith('metsr.utils.dashboard.'), name
                assert set(public_names).issubset(set(package.__all__))
            assert not attempts, attempts
            assert not any(name.split('.', 1)[0] in forbidden for name in sys.modules)
            assert Path.cwd() == before
            print('Independent dashboard imports passed')
        """)
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                [sys.executable, "-I", "-c", code, str(REPO_ROOT), json.dumps(PUBLIC_API)],
                cwd=directory, capture_output=True, text=True, timeout=20,
            )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_independent_consumer_combines_metrics_telemetry_and_offline_report(self):
        from utils.dashboard import NetworkMetricsSampler, RunPerformance, ego_telemetry, write_dashboard

        class CounterClient:
            arrivals = 7

            def query_zone(self, id=None):
                if id is None:
                    return {"zoneIds": [1]}
                return {"data": [{"zoneId": 1, "arrivedPrivateEV": self.arrivals,
                                  "arrivedPrivateGV": 0}]}

        client = CounterClient()
        sampler = NetworkMetricsSampler(smoothing_window_s=2.0)
        sampler.sample(client, 0.0, network_snapshot={"vehicles": {(True, "a"): 4.0}})
        client.arrivals = 10
        row = sampler.sample(client, 1.0, network_snapshot={"vehicles": {(True, "b"): 6.0}})
        self.assertEqual(row["arrived_vehicles"], 3)
        self.assertEqual(row["departed_vehicles"], 1)
        self.assertEqual(row["mean_speed_mps"], 6.0)

        clock = iter((100.0, 102.5))
        performance = RunPerformance(clock=lambda: next(clock))
        performance.start()
        performance.stop()
        summary = performance.summary(5.0)
        self.assertEqual(summary["simulation_real_time_factor"], 2.0)
        actor = SimpleNamespace(get_control=lambda: SimpleNamespace(throttle=0.4, brake=0.0, steer=-0.2))
        controls = ego_telemetry(actor)
        self.assertEqual(controls["applied_throttle"], 0.4)

        payload = {
            "title": "Independent fleet report",
            "eyebrow": "Fleet experiment",
            "metric_cards": [{"key": "mean_speed_mps", "label": "Mean speed", "unit": "m/s"}],
            "scenarios": [{"id": "custom", "metrics": {**row, **summary}, "telemetry": controls}],
        }
        with tempfile.TemporaryDirectory() as directory:
            path = write_dashboard(payload, directory, filename="fleet.html")
            html = path.read_text(encoding="utf-8")
        match = re.search(r'<script id="payload" type="application/json">(.*?)</script>', html, re.DOTALL)
        self.assertIsNotNone(match)
        saved = json.loads(match.group(1))
        self.assertEqual(saved["title"], payload["title"])
        self.assertEqual(saved["scenarios"][0]["metrics"]["arrived_vehicles"], 3)
        self.assertEqual(saved["scenarios"][0]["telemetry"], controls)

    def test_registry_metadata_has_no_implicit_demo_agent_policy(self):
        from utils.dashboard.registry import agent_catalog, unavailable_assets

        registry = {
            "custom": {"policy": {"agent": "policy.py", "config": "settings.py"}},
            "Autoware": {"ros": {"agent": "policy.py", "config": "settings.py"}},
        }
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "agents.json").write_text(json.dumps(registry), encoding="utf-8")
            for filename in ("policy.py", "settings.py"):
                (root / filename).write_text(
                    "raise AssertionError('Registry discovery executed application code')\n",
                    encoding="utf-8",
                )
            all_agents = agent_catalog(root)
            self.assertEqual(set(all_agents), {"custom_policy", "Autoware_ros"})
            self.assertEqual(unavailable_assets(root, all_agents["custom_policy"]), "")
            selected = agent_catalog(root, excluded_families=("autoware",))
            self.assertEqual(set(selected), {"custom_policy"})
            self.assertEqual(selected["custom_policy"], all_agents["custom_policy"])


if __name__ == "__main__":
    unittest.main()
