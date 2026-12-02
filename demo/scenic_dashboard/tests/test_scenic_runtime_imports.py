"""Exercise experiment startup without the Git-ignored legacy demo package."""
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest


class PortableRuntimeTests(unittest.TestCase):
    def test_worker_runs_without_local_demo_scripts(self):
        root = Path(__file__).resolve().parents[3]
        script = textwrap.dedent("""
            import importlib.abc
            import sys
            import unittest

            sys.path.insert(0, sys.argv[1])

            class NoLegacyDemos(importlib.abc.MetaPathFinder):
                def find_spec(self, fullname, path=None, target=None):
                    if fullname == "demo.tracr_demos" or fullname.startswith("demo.tracr_demos."):
                        raise ModuleNotFoundError(
                            f"No module named {fullname!r}: legacy demos are not shipped",
                            name=fullname,
                        )

            sys.meta_path.insert(0, NoLegacyDemos())
            from demo.scenic_dashboard.support import cosim_runtime, experiment_runner
            dashboard, observer = experiment_runner._runtime_types(cosim_runtime)
            assert issubclass(dashboard, cosim_runtime.ScenicDashboard)
            assert issubclass(observer, cosim_runtime.RunRuntime)

            # Reuse the full batch fixture: it mocks simulator services but still
            # executes run_batch's lazy imports, startup, trial, and cleanup.
            suite = unittest.defaultTestLoader.loadTestsFromName(
                "demo.scenic_dashboard.tests.test_scenic_runtime_features."
                "AutopilotTests.test_autopilot_batch_finishes_without_importing_pcla"
            )
            result = unittest.TextTestRunner(verbosity=2).run(suite)
            sys.exit(not result.wasSuccessful())
        """)
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                [sys.executable, "-c", script, str(root)],
                cwd=directory, capture_output=True, text=True, timeout=60,
            )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
