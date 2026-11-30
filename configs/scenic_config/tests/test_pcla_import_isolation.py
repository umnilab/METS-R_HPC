"""Exercise the repository/agent utils collision with actual imported packages."""
import importlib
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest

from scenic_integration import controllers


def utils_modules():
    return {name: module for name, module in sys.modules.copy().items()
            if name == "utils" or name.startswith("utils.")}


def remove_utils():
    for name in utils_modules():
        sys.modules.pop(name, None)


class PCLAImportIsolationTests(unittest.TestCase):
    def setUp(self):
        self.original_path = list(sys.path)
        self.original_utils = utils_modules()
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.addCleanup(self.restore_imports)
        self.root = Path(temporary.name)
        repository = self.root / "repository"
        self.write(repository / "utils" / "visualization.py",
                   "def dashboard_image():\n    return 'repository visualization'\n")
        self.write(repository / "utils" / "dashboard_only.py", "OWNER = 'repository'\n")
        remove_utils()
        # The repository's utils is a namespace package without __init__.py.
        # Preload it from its real temporary path, without unrelated installed
        # packages influencing this deliberately small reproduction.
        try:
            sys.path[:] = [str(repository)]
            self.repository_utils = importlib.import_module("utils")
            self.repository_visualization = importlib.import_module("utils.visualization")
            self.repository_dashboard = importlib.import_module("utils.dashboard_only")
        finally:
            sys.path[:] = self.original_path
        self.saved_utils = utils_modules()
        self.agent_roots = {}
        for name in ("agent_a", "agent_b"):
            agent = self.root / name
            self.write(agent / "utils" / "__init__.py",
                       "from .visualization import visualize_obs\n")
            self.write(agent / "utils" / "visualization.py",
                       f"OWNER = {name!r}\ndef visualize_obs(value):\n    return OWNER + ':' + value\n")
            self.write(agent / "utils" / "agent_only.py", f"OWNER = {name!r}\n")
            self.agent_roots[name] = agent
        self.calls = []

    @staticmethod
    def write(path, source):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")

    def restore_imports(self):
        remove_utils()
        sys.modules.update(self.original_utils)
        sys.path[:] = self.original_path
        importlib.invalidate_caches()

    def constructor(self, *, fail=None):
        def load(agent_type, actor, route, client):
            self.calls.append((agent_type, actor, route, client))
            previous_path = list(sys.path)
            try:
                sys.path.insert(0, str(self.agent_roots[agent_type]))
                # Match the actual PCLA loader: it evicts only the utils parent,
                # leaving any caller's cached utils.visualization in place.
                sys.modules.pop("utils", None)
                package = importlib.import_module("utils")
                helper = importlib.import_module("utils.agent_only")
                if fail is not None:
                    raise fail
                return SimpleNamespace(render=package.visualize_obs, helper=helper)
            finally:
                sys.path[:] = previous_path
        return load

    def assert_repository_restored(self):
        actual = utils_modules()
        self.assertEqual(set(actual), set(self.saved_utils))
        for name, module in self.saved_utils.items():
            self.assertIs(actual[name], module, name)
        self.assertIs(self.repository_utils.visualization, self.repository_visualization)
        self.assertEqual(self.repository_utils.visualization.dashboard_image(), "repository visualization")
        self.assertIs(importlib.import_module("utils.dashboard_only"), self.repository_dashboard)
        self.assertEqual(sys.path, self.original_path)

    def test_constructor_imports_agent_visualization_and_keeps_bound_callable_after_restore(self):
        actor, client = object(), object()
        route = self.root / "route.xml"
        policy = controllers._construct_pcla(self.constructor(), "agent_a", actor, route, client)
        self.assertEqual(self.calls, [("agent_a", actor, str(route), client)])
        self.assert_repository_restored()
        # Top-level imported agent callables retain their own module globals
        # after the dashboard's utils namespace has been reinstated.
        self.assertEqual(policy.render("camera frame"), "agent_a:camera frame")
        self.assertEqual(policy.helper.OWNER, "agent_a")
        self.assertNotIn("utils.agent_only", sys.modules)

    def test_repeated_agent_construction_does_not_reuse_another_agents_visualization(self):
        constructor = self.constructor()
        policies = []
        for name in ("agent_a", "agent_b", "agent_a"):
            policy = controllers._construct_pcla(constructor, name, object(), "route.xml", object())
            policies.append(policy)
            self.assertEqual(policy.render("frame"), name + ":frame")
            self.assertEqual(policy.helper.OWNER, name)
            self.assert_repository_restored()
        self.assertIsNot(policies[0].render, policies[2].render)
        self.assertEqual(policies[0].render("later"), "agent_a:later")
        self.assertEqual(policies[1].render("later"), "agent_b:later")

    def test_constructor_failure_preserves_original_error_and_restores_complete_caller_namespace(self):
        failure = RuntimeError("agent weights failed after importing its visualization")
        with self.assertRaises(RuntimeError) as raised:
            controllers._construct_pcla(self.constructor(fail=failure), "agent_b", object(), "route.xml", object())
        self.assertIs(raised.exception, failure)
        self.assert_repository_restored()
        self.assertNotIn("utils.agent_only", sys.modules)
        recovered = controllers._construct_pcla(self.constructor(), "agent_a", object(), "route.xml", object())
        self.assertEqual(recovered.render("recovered"), "agent_a:recovered")
        self.assert_repository_restored()


if __name__ == "__main__":
    unittest.main()
