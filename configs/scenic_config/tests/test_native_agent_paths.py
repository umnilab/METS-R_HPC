"""Native MindDrive/Orion setup resolves checkout paths before model loading."""

from contextlib import ExitStack
import importlib
import json
import os
from pathlib import Path
import sys
import tempfile
import textwrap
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

from scenic_integration import controllers


class NativeAgentAssetPathTests(unittest.TestCase):
    selectors = ("minddrive_05b", "minddrive_3b", "orion_base")

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        contexts = ExitStack()
        self.addCleanup(contexts.close)
        contexts.enter_context(patch.dict(sys.modules))
        contexts.enter_context(patch.dict(os.environ))
        # These partial hosts exercise asset loading, without model/sensor setup.
        os.environ["METSR_MINDDRIVE_CAMERA_PROFILE"] = "native_pcla"
        os.environ["METSR_MINDDRIVE_PROJECTION"] = "native"
        os.environ.pop("PCLA_WATCHDOG_SEC", None)
        self.original_path = sys.path[:]
        self.original_finders = sys.meta_path[:]
        self.original_cwd = Path.cwd()
        self.original_spec_factory = importlib.util.spec_from_file_location
        self.addCleanup(lambda: sys.path.__setitem__(slice(None), self.original_path))
        self.addCleanup(lambda: sys.meta_path.__setitem__(slice(None), self.original_finders))
        self.repo_utils = ModuleType("utils")
        self.repo_utils.__path__ = []
        self.repo_utils_child = ModuleType("utils.repository_helper")
        for name in list(sys.modules):
            if name == "utils" or name.startswith("utils."):
                del sys.modules[name]
        sys.modules["utils"] = self.repo_utils
        sys.modules["utils.repository_helper"] = self.repo_utils_child

        class Config:
            @staticmethod
            def fromfile(filename):
                data = json.loads(Path(filename).read_text(encoding="utf-8"))
                data["model"]["adapter_paths"] = tuple(data["model"]["adapter_paths"])
                return SimpleNamespace(_cfg_dict=data)

        self.original_config = Config
        config_dependency = ModuleType("native_paths_config")
        config_dependency.Config = Config
        sys.modules[config_dependency.__name__] = config_dependency
        registry = {}
        self.config_files = {}
        self.config_values = {}
        for selector in self.selectors:
            family, variant = selector.split("_", 1)
            agent_path = f"pcla_agents/{family}/{family}_agent.py"
            config_path = f"pcla_agents/{family}/configs/{variant}.py"
            self.write(agent_path, """
                import utils
                from native_paths_config import Config
                def load_checkpoint(*args, **kwargs):
                    return {}
                def setup(config_path):
                    return Config.fromfile(config_path)
            """)
            self.write(f"pcla_agents/{family}/utils/__init__.py", "from .agent_helper import ORIGIN\n")
            self.write(f"pcla_agents/{family}/utils/agent_helper.py", f"ORIGIN = {family!r}\n")
            model_path = f"pcla_agents/{family}/pretrained/{variant}/Qwen2.5"
            values = {
                "model": {
                    "tokenizer": model_path,
                    "language_model": "./" + model_path,
                    "heads": [{"load_from": f"pcla_agents/{family}/weights/head.pth"}],
                    "adapter_paths": [model_path, "organization/adapter-name"],
                },
                "load_from": f"pcla_agents/{family}/weights/{variant}.pth",
                "hub_id": "Qwen/Qwen2.5-0.5B-Instruct",
                "absolute_model": str(self.root / "absolute-model"),
            }
            self.config_files[selector] = self.write(config_path, json.dumps(values))
            self.config_values[selector] = values
            registry.setdefault(family, {})[variant] = {"agent": agent_path, "config": config_path}
        self.write("agents.json", json.dumps(registry))
        pcla_file = self.write("PCLA.py", """
            import importlib
            import json
            import os
            from pathlib import Path
            FAILURE = None
            class PCLA:
                def __init__(self, selector, actor, route, client):
                    root = Path(__file__).resolve().parent
                    family, variant = selector.split('_', 1)
                    entry = json.loads((root / 'agents.json').read_text())[family][variant]
                    spec = importlib.util.spec_from_file_location('native_paths_agent', root / entry['agent'])
                    module = importlib.util.module_from_spec(spec)
                    spec.loader.exec_module(module)
                    self.agent_module = module
                    self.config = module.setup(root / entry['config'])
                    self.watchdog = os.environ.get('PCLA_WATCHDOG_SEC')
                    self.cwd = Path.cwd()
                    self.arguments = (selector, actor, route, client)
                    if FAILURE is not None:
                        raise FAILURE
        """)
        spec = importlib.util.spec_from_file_location("native_paths_pcla", pcla_file)
        self.pcla_module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = self.pcla_module
        spec.loader.exec_module(self.pcla_module)
        self.original_importlib = self.pcla_module.importlib
        self.sources = {path: path.read_bytes() for path in self.root.rglob("*.py")}

    def write(self, relative, source):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(source).lstrip("\n"), encoding="utf-8")
        return path

    def construct(self, selector):
        actor = SimpleNamespace(type_id="vehicle.lincoln.mkz_2020")
        client = SimpleNamespace(get_world=lambda: SimpleNamespace(get_settings=lambda:
            SimpleNamespace(synchronous_mode=True, fixed_delta_seconds=.05)))
        route = self.root / "route.xml"
        policy = controllers._construct_pcla(self.pcla_module.PCLA, selector, actor, route, client)
        self.assertEqual(policy.arguments, (selector, actor, str(route), client))
        return policy

    def assert_context_restored(self, watchdog=None):
        self.assertEqual(sys.path, self.original_path)
        self.assertEqual(sys.meta_path, self.original_finders)
        self.assertEqual(Path.cwd(), self.original_cwd)
        self.assertIs(self.pcla_module.importlib, self.original_importlib)
        self.assertIs(importlib.util.spec_from_file_location, self.original_spec_factory)
        self.assertIs(sys.modules["native_paths_config"].Config, self.original_config)
        self.assertIs(sys.modules["utils"], self.repo_utils)
        self.assertIs(sys.modules["utils.repository_helper"], self.repo_utils_child)
        self.assertNotIn("utils.agent_helper", sys.modules)
        self.assertEqual(os.environ.get("PCLA_WATCHDOG_SEC"), watchdog)
        for path, original in self.sources.items():
            self.assertEqual(path.read_bytes(), original, str(path))

    def test_native_variants_resolve_nested_assets_without_requiring_lmdrive_forks(self):
        for selector in self.selectors:
            with self.subTest(selector=selector):
                policy = self.construct(selector)
                expected = self.config_values[selector]
                config = policy.config._cfg_dict
                for field in ("tokenizer", "language_model"):
                    self.assertEqual(config["model"][field], str(self.root / expected["model"][field]))
                self.assertEqual(config["model"]["heads"][0]["load_from"],
                                 str(self.root / expected["model"]["heads"][0]["load_from"]))
                self.assertEqual(config["model"]["adapter_paths"],
                                 (str(self.root / expected["model"]["adapter_paths"][0]), "organization/adapter-name"))
                self.assertEqual(config["load_from"], str(self.root / expected["load_from"]))
                self.assertEqual(config["hub_id"], expected["hub_id"])
                self.assertEqual(config["absolute_model"], expected["absolute_model"])
                self.assertEqual(policy.agent_module.utils.ORIGIN, selector.split("_", 1)[0])
                self.assertEqual(policy.watchdog, "900")
                self.assertEqual(policy.cwd, self.original_cwd)
                self.assert_context_restored()

    def test_constructor_failures_preserve_original_error_and_restore_context(self):
        for selector in self.selectors:
            with self.subTest(selector=selector):
                failure = RuntimeError(f"Model setup failed for {selector}")
                self.pcla_module.FAILURE = failure
                with self.assertRaises(RuntimeError) as raised:
                    self.construct(selector)
                self.assertIs(raised.exception, failure)
                self.assert_context_restored()
                self.pcla_module.FAILURE = None
                self.construct(selector)
                self.assert_context_restored()

    def test_explicit_watchdog_survives_success_and_failure_for_each_family(self):
        os.environ["PCLA_WATCHDOG_SEC"] = "137"
        for selector in ("minddrive_05b", "orion_base"):
            with self.subTest(selector=selector):
                self.pcla_module.FAILURE = None
                self.assertEqual(self.construct(selector).watchdog, "137")
                self.assert_context_restored("137")
                self.pcla_module.FAILURE = ValueError("constructor failed")
                with self.assertRaisesRegex(ValueError, "constructor failed"):
                    self.construct(selector)
                self.assert_context_restored("137")


if __name__ == "__main__":
    unittest.main()
