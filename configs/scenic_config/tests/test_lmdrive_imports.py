"""Native LMDrive setup uses its checkout libraries without optional packages."""

import importlib
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

from scenic_integration import controllers


class NativeLMDriveImportTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.agent_dir = self.root / "pcla_agents" / "lmdrive"
        contexts = ExitStack()
        self.addCleanup(contexts.close)
        contexts.enter_context(patch.dict(sys.modules))
        contexts.enter_context(patch.dict(os.environ))
        os.environ.pop("PCLA_WATCHDOG_SEC", None)
        os.environ.pop("PCLA_LMDRIVE_CONTROLLER", None)
        for name in list(sys.modules):
            if name.split(".")[0] in {"lavis", "timm", "utils"}:
                del sys.modules[name]
        self.original_path = sys.path[:]
        self.original_finders = sys.meta_path[:]
        self.original_cwd = Path.cwd()
        self.addCleanup(lambda: sys.path.__setitem__(slice(None), self.original_path))
        self.addCleanup(lambda: sys.meta_path.__setitem__(slice(None), self.original_finders))
        self.repo_utils = ModuleType("utils")
        self.repo_utils.__path__ = []
        self.repo_utils_child = ModuleType("utils.repository_helper")
        sys.modules["utils"] = self.repo_utils
        sys.modules["utils.repository_helper"] = self.repo_utils_child
        self.write("pcla_agents/lmdrive/vision_encoder/timm/__init__.py", "REGISTRY = {}\n")
        self.write("pcla_agents/lmdrive/LAVIS/lavis/__init__.py", "from .models import *\nfrom .processors import *\n")
        self.write("pcla_agents/lmdrive/LAVIS/lavis/models/drive.py", """
            import timm
            class DrivingModel: pass
            assert 'driving_model' not in timm.REGISTRY, 'duplicate model registration'
            timm.REGISTRY['driving_model'] = DrivingModel
        """)
        self.write("pcla_agents/lmdrive/LAVIS/lavis/models/__init__.py", """
            from .drive import DrivingModel
            from lavis.models.blip_diffusion_models.blip_diffusion import BlipDiffusion
            __all__ = ['DrivingModel', 'BlipDiffusion']
        """)
        self.write("pcla_agents/lmdrive/LAVIS/lavis/models/blip_diffusion_models/blip_diffusion.py",
                   "raise AssertionError('Unused diffusion dependency imported')\n")
        self.write("pcla_agents/lmdrive/LAVIS/lavis/processors/__init__.py", """
            from lavis.processors.blip_diffusion_processors import BlipDiffusionProcessor
            class DrivingProcessor: pass
            __all__ = ['DrivingProcessor', 'BlipDiffusionProcessor']
        """)
        self.write("pcla_agents/lmdrive/LAVIS/lavis/processors/blip_diffusion_processors.py",
                   "raise AssertionError('Unused diffusion processor imported')\n")
        self.write("pcla_agents/lmdrive/utils/__init__.py", "from .agent_helper import ORIGIN\n")
        self.write("pcla_agents/lmdrive/utils/agent_helper.py", "ORIGIN = 'agent checkout'\n")
        self.agent_file = self.write("pcla_agents/lmdrive/lmdriver_agent.py", """
            import types
            import lavis
            import timm
            import utils
            class GlobalConfig:
                preception_model_ckpt = 'pcla_agents/lmdrive_pretrained/vision.pth'
                lmdrive_ckpt = './pcla_agents/lmdrive_pretrained/drive.pth'
                llm_model = 'organization/model-name'
                def __init__(self): pass
            imp = types.ModuleType('imp')
            imp.load_source = lambda *args: types.SimpleNamespace(GlobalConfig=GlobalConfig)
            def setup():
                assert timm.REGISTRY['driving_model'] is lavis.DrivingModel
                assert utils.ORIGIN == 'agent checkout'
                return imp.load_source('config', 'config.py').GlobalConfig()
        """)
        self.write("pcla_agents/lmdrive/config.py", "# Registry config asset for the constructor fixture.\n")
        entry = {"agent": str(self.agent_file.relative_to(self.root)).replace(os.sep, "/"),
                 "config": "pcla_agents/lmdrive/config.py"}
        self.write("agents.json", json.dumps({"lmdrive": {name: entry for name in ("llama", "llava", "vicuna")}}))
        pcla_file = self.write("PCLA.py", """
            import importlib
            import json
            import os
            from pathlib import Path
            FAILURE = None
            class Blueprint:
                def __init__(self):
                    self.attributes = {}
                def set_attribute(self, name, value):
                    self.attributes[name] = value
            def setup_sensor_attributes(bp, sensor_spec):
                bp.set_attribute('original_sensor_type', sensor_spec['type'])
                if sensor_spec['type'].startswith('sensor.other.gnss'):
                    for axis in ('alt', 'lat', 'lon'):
                        bp.set_attribute(f'noise_{axis}_stddev', '0.000005')
                        bp.set_attribute(f'noise_{axis}_bias', '0.0')
                return bp
            class PCLA:
                def __init__(self, selector, actor, route, client):
                    self.watchdog = os.environ.get('PCLA_WATCHDOG_SEC')
                    self.controller_mode = os.environ.get('PCLA_LMDRIVE_CONTROLLER', 'pcla')
                    self.cwd = Path.cwd()
                    root = Path(__file__).resolve().parent
                    variant = selector.split('_')[1]
                    entry = json.loads((root / 'agents.json').read_text())['lmdrive'][variant]
                    spec = importlib.util.spec_from_file_location('native_test_agent', root / entry['agent'])
                    module = importlib.util.module_from_spec(spec)
                    spec.loader.exec_module(module)
                    self.agent_module = module
                    self.config = module.setup()
                    self.arguments = (selector, actor, route, client)
                    self.sensors = {
                        kind: setup_sensor_attributes(Blueprint(), {'type': kind})
                        for kind in ('sensor.other.gnss', 'sensor.camera.rgb',
                                     'sensor.lidar.ray_cast', 'sensor.other.imu')
                    }
                    if FAILURE is not None:
                        raise FAILURE
        """)
        spec = importlib.util.spec_from_file_location("native_test_pcla", pcla_file)
        self.pcla_module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = self.pcla_module
        spec.loader.exec_module(self.pcla_module)
        self.original_importlib = self.pcla_module.importlib
        self.original_sensor_setup = self.pcla_module.setup_sensor_attributes
        self.sources = {path: path.read_bytes() for path in self.root.rglob("*.py")}

    def write(self, relative, source):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(source).lstrip("\n"), encoding="utf-8")
        return path

    def construct(self, selector="lmdrive_llama"):
        actor = SimpleNamespace(type_id="vehicle.lincoln.mkz_2017")
        client = SimpleNamespace(get_world=lambda: SimpleNamespace(get_settings=lambda:
            SimpleNamespace(synchronous_mode=True, fixed_delta_seconds=.05)))
        route = self.root / "route.xml"
        policy = controllers._construct_pcla(self.pcla_module.PCLA, selector, actor, route, client)
        self.assertEqual(policy.arguments, (selector, actor, str(route), client))
        return policy

    def assert_import_state_restored(self, watchdog=None, controller=None):
        self.assertEqual(sys.path, self.original_path)
        self.assertEqual(sys.meta_path, self.original_finders)
        self.assertIs(self.pcla_module.importlib, self.original_importlib)
        self.assertIs(self.pcla_module.setup_sensor_attributes, self.original_sensor_setup)
        self.assertIs(sys.modules["utils"], self.repo_utils)
        self.assertIs(sys.modules["utils.repository_helper"], self.repo_utils_child)
        self.assertNotIn("utils.agent_helper", sys.modules)
        self.assertEqual(os.environ.get("PCLA_WATCHDOG_SEC"), watchdog)
        self.assertEqual(os.environ.get("PCLA_LMDRIVE_CONTROLLER"), controller)
        self.assertEqual(Path.cwd(), self.original_cwd)
        for path, original in self.sources.items():
            self.assertEqual(path.read_bytes(), original, str(path))

    def test_native_constructor_finds_vendored_libraries_and_absolute_checkpoints(self):
        for selector in ("lmdrive_llama", "lmdrive_llava", "lmdrive_vicuna"):
            with self.subTest(selector=selector):
                policy = self.construct(selector)
                self.assertEqual(Path(policy.agent_module.lavis.__file__).resolve(), self.agent_dir / "LAVIS/lavis/__init__.py")
                self.assertEqual(Path(policy.agent_module.timm.__file__).resolve(), self.agent_dir / "vision_encoder/timm/__init__.py")
                self.assertEqual(policy.config.preception_model_ckpt, str(self.root / "pcla_agents/lmdrive_pretrained/vision.pth"))
                self.assertEqual(policy.config.lmdrive_ckpt, str(self.root / "pcla_agents/lmdrive_pretrained/drive.pth"))
                self.assertEqual(policy.config.llm_model, "organization/model-name")
                self.assertEqual(policy.watchdog, "900")
                self.assertEqual(policy.controller_mode, "upstream")
                self.assertEqual(policy.cwd, self.original_cwd)
                self.assertEqual(policy.agent_module.lavis.models.__all__, ["DrivingModel"])
                self.assertFalse(hasattr(policy.agent_module.lavis, "BlipDiffusion"))
                self.assertFalse(hasattr(policy.agent_module.lavis, "BlipDiffusionProcessor"))
                self.assert_import_state_restored()

    def test_native_constructor_uses_reference_gnss_profile_for_every_lmdrive_variant(self):
        for selector in ("lmdrive_llama", "lmdrive_llava", "lmdrive_vicuna"):
            with self.subTest(selector=selector):
                policy = self.construct(selector)
                for kind, blueprint in policy.sensors.items():
                    expected = self.original_sensor_setup(
                        self.pcla_module.Blueprint(), {"type": kind}
                    ).attributes
                    if kind == "sensor.other.gnss":
                        expected.update({
                            f"noise_{axis}_stddev": "0.0" for axis in ("alt", "lat", "lon")
                        })
                    self.assertEqual(blueprint.attributes, expected)
                self.assert_import_state_restored()
                # A subsequent unscoped caller still gets PCLA's own profile.
                native = self.pcla_module.setup_sensor_attributes(
                    self.pcla_module.Blueprint(), {"type": "sensor.other.gnss"}
                )
                self.assertEqual(native.attributes["noise_lat_stddev"], "0.000005")

    def test_repeated_constructors_preserve_loaded_model_registrations(self):
        first = self.construct()
        second = self.construct()
        self.assertIs(first.agent_module.lavis, second.agent_module.lavis)
        self.assertIs(first.agent_module.timm, second.agent_module.timm)
        self.assertIs(second.agent_module.timm.REGISTRY["driving_model"], first.agent_module.lavis.DrivingModel)
        self.assertIsNot(first.agent_module, second.agent_module)
        self.assert_import_state_restored()

    def test_original_setup_failure_propagates_and_restores_hooks_utils_and_watchdog(self):
        failure = RuntimeError("Model setup failed after nested imports")
        self.pcla_module.FAILURE = failure
        with self.assertRaises(RuntimeError) as raised:
            self.construct()
        self.assertIs(raised.exception, failure)
        self.assert_import_state_restored()
        self.pcla_module.FAILURE = None
        self.construct()
        self.assert_import_state_restored()

    def test_explicit_watchdog_is_preserved_on_success_and_failure(self):
        os.environ["PCLA_WATCHDOG_SEC"] = "137"
        self.assertEqual(self.construct().watchdog, "137")
        self.assert_import_state_restored("137")
        self.pcla_module.FAILURE = ValueError("constructor failed")
        with self.assertRaisesRegex(ValueError, "constructor failed"):
            self.construct()
        self.assert_import_state_restored("137")

    def test_explicit_lmdrive_controller_is_preserved_on_success_and_failure(self):
        os.environ["PCLA_LMDRIVE_CONTROLLER"] = "pcla"
        self.assertEqual(self.construct().controller_mode, "pcla")
        self.assert_import_state_restored(controller="pcla")
        self.pcla_module.FAILURE = ValueError("constructor failed")
        with self.assertRaisesRegex(ValueError, "constructor failed"):
            self.construct()
        self.assert_import_state_restored(controller="pcla")


class NativeAgentImportBoundaryTests(unittest.TestCase):
    def test_unrelated_selector_does_not_read_registry_or_mutate_import_state(self):
        from scenic_integration.agent_setup import native_agent_imports
        original_path, original_finders = sys.path[:], sys.meta_path[:]
        original_env = dict(os.environ)
        with patch.object(Path, "read_text", side_effect=AssertionError("Unrelated controller read a registry")):
            with native_agent_imports(object, "lbc_lb"):
                self.assertEqual(sys.path, original_path)
                self.assertEqual(sys.meta_path, original_finders)
        self.assertEqual(sys.path, original_path)
        self.assertEqual(sys.meta_path, original_finders)
        self.assertEqual(dict(os.environ), original_env)

    def test_shared_helper_import_requires_only_standard_library(self):
        root = Path(__file__).resolve().parents[3]
        script = """
import os, sys
before = os.getcwd()
from scenic_integration.agent_setup import native_agent_imports
assert os.getcwd() == before
assert not ({'PCLA', 'carla', 'numpy', 'torch', 'lavis', 'timm', 'omegaconf'} & set(sys.modules))
assert not any(name.startswith(('demo.', 'utils.dashboard')) for name in sys.modules)
"""
        result = subprocess.run([sys.executable, "-S", "-c", script], cwd=root,
                                capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
