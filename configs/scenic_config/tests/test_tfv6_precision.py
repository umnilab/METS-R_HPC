"""Exercise the real PCLA construction/import boundary without CUDA or models."""
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import textwrap
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

from scenic_integration.controllers import _construct_pcla


class TFV6PrecisionTests(unittest.TestCase):
    def test_precision_changes_before_inference_and_does_not_mutate_shared_config(self):
        # This partial agent verifies dtype setup, without a stop controller.
        with tempfile.TemporaryDirectory() as temporary, patch.dict(sys.modules), \
                patch.dict(os.environ, {"METSR_TFV6_STOP_COMPLETION": "native",
                                        "METSR_TFV6_STOP_RECOVERY": "native"}):
            root = Path(temporary)
            agent_path = root / "pcla_agents/transfuserv6/lead/inference/sensor_agent.py"
            agent_path.parent.mkdir(parents=True)
            config_path = root / "weights"
            config_path.mkdir()
            (config_path / "config.json").write_text("{}")
            (root / "agents.json").write_text(json.dumps({"tfv6": {
                "visiononly": {"agent": str(agent_path), "config": str(config_path)},
                "resnet": {"agent": str(agent_path), "config": str(config_path)},
            }}))
            dependency = ModuleType("precision_test_dependency")

            class TrainingConfig:
                @property
                def torch_float_type(self):
                    return "torch.bfloat16"

            dependency.TrainingConfig = TrainingConfig
            sys.modules[dependency.__name__] = dependency
            agent_path.write_text(textwrap.dedent('''
                from types import SimpleNamespace
                from precision_test_dependency import TrainingConfig
                torch = SimpleNamespace(float16="torch.float16")
                class Agent:
                    def __init__(self):
                        self.training_config = TrainingConfig()
                        # This is observed during construction, before configure_agent.
                        self.inference_dtype = self.training_config.torch_float_type
            '''))
            pcla_path = root / "PCLA.py"
            pcla_path.write_text(textwrap.dedent('''
                import importlib
                import json
                from pathlib import Path
                class PCLA:
                    def __init__(self, selector, actor, route, client):
                        root = Path(__file__).parent
                        entry = json.loads((root / "agents.json").read_text())["tfv6"][selector.split("_", 1)[1]]
                        spec = importlib.util.spec_from_file_location("precision_test_agent", entry["agent"])
                        module = importlib.util.module_from_spec(spec)
                        spec.loader.exec_module(module)
                        self.agent_instance = module.Agent()
            '''))
            spec = importlib.util.spec_from_file_location("precision_test_pcla", pcla_path)
            pcla = importlib.util.module_from_spec(spec)
            sys.modules[spec.name] = pcla
            spec.loader.exec_module(pcla)
            original_importlib = pcla.importlib
            original_path = list(sys.path)
            original_finders = list(sys.meta_path)
            for selector, expected in (("tfv6_visiononly", "torch.float16"),
                                       ("tfv6_resnet", "torch.bfloat16"),
                                       ("tfv6_visiononly", "torch.float16")):
                actor = SimpleNamespace(type_id="vehicle.lincoln.mkz_2020")
                client = SimpleNamespace(get_world=lambda: SimpleNamespace(get_settings=lambda:
                    SimpleNamespace(synchronous_mode=True, fixed_delta_seconds=.05)))
                policy = _construct_pcla(pcla.PCLA, selector, actor, root / "route.xml", client)
                self.assertEqual(policy.agent_instance.inference_dtype, expected)
                self.assertIsInstance(policy.agent_instance.training_config, TrainingConfig)
                self.assertEqual(TrainingConfig().torch_float_type, "torch.bfloat16")
                self.assertIs(pcla.importlib, original_importlib)
                self.assertEqual(sys.path, original_path)
                self.assertEqual(sys.meta_path, original_finders)


if __name__ == "__main__":
    unittest.main()
