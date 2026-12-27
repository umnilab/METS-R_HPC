"""LBC must never run a random planner or substitute incompatible WOR weights."""
import importlib.util
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scenic_integration.lbc_setup import load_lbc_checkpoint, resolve_lbc_checkpoint


needs_yaml = unittest.skipUnless(importlib.util.find_spec("yaml"), "Requires PyYAML")


class LBCSetupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = self.root / "config.yaml"
        self.checkpoint = self.root / "pcla_agents" / "lbc_pretrained" / "rgb.th"
        self.checkpoint.parent.mkdir(parents=True)
        self.checkpoint.write_bytes(b"test checkpoint")

    @needs_yaml
    def test_existing_wor_config_cannot_silently_run_lbc(self):
        self.config.write_text("main_model_dir: wor_pretrained/main_model.th\n", encoding="utf-8")
        with self.assertRaisesRegex(RuntimeError, "does not provide rgb_model_dir"):
            resolve_lbc_checkpoint(self.config, self.root)

    @needs_yaml
    def test_explicit_paths_resolve_using_installed_asset_convention(self):
        for value in ("lbc_pretrained/rgb.th", "pcla_agents/lbc_pretrained/rgb.th", self.checkpoint.as_posix()):
            with self.subTest(value=value):
                self.config.write_text(f"rgb_model_dir: '{value}'\n", encoding="utf-8")
                self.assertEqual(resolve_lbc_checkpoint(self.config, self.root), self.checkpoint.resolve())

    @needs_yaml
    def test_missing_checkpoint_is_an_error_even_when_other_weights_exist(self):
        self.config.write_text("rgb_model_dir: lbc_pretrained/missing.th\n", encoding="utf-8")
        with self.assertRaisesRegex(RuntimeError, "does not exist"):
            resolve_lbc_checkpoint(self.config, self.root)

    @needs_yaml
    def test_missing_or_invalid_configuration_is_clear(self):
        with self.assertRaisesRegex(RuntimeError, "Cannot read LBC configuration"):
            resolve_lbc_checkpoint(self.config, self.root)
        self.config.write_text("rgb_model_dir: [unterminated\n", encoding="utf-8")
        with self.assertRaisesRegex(RuntimeError, "Cannot read LBC configuration"):
            resolve_lbc_checkpoint(self.config, self.root)

    def test_strict_cpu_load_then_eval_is_idempotent(self):
        agent = SimpleNamespace(rgb_model=SimpleNamespace(load_state_dict=Mock(), eval=Mock()))
        state = {"planner.weight": object()}
        torch = SimpleNamespace(load=Mock(return_value=state))
        with patch.dict("sys.modules", {"torch": torch}):
            result = load_lbc_checkpoint(agent, self.checkpoint)
            self.assertEqual(load_lbc_checkpoint(agent, self.checkpoint), result)
        torch.load.assert_called_once_with(str(self.checkpoint.resolve()), map_location="cpu", weights_only=True)
        agent.rgb_model.load_state_dict.assert_called_once_with(state, strict=True)
        agent.rgb_model.eval.assert_called_once_with()

    def test_architecture_mismatch_never_marks_agent_ready(self):
        agent = SimpleNamespace(rgb_model=SimpleNamespace(
            load_state_dict=Mock(side_effect=RuntimeError("incompatible keys")), eval=Mock()))
        torch = SimpleNamespace(load=Mock(return_value={"wor.weight": object()}))
        with patch.dict("sys.modules", {"torch": torch}):
            with self.assertRaisesRegex(RuntimeError, "will not run with partial or random weights"):
                load_lbc_checkpoint(agent, self.checkpoint)
        agent.rgb_model.eval.assert_not_called()
        self.assertFalse(hasattr(agent, "_pcla_lbc_checkpoint"))

    def test_empty_checkpoint_never_marks_agent_ready(self):
        agent = SimpleNamespace(rgb_model=SimpleNamespace(load_state_dict=Mock(), eval=Mock()))
        with patch.dict("sys.modules", {"torch": SimpleNamespace(load=Mock(return_value={}))}):
            with self.assertRaisesRegex(RuntimeError, "nonempty RGBPointModel"):
                load_lbc_checkpoint(agent, self.checkpoint)
        agent.rgb_model.load_state_dict.assert_not_called()


if __name__ == "__main__":
    unittest.main()
