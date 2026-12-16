"""Head migrations must never rename trained Qwen attention or LoRA weights."""
import ast
from collections import OrderedDict
import contextlib
import io
import importlib.util
import os
from pathlib import Path
import re
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scenic_integration.minddrive_checkpoint import (
    install_minddrive_checkpoint_guard,
    isolated_head_migrations,
    _memory_mapped_loader,
)
from scenic_integration.agent_setup import _AgentConfigLoader


class Module:
    def __init__(self):
        self._modules = OrderedDict()
        self.weights = {}

    def _load_from_state_dict(self, state_dict, prefix, metadata, strict,
                              missing, unexpected, errors):
        for name in self.weights:
            key = prefix + name
            if key in state_dict:
                self.weights[name] = state_dict[key]
            else:
                missing.append(key)
        for key in state_dict:
            if key.startswith(prefix):
                name = key[len(prefix):].split(".", 1)[0]
                if name not in self.weights and name not in self._modules:
                    unexpected.append(key)


class AnchorFreeHead(Module):
    pass


def unsafe_native_migration(self, state_dict, prefix, metadata, *args):
    if metadata.get("version", 0) < 2:
        for key in list(state_dict):
            if ".self_attn." in key:
                state_dict[key.replace(".self_attn.", ".attentions.0.")] = state_dict.pop(key)
    return Module._load_from_state_dict(self, state_dict, prefix, metadata, *args)


class MinddriveHead(AnchorFreeHead):
    _load_from_state_dict = unsafe_native_migration


class MinddriveHeadM(AnchorFreeHead):
    _load_from_state_dict = unsafe_native_migration


def add_weight(model, key):
    *parts, name = key.split(".")
    for part in parts:
        model = model._modules.setdefault(part, Module())
    model.weights[name] = None
    return model, name


def make_fixture(head_classes=(MinddriveHead, MinddriveHeadM)):
    model = Module()
    model.pts_bbox_head, model.map_head = [cls() for cls in head_classes]
    model._modules.update(pts_bbox_head=model.pts_bbox_head, map_head=model.map_head)
    expected = {}
    checkpoint = OrderedDict()
    for head in ("pts_bbox_head", "map_head"):
        key = head + ".transformer.attentions.0.weight"
        target = add_weight(model, key)
        value = object()
        expected[key] = (*target, value)
        checkpoint[key.replace(".attentions.0.", ".self_attn.")] = value
    for suffix in ("base_layer.weight", "lora_A.action_expert.weight",
                   "lora_B.action_expert.weight", "lora_A.decision_expert.weight",
                   "lora_B.decision_expert.weight"):
        key = "lm_head.base_model.model.model.layers.0.self_attn.q_proj." + suffix
        target = add_weight(model, key)
        value = object()
        expected[key] = (*target, value)
        checkpoint[key] = value
    return model, checkpoint, expected


def native_recursive_load(model, state_dict, strict=False):
    metadata = getattr(state_dict, "_metadata", {})
    missing, unexpected, errors = [], [], []
    def visit(module, prefix=""):
        module._load_from_state_dict(state_dict, prefix, metadata.get(prefix[:-1], {}),
                                     True, missing, unexpected, errors)
        for name, child in module._modules.items():
            visit(child, prefix + name + ".")
    visit(model)
    return missing, unexpected, errors


class MinddriveCheckpointTests(unittest.TestCase):
    def assert_loaded(self, expected):
        for key, (module, name, value) in expected.items():
            self.assertIs(module.weights[name], value, key)

    def test_reproduces_native_corruption_and_loads_heads_and_lora_with_guard(self):
        broken, checkpoint, expected = make_fixture()
        missing, unexpected, _ = native_recursive_load(broken, checkpoint)
        self.assertTrue(any(".self_attn." in key for key in missing))
        self.assertTrue(any(key.startswith("lm_head.") and ".attentions.0." in key
                            for key in unexpected))
        model, checkpoint, expected = make_fixture()
        with isolated_head_migrations(model) as observations:
            self.assertEqual(native_recursive_load(model, checkpoint), ([], [], []))
        self.assert_loaded(expected)
        self.assertEqual([row["migrated_keys"] for row in observations], [1, 1])
        self.assertNotIn("_load_from_state_dict", vars(model.pts_bbox_head))
        self.assertNotIn("_load_from_state_dict", vars(model.map_head))

    def test_version_metadata_and_tensor_identity_are_preserved(self):
        model, checkpoint, expected = make_fixture()
        for key in list(checkpoint):
            if not key.startswith("lm_head."):
                checkpoint[key.replace(".self_attn.", ".attentions.0.")] = checkpoint.pop(key)
        metadata = {"pts_bbox_head": {"version": 2}, "map_head": {"version": 2}}
        checkpoint._metadata = metadata
        original = model.pts_bbox_head._load_from_state_dict
        def check_metadata(scoped, prefix, local_metadata, *args):
            self.assertIs(scoped._metadata, metadata)
            self.assertIs(local_metadata, metadata["pts_bbox_head"])
            return original(scoped, prefix, local_metadata, *args)
        model.pts_bbox_head._load_from_state_dict = check_metadata
        with isolated_head_migrations(model) as observations:
            self.assertEqual(native_recursive_load(model, checkpoint), ([], [], []))
        self.assert_loaded(expected)
        self.assertIs(model.pts_bbox_head._load_from_state_dict, check_metadata)
        self.assertIs(checkpoint._metadata, metadata)
        self.assertEqual([row["migrated_keys"] for row in observations], [0, 0])

    def test_agent_binding_keeps_load_arguments_result_and_restores_on_failure(self):
        model, checkpoint, expected = make_fixture()
        result = {"state_dict": checkpoint}
        def load(model, path, **kwargs):
            self.assertEqual(path, "native.pth")
            self.assertEqual(kwargs, dict(map_location="cpu", strict=False))
            self.assertEqual(native_recursive_load(model, checkpoint), ([], [], []))
            return result
        original = Mock(side_effect=load)
        module = SimpleNamespace(load_checkpoint=original)
        install_minddrive_checkpoint_guard(module)
        wrapped = module.load_checkpoint
        install_minddrive_checkpoint_guard(module)
        self.assertIs(module.load_checkpoint, wrapped)
        self.assertIs(module.load_checkpoint(model, "native.pth", map_location="cpu", strict=False), result)
        self.assert_loaded(expected)
        self.assertEqual(model._pcla_minddrive_checkpoint_guard["status"], "applied")
        self.assertNotIn("_load_from_state_dict", vars(model.pts_bbox_head))
        self.assertIs(module.load_checkpoint, original)
        failure = RuntimeError("native load failed")
        original.side_effect = failure
        install_minddrive_checkpoint_guard(module)
        with self.assertRaises(RuntimeError) as raised:
            module.load_checkpoint(model, "native.pth")
        self.assertIs(raised.exception, failure)
        self.assertNotIn("_load_from_state_dict", vars(model.pts_bbox_head))
        self.assertNotIn("_load_from_state_dict", vars(model.map_head))
        self.assertIs(module.load_checkpoint, original)

    def test_unsupported_second_head_restores_first_head_and_fails_explicitly(self):
        model, _, _ = make_fixture()
        model.map_head = Module()
        with self.assertRaisesRegex(RuntimeError, "map_head"):
            with isolated_head_migrations(model):
                self.fail("unsupported model must not load")
        self.assertNotIn("_load_from_state_dict", vars(model.pts_bbox_head))

    def test_agent_import_installs_guard_before_native_checkpoint_load(self):
        # PCLA executes a fresh module spec for each construction/round.
        for _ in range(2):
            model, checkpoint, expected = make_fixture()
            original = Mock(side_effect=lambda model, *args, **kwargs: native_recursive_load(model, checkpoint))
            module = SimpleNamespace(Config=type("Config", (), {}), load_checkpoint=original)
            loader = SimpleNamespace(exec_module=lambda module: None)
            _AgentConfigLoader(loader, "minddrive", Path("."), selector="minddrive_3b").exec_module(module)
            self.assertIsNot(module.load_checkpoint, original)
            self.assertEqual(module.load_checkpoint(model, "native.pth", map_location="cpu"), ([], [], []))
            self.assert_loaded(expected)
            self.assertIs(module.load_checkpoint, original)

    def test_controller_retains_checkpoint_audit_in_input_contract(self):
        from scenic_integration import controllers
        contracts = importlib.import_module("scenic_integration.agent_contracts")
        setup = importlib.import_module("scenic_integration.agent_setup")

        audit = {"profile": "minddrive-head-prefix-v1", "status": "applied", "heads": []}
        model = SimpleNamespace(_pcla_minddrive_checkpoint_guard=audit)
        host = SimpleNamespace(agent_instance=SimpleNamespace(model=model))
        # The metadata-only host deliberately has no camera constructor.
        with patch.dict(os.environ, {"METSR_MINDDRIVE_CAMERA_PROFILE": "native_pcla"}), \
                patch.object(contracts, "validate_world_contract", return_value={}), \
                patch.object(setup, "native_agent_imports", return_value=contextlib.nullcontext()):
            result = controllers._construct_pcla(lambda *args: host, "minddrive_3b", None, "route.xml", None)
        self.assertIs(result, host)
        self.assertEqual(result._pcla_input_contract["checkpoint_compatibility"], audit)


class ModernMinddriveCheckpointTests(unittest.TestCase):
    @staticmethod
    def report():
        return {"status": "PASS", "missing_count": 0, "unexpected_count": 0,
                "loaded_entries": 7, "mapped_keys": [{"source": "module.weight", "target": "weight"}],
                "regenerated_rotary_keys": ["lm_head.rotary_emb.inv_freq"]}

    def test_modern_loader_is_preferred_and_its_exact_result_is_preserved(self):
        report = self.report()
        original = Mock(return_value=report)
        legacy = Mock(side_effect=AssertionError("must not use legacy loader"))
        module = SimpleNamespace(load_minddrive_checkpoint=original, load_checkpoint=legacy)
        # The fixed native loader owns its model validation; no legacy head
        # objects or MMCV loader registry are necessary for this interface.
        model = SimpleNamespace()
        with patch("scenic_integration.minddrive_checkpoint.isolated_head_migrations",
                   side_effect=AssertionError("must not wrap native head migrations")), \
                patch("scenic_integration.minddrive_checkpoint._memory_mapped_loader",
                      side_effect=AssertionError("must not inspect legacy mmap registry")):
            install_minddrive_checkpoint_guard(module)
            result = module.load_minddrive_checkpoint(model, Path("native.pth"))
        self.assertIs(result, report)
        original.assert_called_once_with(model, Path("native.pth"))
        legacy.assert_not_called()
        self.assertIs(module.load_minddrive_checkpoint, original)
        self.assertIs(module.load_checkpoint, legacy)
        audit = model._pcla_minddrive_checkpoint_guard
        self.assertEqual(audit, {"profile": "minddrive-native-strict-v1", "status": "applied",
                                 "loader": "load_minddrive_checkpoint", "checkpoint_report": report})
        self.assertIsNot(audit["checkpoint_report"], report)
        report["mapped_keys"][0]["source"] = "changed after load"
        self.assertEqual(audit["checkpoint_report"]["mapped_keys"][0]["source"], "module.weight")

    def test_installation_is_idempotent_and_each_completed_load_restores_binding(self):
        original = Mock(side_effect=lambda *args, **kwargs: self.report())
        module = SimpleNamespace(load_minddrive_checkpoint=original)
        for _ in range(2):
            install_minddrive_checkpoint_guard(module)
            wrapped = module.load_minddrive_checkpoint
            install_minddrive_checkpoint_guard(module)
            self.assertIs(module.load_minddrive_checkpoint, wrapped)
            model = SimpleNamespace()
            module.load_minddrive_checkpoint(model, filename="native.pth")
            self.assertIs(module.load_minddrive_checkpoint, original)
            self.assertEqual(model._pcla_minddrive_checkpoint_guard["status"], "applied")
        self.assertEqual(original.call_count, 2)

    def test_invalid_reports_abort_and_restore_without_legacy_fallback(self):
        invalid = [None, [], {}, {"status": "PASS"},
                   {"status": "ERROR", "missing_count": 0, "unexpected_count": 0},
                   {"status": "PASS", "missing_count": 1, "unexpected_count": 0},
                   {"status": "PASS", "missing_count": 0, "unexpected_count": 1},
                   {"status": "PASS", "missing_count": None, "unexpected_count": 0},
                   {"status": "PASS", "missing_count": "0", "unexpected_count": 0}]
        for report in invalid:
            with self.subTest(report=report):
                original = Mock(return_value=report)
                legacy = Mock(side_effect=AssertionError("must not fall back"))
                module = SimpleNamespace(load_minddrive_checkpoint=original, load_checkpoint=legacy)
                model = SimpleNamespace()
                install_minddrive_checkpoint_guard(module)
                with self.assertRaises(RuntimeError):
                    module.load_minddrive_checkpoint(model, "native.pth")
                original.assert_called_once_with(model, "native.pth")
                legacy.assert_not_called()
                self.assertIs(module.load_minddrive_checkpoint, original)
                self.assertFalse(hasattr(model, "_pcla_minddrive_checkpoint_guard"))

    def test_native_exception_and_error_report_are_preserved_without_retry(self):
        failure = RuntimeError("native learned-weight validation failed")
        report = {"status": "ERROR", "missing_count": 1, "missing_keys": ["action_expert.weight"]}
        def native_load(model, filename):
            model.pcla_checkpoint_report = report
            raise failure
        original = Mock(side_effect=native_load)
        legacy = Mock(side_effect=AssertionError("must not retry legacy load"))
        module = SimpleNamespace(load_minddrive_checkpoint=original, load_checkpoint=legacy)
        model = SimpleNamespace()
        install_minddrive_checkpoint_guard(module)
        with self.assertRaises(RuntimeError) as raised:
            module.load_minddrive_checkpoint(model, "native.pth")
        self.assertIs(raised.exception, failure)
        self.assertIs(model.pcla_checkpoint_report, report)
        self.assertIs(module.load_minddrive_checkpoint, original)
        original.assert_called_once_with(model, "native.pth")
        legacy.assert_not_called()
        self.assertFalse(hasattr(model, "_pcla_minddrive_checkpoint_guard"))

    def test_fresh_agent_imports_support_the_modern_loader_without_old_symbol(self):
        for _ in range(2):
            report = self.report()
            original = Mock(return_value=report)
            module = SimpleNamespace(Config=type("Config", (), {}), load_minddrive_checkpoint=original)
            loader = SimpleNamespace(exec_module=lambda module: None)
            _AgentConfigLoader(loader, "minddrive", Path("."), selector="minddrive_3b").exec_module(module)
            self.assertIsNot(module.load_minddrive_checkpoint, original)
            self.assertIs(module.load_minddrive_checkpoint(SimpleNamespace(), "native.pth"), report)
            self.assertIs(module.load_minddrive_checkpoint, original)
            self.assertFalse(hasattr(module, "load_checkpoint"))

    def test_no_supported_loader_reports_both_accepted_contracts(self):
        for module in (SimpleNamespace(), SimpleNamespace(load_minddrive_checkpoint=None, load_checkpoint=7)):
            with self.subTest(module=module), self.assertRaises(RuntimeError) as raised:
                install_minddrive_checkpoint_guard(module)
            self.assertIn("load_checkpoint", str(raised.exception))
            self.assertIn("load_minddrive_checkpoint", str(raised.exception))

    def test_controller_retains_modern_strict_report_in_input_contract(self):
        from scenic_integration import controllers
        contracts = importlib.import_module("scenic_integration.agent_contracts")
        setup = importlib.import_module("scenic_integration.agent_setup")
        module = SimpleNamespace(load_minddrive_checkpoint=Mock(return_value=self.report()))
        model = SimpleNamespace()
        install_minddrive_checkpoint_guard(module)
        module.load_minddrive_checkpoint(model, "native.pth")
        host = SimpleNamespace(agent_instance=SimpleNamespace(model=model))
        with patch.dict(os.environ, {"METSR_MINDDRIVE_CAMERA_PROFILE": "native_pcla"}), \
                patch.object(contracts, "validate_world_contract", return_value={}), \
                patch.object(setup, "native_agent_imports", return_value=contextlib.nullcontext()):
            result = controllers._construct_pcla(lambda *args: host, "minddrive_3b", None, "route.xml", None)
        self.assertIs(result, host)
        audit = result._pcla_input_contract["checkpoint_compatibility"]
        self.assertEqual(audit["profile"], "minddrive-native-strict-v1")
        self.assertEqual(audit["checkpoint_report"]["status"], "PASS")


_NATIVE_ROOTS = [Path(value) for value in (os.environ.get("PCLA_HOME"),
                                         "D:/git/PCLA", "/mnt/d/git/PCLA") if value]
_NATIVE = next((root / "pcla_agents/minddrive/mmcv" for root in _NATIVE_ROOTS
                if (root / "pcla_agents/minddrive/mmcv").is_dir()), Path("missing-native-minddrive"))


@unittest.skipUnless(_NATIVE.is_dir(), "Installed MindDrive source is needed")
class InstalledMinddriveCheckpointTests(unittest.TestCase):
    assert_loaded = MinddriveCheckpointTests.assert_loaded

    def test_actual_native_head_migrations_and_loader_preserve_qwen_weights(self):
        namespace = dict(AnchorFreeHead=AnchorFreeHead, is_module_wrapper=lambda module: False,
                         get_dist_info=lambda: (0, 1))
        classes = []
        for filename, name in (("minddrive_head.py", "MinddriveHead"),
                               ("minddrive_head_map.py", "MinddriveHeadM")):
            path = _NATIVE / "models/dense_heads" / filename
            tree = ast.parse(path.read_text(encoding="utf-8"))
            cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == name)
            method = next(node for node in cls.body if isinstance(node, ast.FunctionDef)
                          and node.name == "_load_from_state_dict")
            exec(compile(ast.Module(body=[method], type_ignores=[]), str(path), "exec"), namespace)
            native_cls = type(name, (AnchorFreeHead,), {"_load_from_state_dict": namespace[method.name]})
            namespace[name] = native_cls
            classes.append(native_cls)
        path = _NATIVE / "utils/checkpoint.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        method = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                      and node.name == "load_state_dict")
        future = ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0)
        exec(compile(ast.fix_missing_locations(ast.Module(body=[future, method], type_ignores=[])),
                     str(path), "exec"), namespace)
        # Installed PCLA may already contain the prefix fix. The synthetic
        # unsafe-head regression above reproduces the original corruption;
        # this check requires the compatibility guard to work with either
        # installed head implementation, without requiring it to be broken.
        model, checkpoint, expected = make_fixture(classes)
        output = io.StringIO()
        with isolated_head_migrations(model), contextlib.redirect_stdout(output):
            namespace["load_state_dict"](model, checkpoint, strict=True)
        self.assertEqual(output.getvalue(), "")
        self.assert_loaded(expected)


def _native_checkpoint_namespace(torch_module):
    """Execute only installed loader code, without importing model dependencies."""
    path = _NATIVE / "utils/checkpoint.py"
    names = ("CheckpointLoader", "_load_checkpoint", "load_state_dict",
             "load_checkpoint", "load_from_local")
    tree = ast.parse(path.read_text(encoding="utf-8"))
    nodes = {node.name: node for node in tree.body
             if isinstance(node, (ast.ClassDef, ast.FunctionDef))}
    future = ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0)
    namespace = dict(torch=torch_module, osp=os.path, re=re, OrderedDict=OrderedDict,
                     mmcv=SimpleNamespace(print_log=lambda *args: None),
                     is_module_wrapper=lambda module: False, get_dist_info=lambda: (0, 1))
    exec(compile(ast.fix_missing_locations(ast.Module(
        body=[future] + [nodes[name] for name in names], type_ignores=[])), str(path), "exec"), namespace)
    return namespace


@unittest.skipUnless(_NATIVE.is_dir() and importlib.util.find_spec("torch") is not None,
                     "Installed MindDrive source and Torch are needed")
class MemoryMappedCheckpointTests(unittest.TestCase):
    def setUp(self):
        import torch
        self.torch = torch
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "main.pth"
        self.calls = []
        self.original_torch_load = torch.load

        def tracked_load(source, *args, mmap=None, **kwargs):
            self.calls.append(dict(source=source, mmap=mmap, kwargs=kwargs))
            return self.original_torch_load(source, *args, mmap=mmap, **kwargs)

        self.native = _native_checkpoint_namespace(SimpleNamespace(load=tracked_load))

    def fixture(self):
        torch = self.torch
        def migrate(head, state, prefix, metadata, *args):
            if metadata.get("version", 0) < 2:
                for key in list(state):
                    if ".self_attn." in key:
                        state[key.replace(".self_attn.", ".attentions.0.")] = state.pop(key)
            return torch.nn.Module._load_from_state_dict(head, state, prefix, metadata, *args)
        model = torch.nn.Module()
        for name, class_name in (("pts_bbox_head", "MinddriveHead"), ("map_head", "MinddriveHeadM")):
            model.add_module(name, type(class_name, (torch.nn.Module,), {"_load_from_state_dict": migrate})())
        checkpoint = OrderedDict()
        keys = ["pts_bbox_head.transformer.attentions.0.weight", "map_head.transformer.attentions.0.weight"]
        keys += ["lm_head.base_model.model.model.layers.0.self_attn.q_proj." + suffix for suffix in
                 ("base_layer.weight", "lora_A.action_expert.weight", "lora_B.action_expert.weight",
                  "lora_A.decision_expert.weight", "lora_B.decision_expert.weight")]
        for index, key in enumerate(keys):
            *parts, name = key.split(".")
            module = model
            for part in parts:
                if part not in module._modules:
                    module.add_module(part, torch.nn.Module())
                module = module._modules[part]
            dtype = torch.float16 if index % 2 else torch.float32
            module.register_parameter(name, torch.nn.Parameter(torch.zeros(2, dtype=dtype), requires_grad=False))
            source_key = key.replace(".attentions.0.", ".self_attn.") if index < 2 else key
            checkpoint[source_key] = torch.tensor([index + .25, index + .5], dtype=dtype)
        checkpoint._metadata = OrderedDict()
        return model, {"state_dict": checkpoint, "meta": {"sentinel": "unchanged"}}

    def test_real_tensors_match_native_load_and_private_mapping_preserves_checkpoint(self):
        model, payload = self.fixture()
        self.torch.save(payload, self.path)
        before = self.path.read_bytes()
        reference, _ = self.fixture()
        original = self.native["load_checkpoint"]
        registry = self.native["CheckpointLoader"]
        local = registry._schemes[""]
        with isolated_head_migrations(reference):
            original(reference, str(self.path), map_location="cpu", strict=True)
        module = SimpleNamespace(load_checkpoint=original)
        install_minddrive_checkpoint_guard(module)
        checkpoint = module.load_checkpoint(model, str(self.path), map_location="cpu", strict=True)
        self.assertEqual([call["mmap"] for call in self.calls], [None, True])
        self.assertEqual(checkpoint["meta"], payload["meta"])
        for key, value in reference.state_dict().items():
            actual = model.state_dict()[key]
            self.assertEqual(actual.dtype, value.dtype, key)
            self.assertTrue(self.torch.equal(actual, value), key)
        self.assertEqual(model._pcla_minddrive_checkpoint_guard["memory_mapping"]["status"], "applied")
        self.assertIs(module.load_checkpoint, original)
        self.assertIs(registry._schemes[""], local)
        self.assertIs(self.torch.load, self.original_torch_load)
        self.assertNotIn("_load_from_state_dict", vars(model.pts_bbox_head))
        # The returned mmap-backed storage remains valid after hooks are gone;
        # private mappings must never write modifications into the checkpoint.
        next(iter(checkpoint["state_dict"].values())).add_(1)
        self.assertEqual(self.path.read_bytes(), before)

    def test_legacy_format_falls_back_explicitly_with_same_weights(self):
        model, payload = self.fixture()
        self.torch.save(payload, self.path, _use_new_zipfile_serialization=False)
        module = SimpleNamespace(load_checkpoint=self.native["load_checkpoint"])
        install_minddrive_checkpoint_guard(module)
        with self.assertWarnsRegex(RuntimeWarning, "non-ZIP"):
            module.load_checkpoint(model, str(self.path), map_location="cpu", strict=True)
        self.assertEqual(self.calls[0]["mmap"], None)
        self.assertEqual(model._pcla_minddrive_checkpoint_guard["memory_mapping"]["status"], "native_fallback")

    def test_private_loader_maps_only_the_selected_main_checkpoint(self):
        model, payload = self.fixture()
        self.torch.save(payload, self.path)
        other = self.path.with_name("other.pth")
        self.torch.save(payload, other)
        loader, audit = _memory_mapped_loader(self.native["load_checkpoint"], self.path)
        with isolated_head_migrations(model):
            loader(model, str(other), map_location="cpu", strict=True)
        self.assertEqual(self.calls[0]["mmap"], None)
        self.assertEqual(audit["status"], "prepared")
        with isolated_head_migrations(model):
            loader(model, str(self.path), map_location="cpu", strict=True)
        self.assertEqual(self.calls[1]["mmap"], True)
        self.assertEqual(audit["status"], "applied")

    def test_unsupported_torch_signature_falls_back_without_trying_mmap(self):
        _, payload = self.fixture()
        self.torch.save(payload, self.path)
        def old_load(source, map_location=None):
            self.fail("Capability inspection must not load tensors")
        native = _native_checkpoint_namespace(SimpleNamespace(load=old_load))
        with self.assertWarnsRegex(RuntimeWarning, "does not expose mmap"):
            loader, audit = _memory_mapped_loader(native["load_checkpoint"], self.path)
        self.assertIs(loader, native["load_checkpoint"])
        self.assertEqual(audit["status"], "native_fallback")

    def test_failed_mmap_does_not_retry_or_leave_bindings_changed(self):
        model, payload = self.fixture()
        self.torch.save(payload, self.path)
        failure = RuntimeError("mmap failed")
        calls = []
        def failed_load(source, *, mmap=None, **kwargs):
            calls.append(mmap)
            raise failure
        native = _native_checkpoint_namespace(SimpleNamespace(load=failed_load))
        original = native["load_checkpoint"]
        local = native["CheckpointLoader"]._schemes[""]
        module = SimpleNamespace(load_checkpoint=original)
        install_minddrive_checkpoint_guard(module)
        with self.assertRaises(RuntimeError) as caught:
            module.load_checkpoint(model, str(self.path), map_location="cpu")
        self.assertIs(caught.exception, failure)
        self.assertEqual(calls, [True])
        self.assertIs(module.load_checkpoint, original)
        self.assertIs(native["CheckpointLoader"]._schemes[""], local)
        self.assertNotIn("_load_from_state_dict", vars(model.pts_bbox_head))
        self.assertNotIn("_load_from_state_dict", vars(model.map_head))


@unittest.skipUnless(_NATIVE.is_dir()
                     and (_NATIVE / "utils/minddrive_checkpoint.py").is_file()
                     and importlib.util.find_spec("torch") is not None,
                     "Installed strict MindDrive loader and Torch are needed")
class InstalledStrictMinddriveCheckpointTests(unittest.TestCase):
    def setUp(self):
        import torch
        self.torch = torch
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "tiny-driving-checkpoint.pth"
        diagnostics = patch.dict(os.environ, {"PCLA_DIAGNOSTICS_DIR": str(Path(self.temp.name) / "diagnostics")})
        diagnostics.start()
        self.addCleanup(diagnostics.stop)

        # Execute the actual installed IO/strict-loader source with its real
        # recursive loader, bypassing only CUDA/MMCV package initialization.
        io_path = _NATIVE.parents[2] / "pcla_functions/checkpoint_io.py"
        spec = importlib.util.spec_from_file_location("pcla_checkpoint_io_for_tests", io_path)
        native_io = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(native_io)
        source = _NATIVE / "utils/minddrive_checkpoint.py"
        tree = ast.parse(source.read_text(encoding="utf-8"))
        tree.body = [node for node in tree.body
                     if not (isinstance(node, ast.ImportFrom)
                             and node.module in {"pcla_functions.checkpoint_io", "checkpoint"})]
        namespace = {"load_local_checkpoint": native_io.load_local_checkpoint,
                     "load_state_dict": _native_checkpoint_namespace(torch)["load_state_dict"]}
        exec(compile(tree, str(source), "exec"), namespace)
        self.original = namespace["load_minddrive_checkpoint"]
        self.prefix = namespace["_QWEN_ROOT"]

    def fixture(self):
        torch = self.torch
        model = torch.nn.Module()
        node = model
        for name in self.prefix.rstrip(".").split("."):
            child = torch.nn.Module()
            node.add_module(name, child)
            node = child
        node.action_expert = torch.nn.Linear(2, 2, bias=False)
        node.rotary_emb = torch.nn.Module()
        node.rotary_emb.register_buffer("inv_freq", torch.tensor([1.0, 0.01]), persistent=False)
        return model

    def test_real_strict_loader_preserves_weights_rotary_validation_and_diagnostics(self):
        torch = self.torch
        model = self.fixture()
        weight = self.prefix + "action_expert.weight"
        rotary = self.prefix + "layers.0.self_attn.rotary_emb.inv_freq"
        expected = torch.full((2, 2), 4.0)
        state = OrderedDict([("module." + weight, expected),
                             ("module." + rotary, torch.tensor([1.0, 0.01]))])
        torch.save({"state_dict": state}, self.path)
        before = self.path.read_bytes()
        module = SimpleNamespace(load_minddrive_checkpoint=self.original)
        install_minddrive_checkpoint_guard(module)
        with contextlib.redirect_stdout(io.StringIO()), patch.object(torch, "load", wraps=torch.load) as disk_load:
            report = module.load_minddrive_checkpoint(model, self.path)
        self.assertTrue(disk_load.call_args.kwargs["mmap"])
        self.assertEqual(disk_load.call_args.kwargs["map_location"], "cpu")
        self.assertIs(report, model.pcla_checkpoint_report)
        self.assertEqual(report["status"], "PASS")
        self.assertEqual(report["missing_count"], 0)
        self.assertEqual(report["unexpected_count"], 0)
        self.assertEqual(report["mapped_count"], 2)
        self.assertEqual(report["regenerated_rotary_keys"], [rotary])
        self.assertTrue(torch.equal(model.get_parameter(weight), expected))
        self.assertEqual(model._pcla_minddrive_checkpoint_guard["checkpoint_report"], report)
        self.assertIsNot(model._pcla_minddrive_checkpoint_guard["checkpoint_report"], report)
        self.assertIs(module.load_minddrive_checkpoint, self.original)
        self.assertEqual(self.path.read_bytes(), before)
        self.assertTrue((Path(self.temp.name) / "diagnostics/checkpoint_load.json").is_file())

    def test_real_checkpoint_faults_abort_and_leave_native_error_report(self):
        torch = self.torch
        for fault in ("missing_weight", "unexpected_weight", "weight_shape", "rotary_values"):
            with self.subTest(fault=fault):
                model = self.fixture()
                state = model.state_dict()
                weight = self.prefix + "action_expert.weight"
                if fault == "missing_weight":
                    del state[weight]
                elif fault == "unexpected_weight":
                    state[self.prefix + "wrong_expert.weight"] = torch.zeros(2, 2)
                elif fault == "weight_shape":
                    state[weight] = torch.zeros(3, 3)
                else:
                    state[self.prefix + "layers.0.self_attn.rotary_emb.inv_freq"] = torch.zeros(2)
                torch.save({"state_dict": state}, self.path)
                legacy = Mock(side_effect=AssertionError("must not retry strict failures"))
                module = SimpleNamespace(load_minddrive_checkpoint=self.original, load_checkpoint=legacy)
                install_minddrive_checkpoint_guard(module)
                with self.assertRaises(RuntimeError) as raised:
                    module.load_minddrive_checkpoint(model, self.path)
                report = model.pcla_checkpoint_report
                self.assertEqual(report["status"], "ERROR")
                self.assertEqual(report["error"], str(raised.exception))
                if fault == "missing_weight":
                    self.assertEqual(report["missing_count"], 1)
                    self.assertEqual(report["missing_keys"], [weight])
                self.assertFalse(hasattr(model, "_pcla_minddrive_checkpoint_guard"))
                self.assertIs(module.load_minddrive_checkpoint, self.original)
                legacy.assert_not_called()


if __name__ == "__main__":
    unittest.main()
