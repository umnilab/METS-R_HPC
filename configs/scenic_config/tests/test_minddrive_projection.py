"""Actual native decision-method comparisons with tiny CPU Torch tensors."""
import ast
from contextlib import contextmanager
import copy
import gc
import importlib.util
import inspect
import os
from pathlib import Path
import tempfile
import textwrap
from types import SimpleNamespace
from typing import Optional
import unittest
import weakref
from unittest.mock import Mock, patch

from scenic_integration.minddrive_projection import (
    MODE_ENV, _release_validation_cache, install_minddrive_projection,
)
from scenic_integration import minddrive_projection as projection_module


_ROOTS = [Path(value) for value in (os.environ.get("PCLA_HOME"), "D:/git/PCLA", "/mnt/d/git/PCLA") if value]
_NATIVE = next((root / "pcla_agents/minddrive/mmcv/utils/llava_qwen.py" for root in _ROOTS
                if (root / "pcla_agents/minddrive/mmcv/utils/llava_qwen.py").is_file()),
               Path("missing_minddrive_projection_source"))


class NativeProjectionModeTests(unittest.TestCase):
    def test_native_mode_needs_no_model_and_does_not_modify_environment(self):
        contract = dict(selector="minddrive_3b")
        with patch.dict(os.environ, {}, clear=True):
            restore = install_minddrive_projection(SimpleNamespace(), contract)
            self.assertNotIn(MODE_ENV, os.environ)
        self.assertEqual(contract["decision_projection"]["mode"], "native")
        restore()

    def test_other_agents_ignore_minddrive_profile_and_invalid_modes_fail(self):
        contract = dict(selector="tfv6_visiononly")
        with patch.dict(os.environ, {MODE_ENV: "invalid"}):
            install_minddrive_projection(SimpleNamespace(), contract)
        self.assertNotIn("decision_projection", contract)
        with self.assertRaisesRegex(ValueError, MODE_ENV):
            install_minddrive_projection(SimpleNamespace(), dict(selector="minddrive_3b"), mode="invalid")


class CacheReleaseTests(unittest.TestCase):
    """Exercise CUDA orchestration with a fake interface, never a GPU."""

    def fixture(self, backend="native"):
        class Device:
            type = "cuda"
            def __str__(self):
                return "cuda:3"
        device = Device()

        class Cuda:
            def __init__(self):
                self.current = "cuda:0"
                self.events = []
                self.releases = 0

            @contextmanager
            def device(self, actual):
                previous = self.current
                self.current = actual
                self.events.append(("enter", actual))
                try:
                    yield
                finally:
                    self.current = previous
                    self.events.append(("exit", previous))

            def get_allocator_backend(self):
                return backend

            def synchronize(self, actual):
                self.events.append(("synchronize", actual))

            def memory_allocated(self, actual):
                self.events.append(("allocated", actual))
                return 100

            def memory_reserved(self, actual):
                self.events.append(("reserved", actual))
                return 120 if self.releases else 500

            def memory_stats(self, actual):
                self.events.append(("stats", actual))
                return {"inactive_split_bytes.all.current": 10 if self.releases else 20}

            def empty_cache(self):
                self.events.append(("empty_cache", self.current))
                self.releases += 1

        cuda = Cuda()
        torch = SimpleNamespace(__version__="fixture", version=SimpleNamespace(cuda="fixture_cuda"), cuda=cuda)
        result = (SimpleNamespace(device=device), object(), object())
        audit = dict(validation=dict(status="passed"), cache_release=dict(status="pending", attempts=0, release_calls=0))
        return torch, cuda, device, result, audit

    def test_once_only_uses_result_device_and_records_memory_without_changing_result(self):
        torch, cuda, device, result, audit = self.fixture()
        original = tuple(result)
        _release_validation_cache(torch, audit, result)
        events = list(cuda.events)
        _release_validation_cache(torch, audit, result)
        self.assertEqual(cuda.events, events)
        self.assertEqual(cuda.releases, 1)
        self.assertEqual(cuda.current, "cuda:0")
        self.assertTrue(all(actual is device for name, actual in events if name != "exit"))
        self.assertTrue(all(a is b for a, b in zip(original, result)))
        record = audit["cache_release"]
        self.assertEqual(record["status"], "completed")
        self.assertEqual(record["result_device"], "cuda:3")
        self.assertEqual(record["torch_version"], "fixture")
        self.assertEqual(record["allocator_backend"], "native")
        self.assertEqual(record["before"], dict(allocated_bytes=100, reserved_bytes=500, inactive_split_bytes=20))
        self.assertEqual(record["after"], dict(allocated_bytes=100, reserved_bytes=120, inactive_split_bytes=10))
        self.assertEqual(record["reserved_bytes_released"], 380)
        self.assertGreaterEqual(record["elapsed_ms"], 0)

    def test_non_native_backend_marks_split_stat_unavailable(self):
        torch, cuda, _, result, audit = self.fixture(backend="cudaMallocAsync")
        _release_validation_cache(torch, audit, result)
        self.assertEqual(cuda.releases, 1)
        self.assertFalse(audit["cache_release"]["inactive_split_applicable"])
        self.assertIsNone(audit["cache_release"]["before"]["inactive_split_bytes"])
        self.assertFalse(any(name == "stats" for name, _ in cuda.events))

    def test_cpu_or_unpassed_validation_does_not_touch_cuda(self):
        for status, cpu in (("pending", False), ("failed", False), ("passed", True)):
            with self.subTest(status=status, cpu=cpu):
                torch, cuda, _, result, audit = self.fixture()
                audit["validation"]["status"] = status
                if cpu:
                    result[0].device = SimpleNamespace(type="cpu")
                _release_validation_cache(torch, audit, result)
                self.assertEqual(cuda.events, [])
                self.assertEqual(cuda.releases, 0)
                self.assertEqual(audit["cache_release"]["status"], "skipped_non_cuda" if cpu else "pending")

    def test_nonfatal_cleanup_and_stats_failures_are_recorded_once_and_context_restored(self):
        for name in ("get_allocator_backend", "memory_allocated", "memory_stats", "empty_cache"):
            with self.subTest(name=name):
                torch, cuda, _, result, audit = self.fixture()
                error_type = AttributeError if name == "empty_cache" else RuntimeError
                failed = Mock(side_effect=error_type("cleanup problem " + "x" * 400))
                setattr(cuda, name, failed)
                original = tuple(result)
                _release_validation_cache(torch, audit, result)
                _release_validation_cache(torch, audit, result)
                self.assertEqual(failed.call_count, 1)
                self.assertEqual(cuda.current, "cuda:0")
                self.assertEqual(audit["cache_release"]["status"], "failed")
                self.assertEqual(audit["cache_release"]["error_type"], error_type.__name__)
                self.assertFalse(audit["cache_release"]["error_propagated"])
                self.assertLessEqual(len(audit["cache_release"]["error"]), 240)
                self.assertTrue(all(a is b for a, b in zip(original, result)))

    def test_cuda_execution_faults_propagate_with_explicit_failure_evidence(self):
        for name in ("synchronize", "empty_cache", "memory_stats"):
            with self.subTest(name=name):
                torch, cuda, _, result, audit = self.fixture()
                failure = RuntimeError("CUDA error: an illegal memory access was encountered")
                failed = Mock(side_effect=failure)
                setattr(cuda, name, failed)
                with self.assertRaises(RuntimeError) as caught:
                    _release_validation_cache(torch, audit, result)
                self.assertIs(caught.exception, failure)
                self.assertEqual(cuda.current, "cuda:0")
                self.assertEqual(audit["cache_release"]["status"], "failed_fatal")
                self.assertTrue(audit["cache_release"]["error_propagated"])
                _release_validation_cache(torch, audit, result)
                self.assertEqual(failed.call_count, 1)

    def test_post_release_stat_failure_is_not_retried(self):
        torch, cuda, _, result, audit = self.fixture()
        original = cuda.memory_reserved
        cuda.memory_reserved = lambda actual: (_ for _ in ()).throw(RuntimeError("after release")) if cuda.releases else original(actual)
        _release_validation_cache(torch, audit, result)
        _release_validation_cache(torch, audit, result)
        self.assertEqual(cuda.releases, 1)
        self.assertEqual(audit["cache_release"]["status"], "failed")
        self.assertEqual(audit["cache_release"]["before"]["reserved_bytes"], 500)

    def test_interrupt_propagates_and_restores_device_context(self):
        torch, cuda, _, result, audit = self.fixture()
        cuda.empty_cache = Mock(side_effect=KeyboardInterrupt())
        with self.assertRaises(KeyboardInterrupt):
            _release_validation_cache(torch, audit, result)
        self.assertEqual(cuda.current, "cuda:0")
        self.assertEqual(audit["cache_release"]["status"], "attempted")


@unittest.skipUnless(_NATIVE.is_file() and importlib.util.find_spec("torch"),
                     "Installed MindDrive source and Torch required")
class InstalledProjectionTests(unittest.TestCase):
    def setUp(self):
        import torch
        import torch.nn.functional as functional
        self.torch = torch
        self.namespace = dict(torch=torch, F=functional, Optional=Optional)
        tree = ast.parse(_NATIVE.read_text(encoding="utf-8"))
        cls = next(node for node in tree.body if isinstance(node, ast.ClassDef)
                   and node.name == "LlavaQwen2ForCausalLM")
        self.node = next(node for node in cls.body if isinstance(node, ast.FunctionDef)
                         and node.name == "inference_action_distribution")
        self.native = self.compile_native(self.node)

    def compile_native(self, node, filename=None):
        namespace = dict(self.namespace)
        module = ast.parse("class LlavaQwen2ForCausalLM:\n    pass\n")
        module.body[0].body = [copy.deepcopy(node)]
        module = ast.fix_missing_locations(module)
        exec(compile(module, str(filename or _NATIVE), "exec", dont_inherit=True), namespace)
        return namespace["LlavaQwen2ForCausalLM"].inference_action_distribution

    def fixture(self, *, tokens=17, dtype=None, method=None):
        torch = self.torch
        dtype = dtype or torch.float32
        generator = torch.Generator().manual_seed(173)
        embeddings = torch.randn((1, tokens, 8), generator=generator, dtype=torch.float32).to(dtype)
        embeddings.requires_grad_()
        new_ids = torch.arange(tokens).reshape(1, tokens)
        input_ids = torch.arange(3).reshape(1, 3)
        position_ids = torch.arange(tokens).reshape(1, tokens)
        attention_mask = torch.ones((1, tokens), dtype=torch.int64)
        images = object()
        image_sizes = [(16, 9)]
        backbone = Mock(return_value=(embeddings,))
        backbone.embed_tokens = Mock(return_value=embeddings)
        owner_type = type("LlavaQwen2ForCausalLM", (),
                          {"inference_action_distribution": method or self.native})
        owner = owner_type()
        owner.model = backbone
        owner.get_model = lambda: backbone
        owner.lm_head = torch.nn.Linear(8, 31, bias=False, dtype=dtype)
        with torch.no_grad():
            owner.lm_head.weight.copy_(torch.randn((31, 8), generator=generator).to(dtype))
        owner.config = SimpleNamespace(output_attentions=False, output_hidden_states=False,
                                       use_return_dict=True, meta_action_token_idx=[1, 4, 7, 12, 17, 23, 29])
        owner.prepare_inputs_labels_for_multimodal = Mock(return_value=(
            None, position_ids, attention_mask, None, embeddings, None, new_ids))
        owner.forward_rl = object()
        owner.inference_waypoints = object()
        # PeftModel delegates this native method to its bound base-model owner.
        class PeftLikeProxy:
            def __getattr__(self, name):
                return getattr(owner, name)
        host = SimpleNamespace(agent_instance=SimpleNamespace(model=SimpleNamespace(lm_head=PeftLikeProxy())),
                               cleanup=Mock(return_value="cleaned"))
        kwargs = dict(inputs=input_ids, images=images, image_sizes=image_sizes,
                      position_ids=position_ids, attention_mask=attention_mask, max_new_tokens=320)
        return host, owner, embeddings, new_ids, kwargs

    def test_actual_native_float32_and_bfloat16_action_probabilities_and_payloads_match(self):
        torch = self.torch
        for dtype in (torch.float32, torch.bfloat16):
            for tokens in (2, 3, 17, 600):
                with self.subTest(dtype=dtype, tokens=tokens):
                    host, owner, embeddings, new_ids, kwargs = self.fixture(tokens=tokens, dtype=dtype)
                    reference = owner.inference_action_distribution(**kwargs)
                    expected_weights = owner.lm_head.weight.detach().clone()
                    embedding_before = embeddings.detach().clone()
                    native_calls = owner.model.call_args
                    training_method, waypoint_method = owner.forward_rl, owner.inference_waypoints
                    head_forward = owner.lm_head.forward.__func__
                    contract = dict(selector="minddrive_3b")
                    restore = install_minddrive_projection(host, contract, mode="last_two_tokens")
                    try:
                        # Pure observation registered after the compatibility guard.
                        projected_shapes = []
                        hook = owner.lm_head.register_forward_pre_hook(
                            lambda module, args: projected_shapes.append(tuple(args[0].shape)))
                        try:
                            actual = host.agent_instance.model.lm_head.inference_action_distribution(**kwargs)
                        finally:
                            hook.remove()
                        self.assertEqual(projected_shapes, [(1, 2, 8)])
                        tolerance = dict(rtol=1e-5, atol=2e-6) if dtype == torch.float32 else dict(rtol=.02, atol=.03125)
                        torch.testing.assert_close(actual[0], reference[0], **tolerance)
                        self.assertTrue(torch.equal(actual[0].argmax(-1), reference[0].argmax(-1)))
                        self.assertEqual(tuple(actual[0].shape), (1, 7))
                        self.assertIs(actual[1], embeddings)
                        self.assertIs(actual[2], new_ids)
                        self.assertFalse(actual[0].requires_grad)
                        for name, value in native_calls.kwargs.items():
                            self.assertIs(owner.model.call_args.kwargs[name], value)
                        torch.testing.assert_close(owner.lm_head.weight, expected_weights, rtol=0, atol=0)
                        torch.testing.assert_close(embeddings, embedding_before, rtol=0, atol=0)
                        self.assertIs(owner.forward_rl, training_method)
                        self.assertIs(owner.inference_waypoints, waypoint_method)
                        self.assertIs(owner.lm_head.forward.__func__, head_forward)
                        outside = owner.lm_head(embeddings)
                        self.assertEqual(tuple(outside.shape), (1, tokens, 31))
                        self.assertTrue(outside.requires_grad)
                        audit = contract["decision_projection"]
                        self.assertEqual(audit["optimized_calls"], 1)
                        self.assertEqual(audit["last_embedding_shape"], [1, tokens, 8])
                        self.assertEqual(audit["vocabulary_projection"], "full")
                    finally:
                        restore()

    def test_native_failure_identity_and_no_grad_restoration(self):
        host, owner, _, _, kwargs = self.fixture()
        failure = RuntimeError("native backbone failed")
        owner.model.side_effect = failure
        contract = dict(selector="minddrive_3b")
        restore = install_minddrive_projection(host, contract, mode="last_two_tokens")
        try:
            before_grad = self.torch.is_grad_enabled()
            with self.assertRaises(RuntimeError) as caught:
                owner.inference_action_distribution(**kwargs)
            self.assertIs(caught.exception, failure)
            self.assertEqual(self.torch.is_grad_enabled(), before_grad)
            self.assertEqual(contract["decision_projection"]["failed_calls"], 1)
        finally:
            restore()

    def test_validation_compares_same_states_once_and_falls_back_to_cpu_timing(self):
        for dtype in (self.torch.float32, self.torch.bfloat16):
            with self.subTest(dtype=dtype):
                host, owner, embeddings, ids, kwargs = self.fixture(tokens=17, dtype=dtype)
                reference = owner.inference_action_distribution(**kwargs)
                contract = dict(selector="minddrive_3b")
                restore = install_minddrive_projection(host, contract, mode="last_two_tokens_validate")
                states = []
                hook = owner.lm_head.register_forward_pre_hook(lambda module, args: states.append(args[0]))
                try:
                    actual = owner.inference_action_distribution(**kwargs)
                    self.assertEqual([list(value.shape) for value in states], [[1, 17, 8], [1, 2, 8]])
                    self.assertIs(states[0], embeddings)
                    self.assertEqual(states[1].untyped_storage().data_ptr(), embeddings.untyped_storage().data_ptr())
                    self.assertIs(actual[1], embeddings)
                    self.assertIs(actual[2], ids)
                    self.assertTrue(self.torch.equal(actual[0].argmax(-1), reference[0].argmax(-1)))
                    owner.inference_action_distribution(**kwargs)
                    self.assertEqual(len(states), 3)
                    self.assertEqual(list(states[-1].shape), [1, 2, 8])
                    audit = contract["decision_projection"]["validation"]
                    self.assertEqual(audit["status"], "passed")
                    self.assertEqual(audit["comparisons"], 1)
                    self.assertEqual(audit["action_count"], 7)
                    self.assertEqual(audit["timing"], "cpu_wall")
                    self.assertEqual(audit["device"], "cpu")
                    self.assertTrue(audit["native_finite"] and audit["optimized_finite"])
                    self.assertGreaterEqual(audit["native_head_ms"], 0)
                    self.assertGreaterEqual(audit["optimized_head_ms"], 0)
                    self.assertEqual(owner.model.call_count, 3)  # reference and two decisions, no duplicated backbone
                finally:
                    hook.remove()
                    restore()

    def test_release_mode_keeps_actual_native_results_and_releases_logits_before_cleanup(self):
        for dtype in (self.torch.float32, self.torch.bfloat16):
            with self.subTest(dtype=dtype):
                host, owner, embeddings, ids, kwargs = self.fixture(tokens=581, dtype=dtype)
                reference = owner.inference_action_distribution(**kwargs)
                weights = owner.lm_head.weight.detach().clone()
                audit = dict(selector="minddrive_3b")
                original_compile = projection_module._compile_projection
                returned = []
                refs, shapes, lifetimes = [], [], []

                def capture_compile(*args, **kw):
                    method, source_hash = original_compile(*args, **kw)
                    def capture(*call_args, **call_kw):
                        result = method(*call_args, **call_kw)
                        returned.append(result)
                        return result
                    return capture, source_hash

                original_release = projection_module._release_validation_cache
                def inspect_release(torch, contract, result):
                    lifetimes.append([value() is None for value in refs])
                    original_release(torch, contract, result)

                with patch.object(projection_module, "_compile_projection", side_effect=capture_compile):
                    restore = install_minddrive_projection(host, audit, mode="last_two_tokens_validate_release_cache")
                def capture_head(module, args, result):
                    shapes.append(list(result.shape))
                    refs.append(weakref.ref(result))
                hook = owner.lm_head.register_forward_hook(capture_head)
                try:
                    with patch.object(projection_module, "_release_validation_cache", side_effect=inspect_release), \
                            patch.object(self.torch.cuda, "empty_cache", side_effect=AssertionError("CPU must not evict")):
                        actual = owner.inference_action_distribution(**kwargs)
                        repeated = owner.inference_action_distribution(**kwargs)
                    self.assertIs(actual, returned[0])
                    self.assertIs(repeated, returned[1])
                    self.assertIs(actual[1], embeddings)
                    self.assertIs(actual[2], ids)
                    self.assertEqual(shapes, [[1, 581, 31], [1, 2, 31], [1, 2, 31]])
                    self.assertEqual(lifetimes, [[True, True], [True, True, True]])
                    self.torch.testing.assert_close(actual[0], reference[0], rtol=.02 if dtype == self.torch.bfloat16 else 1e-5,
                                                    atol=.03125 if dtype == self.torch.bfloat16 else 2e-6)
                    self.assertTrue(self.torch.equal(actual[0].argmax(-1), reference[0].argmax(-1)))
                    self.assertTrue(self.torch.equal(weights, owner.lm_head.weight))
                    self.assertEqual(audit["decision_projection"]["validation"]["comparisons"], 1)
                    self.assertEqual(audit["decision_projection"]["cache_release"]["status"], "skipped_non_cuda")
                    self.assertEqual(audit["decision_projection"]["cache_release"]["release_calls"], 0)
                finally:
                    hook.remove()
                    restore()

    def test_existing_modes_and_failed_native_calls_do_not_release_cache(self):
        for mode in ("native", "last_two_tokens", "last_two_tokens_validate", "last_two_tokens_validate_release_cache"):
            for failure in (False, True):
                if mode == "last_two_tokens_validate_release_cache" and not failure:
                    continue
                with self.subTest(mode=mode, failure=failure):
                    host, owner, _, _, kwargs = self.fixture()
                    native_failure = RuntimeError("native backbone failure")
                    if failure:
                        owner.model.side_effect = native_failure
                    restore = install_minddrive_projection(host, dict(selector="minddrive_3b"), mode=mode)
                    try:
                        with patch.object(projection_module, "_release_validation_cache") as release:
                            if failure:
                                with self.assertRaises(RuntimeError) as caught:
                                    owner.inference_action_distribution(**kwargs)
                                self.assertIs(caught.exception, native_failure)
                            else:
                                owner.inference_action_distribution(**kwargs)
                            release.assert_not_called()
                    finally:
                        restore()

    def test_validation_nonfinite_or_changed_decision_fails_and_restores(self):
        for mode, defect in ((mode, defect) for mode in ("last_two_tokens_validate", "last_two_tokens_validate_release_cache")
                             for defect in ("nonfinite", "different_action")):
            with self.subTest(mode=mode, defect=defect):
                host, owner, _, _, kwargs = self.fixture(tokens=17)
                native_method = owner.inference_action_distribution
                cleanup = host.cleanup
                contract = dict(selector="minddrive_3b")
                restore = install_minddrive_projection(host, contract, mode=mode)

                def corrupt(module, args, output):
                    if args[0].shape[1] == 2:
                        output = output.clone()
                        if defect == "nonfinite":
                            output[:] = float("nan")
                        else:
                            output[:, -2, owner.config.meta_action_token_idx[0]] = 10000
                    return output

                hook = owner.lm_head.register_forward_hook(corrupt)
                try:
                    with self.assertRaisesRegex(RuntimeError, "same-tensor projection validation failed"):
                        owner.inference_action_distribution(**kwargs)
                    audit = contract["decision_projection"]
                    self.assertEqual(audit["failed_calls"], 1)
                    self.assertEqual(audit["validation"]["status"], "failed")
                    self.assertFalse(audit["active"])
                    if mode == "last_two_tokens_validate_release_cache":
                        self.assertEqual(audit["cache_release"]["release_calls"], 0)
                        self.assertEqual(audit["cache_release"]["status"], "pending")
                    self.assertEqual(owner.inference_action_distribution, native_method)
                    self.assertIs(host.cleanup, cleanup)
                finally:
                    hook.remove()
                    restore()

    def test_release_mode_audit_and_retained_wrapper_do_not_keep_cleaned_model_alive(self):
        host, owner, _, _, kwargs = self.fixture()
        contract = dict(selector="minddrive_3b")
        restore = install_minddrive_projection(host, contract, mode="last_two_tokens_validate_release_cache")
        retained = owner.inference_action_distribution
        owner.inference_action_distribution(**kwargs)
        host.cleanup(destroy_vehicle=False)
        host.agent_instance = None
        owner_ref = weakref.ref(owner)
        del owner
        gc.collect()
        self.assertIsNone(owner_ref())
        self.assertEqual(contract["decision_projection"]["cache_release"]["status"], "skipped_non_cuda")
        restore()
        with self.assertRaisesRegex(RuntimeError, "model has already been released"):
            retained()

    def test_native_short_input_and_unsupported_embedding_errors_remain(self):
        for tokens, extra in ((1, {}), (17, {"inputs_embeds": "forbidden"})):
            with self.subTest(tokens=tokens):
                host, owner, _, _, kwargs = self.fixture(tokens=tokens)
                kwargs.update(extra)
                with self.assertRaises(Exception) as reference:
                    owner.inference_action_distribution(**kwargs)
                restore = install_minddrive_projection(host, dict(selector="minddrive_05b"), mode="last_two_tokens")
                try:
                    with self.assertRaises(type(reference.exception)) as actual:
                        owner.inference_action_distribution(**kwargs)
                    self.assertEqual(str(actual.exception), str(reference.exception))
                finally:
                    restore()

    def test_source_change_fails_before_any_instance_mutation(self):
        source = textwrap.dedent(inspect.getsource(inspect.unwrap(self.native)))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "changed_native.py"
            path.write_text(source.replace("output_logits[:, -2, :]", "output_logits[:, -1, :]"), encoding="utf-8")
            node = ast.parse(path.read_text(encoding="utf-8")).body[0]
            host, owner, _, _, _ = self.fixture(method=self.compile_native(node, path))
            original = owner.inference_action_distribution
            cleanup = host.cleanup
            contract = dict(selector="minddrive_3b")
            with self.assertRaisesRegex(RuntimeError, "source; expected AST"):
                install_minddrive_projection(host, contract, mode="last_two_tokens")
            self.assertEqual(owner.inference_action_distribution, original)
            self.assertIs(host.cleanup, cleanup)
            self.assertNotIn("decision_projection", contract)

    def test_changed_live_code_cannot_pass_using_unchanged_file_source(self):
        changed = copy.deepcopy(self.node)
        assignment = next(statement for statement in changed.body if isinstance(statement, ast.Assign)
                          and isinstance(statement.targets[0], ast.Name)
                          and statement.targets[0].id == "output_logits")
        assignment.value.args[0] = ast.copy_location(ast.parse("hidden_states + 1", mode="eval").body,
                                                   assignment.value.args[0])
        host, owner, _, _, _ = self.fixture(method=self.compile_native(changed))
        with self.assertRaisesRegex(RuntimeError, "live bytecode differs"):
            install_minddrive_projection(host, dict(selector="minddrive_3b"), mode="last_two_tokens")
        self.assertNotIn("inference_action_distribution", vars(owner))

    def test_custom_head_and_preexisting_head_hooks_are_rejected(self):
        host, owner, _, _, _ = self.fixture()
        hook = owner.lm_head.register_forward_hook(lambda module, args, output: output)
        try:
            with self.assertRaisesRegex(RuntimeError, "custom hooks"):
                install_minddrive_projection(host, dict(selector="minddrive_3b"), mode="last_two_tokens")
        finally:
            hook.remove()
        owner.lm_head = self.torch.nn.Sequential(owner.lm_head)
        with self.assertRaisesRegex(RuntimeError, "torch.nn.Linear"):
            install_minddrive_projection(host, dict(selector="minddrive_3b"), mode="last_two_tokens")

    def test_instance_replacement_of_linear_forward_is_rejected(self):
        host, owner, _, _, _ = self.fixture()
        native_forward = owner.lm_head.forward
        owner.lm_head.forward = lambda states: native_forward(states)
        with self.assertRaisesRegex(RuntimeError, "forward has been replaced"):
            install_minddrive_projection(host, dict(selector="minddrive_3b"), mode="last_two_tokens_validate")
        self.assertNotIn("inference_action_distribution", vars(owner))

    def test_cleanup_and_retained_wrappers_restore_full_native_projection(self):
        host, owner, _, _, kwargs = self.fixture(tokens=17)
        cleanup = host.cleanup
        contract = dict(selector="minddrive_3b")
        restore = install_minddrive_projection(host, contract, mode="last_two_tokens")
        wrapped = owner.inference_action_distribution
        wrapped_cleanup = host.cleanup
        third_party = lambda **kw: wrapped(**kw)
        third_cleanup = lambda **kw: wrapped_cleanup(**kw)
        owner.inference_action_distribution = third_party
        host.cleanup = third_cleanup
        self.assertEqual(host.cleanup(destroy_vehicle=False), "cleaned")
        self.assertIs(owner.inference_action_distribution, third_party)
        shapes = []
        hook = owner.lm_head.register_forward_pre_hook(lambda module, args: shapes.append(tuple(args[0].shape)))
        try:
            owner.inference_action_distribution(**kwargs)
        finally:
            hook.remove()
        self.assertEqual(shapes, [(1, 17, 8)])
        self.assertEqual(contract["decision_projection"]["optimized_calls"], 0)
        self.assertFalse(contract["decision_projection"]["active"])
        cleanup.assert_called_once_with(destroy_vehicle=False)
        restore()

    def test_generated_text_cleanup_releases_model_with_retained_host_and_later_wrappers(self):
        from scenic_integration.agent_text import install_generated_text_hook

        for later_owner in (False, True):
            for native_failure in (False, True):
                with self.subTest(later_owner=later_owner, native_failure=native_failure):
                    host, owner, _, _, _ = self.fixture()
                    agent = type("Agent", (), {})()
                    model = agent.model = host.agent_instance.model
                    callbacks = []
                    removals = []

                    def register(callback):
                        callbacks.append(callback)
                        def remove():
                            removals.append(True)
                            callbacks.remove(callback)
                        return SimpleNamespace(remove=remove)

                    model.register_forward_hook = register
                    host.agent_instance = agent
                    calls = []
                    failure = RuntimeError("native cleanup failed after releasing agent")

                    def native_cleanup(*, destroy_vehicle=True):
                        calls.append(destroy_vehicle)
                        host.agent_instance = None
                        if native_failure:
                            raise failure

                    host.cleanup = native_cleanup
                    restore = install_minddrive_projection(host, dict(selector="minddrive_3b"), mode="last_two_tokens")
                    retained_inference = owner.inference_action_distribution
                    self.assertTrue(install_generated_text_hook(host, "minddrive_3b"))
                    text_cleanup = host.cleanup
                    later_cleanup = lambda **kwargs: text_cleanup(**kwargs)
                    if later_owner:
                        host.cleanup = later_cleanup
                    for _ in range(2):
                        if native_failure:
                            with self.assertRaises(RuntimeError) as caught:
                                host.cleanup(destroy_vehicle=False)
                            self.assertIs(caught.exception, failure)
                        else:
                            host.cleanup(destroy_vehicle=False)
                    self.assertEqual(calls, [False, False])
                    self.assertEqual(removals, [True])
                    self.assertEqual(callbacks, [])
                    self.assertIs(host.cleanup, later_cleanup if later_owner else native_cleanup)
                    model_ref = weakref.ref(owner)
                    del owner, agent, model
                    # Deliberately retain host, restore, text/later cleanup and
                    # the old inference wrapper: none should own model weights.
                    gc.collect()
                    self.assertIsNone(model_ref())
                    restore()
                    with self.assertRaisesRegex(RuntimeError, "model has already been released"):
                        retained_inference()

    def test_explicit_native_mode_overrides_environment_and_never_relabels_active_hook(self):
        host, owner, _, _, kwargs = self.fixture()
        contract = dict(selector="minddrive_3b")
        with patch.dict(os.environ, {MODE_ENV: "last_two_tokens"}):
            install_minddrive_projection(host, contract, mode="native")
        self.assertNotIn("inference_action_distribution", vars(owner))
        restore = install_minddrive_projection(host, contract, mode="last_two_tokens")
        try:
            audit = contract["decision_projection"]
            with self.assertRaisesRegex(RuntimeError, "already installed"):
                install_minddrive_projection(host, contract, mode="native")
            self.assertIs(contract["decision_projection"], audit)
        finally:
            restore()
        self.assertNotIn("inference_action_distribution", vars(owner))


if __name__ == "__main__":
    unittest.main()
