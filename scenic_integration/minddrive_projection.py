"""Opt-in reduction of one native MindDrive decision projection to two tokens.

The verified inference method only consumes the penultimate token's logits.
Its private copy still projects the full vocabulary and retains native -2
indexing, action gather, log-softmax, no-grad, and returned payloads. Training,
waypoint inference, shared Torch bindings and installed source stay unchanged.
The explicit ``last_two_tokens_validate`` mode compares both projections on
the first decision's same hidden states and fails closed on numerical mismatch.
Ordinary ``last_two_tokens`` mode performs no duplicate projection or timing.
``last_two_tokens_validate_release_cache`` additionally releases unused CUDA
allocator cache once after the validated native method returns. Its result and
all live tensors are retained unchanged; the public eviction API is process
allocator scoped, not exclusive to the recorded result device.
"""
from __future__ import annotations

import __future__
import ast
import copy
import functools
import hashlib
import inspect
import json
import os
import textwrap
import time
import weakref
from types import CodeType, MethodType


MODE_ENV = "METSR_MINDDRIVE_PROJECTION"
MODES = ("native", "last_two_tokens", "last_two_tokens_validate",
         "last_two_tokens_validate_release_cache")
_RELEASE_MODE = "last_two_tokens_validate_release_cache"
_EXPECTED_AST_SHA256 = "e7dad755022d2d68948a40ae70f827446f93edd1f867a56ec74ddcfd370ee69e"
_MARKER = "_metsr_minddrive_projection_restore"
_MISSING = object()
_FUTURE_FLAGS = sum(getattr(__future__, name).compiler_flag for name in __future__.all_feature_names)


def _ast_data(node):
    if isinstance(node, ast.AST):
        return [type(node).__name__, [(name, _ast_data(value)) for name, value in ast.iter_fields(node)
                                      if not (name == "type_params" and not value)]]
    if isinstance(node, list):
        return [_ast_data(value) for value in node]
    return node


def _ast_hash(node):
    encoded = json.dumps(_ast_data(node), separators=(",", ":"), ensure_ascii=True).encode()
    return hashlib.sha256(encoded).hexdigest()


def _code_signature(code):
    """Ignore filenames/line metadata, but ensure live code matches source."""
    return (code.co_code, tuple(_code_signature(value) if isinstance(value, CodeType) else value
                               for value in code.co_consts), code.co_names, code.co_varnames,
            code.co_argcount, code.co_posonlyargcount, code.co_kwonlyargcount,
            code.co_flags, code.co_freevars, code.co_cellvars,
            getattr(code, "co_exceptiontable", b""))


def _method_context(module, function):
    """Keep Python 3.10's qualified comprehension constants exactly native."""
    qualification = function.__qualname__.split(".")
    if len(qualification) == 1:
        return module, None
    if len(qualification) != 2 or not qualification[0].isidentifier():
        raise RuntimeError("Unsupported MindDrive decision projection: unexpected native method scope")
    wrapper = ast.parse(f"class {qualification[0]}:\n    pass\n")
    wrapper.body[0].body = module.body
    return ast.fix_missing_locations(wrapper), qualification[0]


def _compile_projection(native_method, projector=None):
    """Validate the actual native method and change exactly one call argument."""
    function = inspect.unwrap(getattr(native_method, "__func__", native_method))
    if (not inspect.isfunction(function) or function.__closure__
            or function.__name__ != "inference_action_distribution"):
        raise RuntimeError("Unsupported MindDrive decision projection: native method is not inspectable")
    try:
        source = textwrap.dedent(inspect.getsource(function))
        module = ast.parse(source)
    except (OSError, TypeError, IndentationError, SyntaxError) as exc:
        raise RuntimeError("Unsupported MindDrive decision projection: native source is unavailable") from exc
    if len(module.body) != 1 or not isinstance(module.body[0], ast.FunctionDef):
        raise RuntimeError("Unsupported MindDrive decision projection: unexpected source structure")
    node = module.body[0]
    source_hash = _ast_hash(node)
    if source_hash != _EXPECTED_AST_SHA256:
        raise RuntimeError("Unsupported MindDrive inference_action_distribution source; "
                           f"expected AST {_EXPECTED_AST_SHA256}, got {source_hash}. "
                           "Use native projection until this version is audited.")

    flags = function.__code__.co_flags & _FUTURE_FLAGS
    native_module, _ = _method_context(module, function)
    compiled_native = compile(native_module, function.__code__.co_filename, "exec", flags=flags,
                              dont_inherit=True)
    codes = [compiled_native]
    while codes:
        source_code = codes.pop()
        if source_code.co_name == function.__name__:
            break
        codes.extend(value for value in source_code.co_consts if isinstance(value, CodeType))
    else:
        raise RuntimeError("Unsupported MindDrive decision projection: native function absent")
    if _code_signature(source_code) != _code_signature(function.__code__):
        raise RuntimeError("Unsupported MindDrive decision projection: live bytecode differs from audited source")

    # The full hash pins all preprocessing/return behavior. These checks also
    # make the narrow data dependency explicit rather than relying on a hash.
    projection = [statement for statement in node.body if isinstance(statement, ast.Assign)
                  and len(statement.targets) == 1 and isinstance(statement.targets[0], ast.Name)
                  and statement.targets[0].id == "output_logits"]
    expected_call = ast.parse("self.lm_head(hidden_states)", mode="eval").body
    consumer = ast.parse("output_logits[:, -2, :]", mode="eval").body
    consumers = [item for item in ast.walk(node) if isinstance(item, ast.Subscript)
                 and isinstance(item.value, ast.Name) and item.value.id == "output_logits"]
    loads = [item for item in ast.walk(node) if isinstance(item, ast.Name)
             and item.id == "output_logits" and isinstance(item.ctx, ast.Load)]
    if (len(projection) != 1 or _ast_data(projection[0].value) != _ast_data(expected_call)
            or len(consumers) != 1 or len(loads) != 1
            or _ast_data(consumers[0]) != _ast_data(consumer)):
        raise RuntimeError("Unsupported MindDrive decision projection: logits have additional consumers")
    optimized_module = copy.deepcopy(module)
    optimized_node = optimized_module.body[0]
    assignment = next(statement for statement in optimized_node.body if isinstance(statement, ast.Assign)
                      and isinstance(statement.targets[0], ast.Name)
                      and statement.targets[0].id == "output_logits")
    if projector is None:
        assignment.value.args[0] = ast.copy_location(
            ast.parse("hidden_states[:, -2:, :]", mode="eval").body,
            assignment.value.args[0],
        )
    else:
        assignment.value = ast.copy_location(
            ast.parse("_metsr_validate_projection(self, hidden_states)", mode="eval").body,
            assignment.value,
        )
    optimized_module = ast.fix_missing_locations(optimized_module)
    optimized_module, class_name = _method_context(optimized_module, function)
    namespace = dict(function.__globals__)
    if projector is not None:
        namespace["_metsr_validate_projection"] = projector
    exec(compile(optimized_module, function.__code__.co_filename + ":last_two_tokens", "exec",
                 flags=flags, dont_inherit=True), namespace)
    optimized = (namespace[class_name].__dict__[function.__name__] if class_name is not None
                 else namespace[function.__name__])
    optimized.__qualname__ = function.__qualname__
    return optimized, source_hash


def _validation_projector(torch, audit):
    """One explicit full-versus-two-token comparison, using the same states.

    GPU synchronization and duplicate projection happen only in validation
    mode's first decision. Timings include cold-kernel effects; they are an
    observation, not a representative inference-performance benchmark.
    """
    record = {"status": "pending", "comparisons": 0}
    audit["validation"] = record

    def project(owner, hidden_states):
        if record["status"] == "passed":
            return owner.lm_head(hidden_states[:, -2:, :])
        device = hidden_states.device

        def timed(states):
            if device.type == "cuda":
                torch.cuda.synchronize(device)
            start = time.perf_counter()
            logits = owner.lm_head(states)
            if device.type == "cuda":
                torch.cuda.synchronize(device)
            return logits, (time.perf_counter() - start) * 1000

        def action_probs(logits):
            indices = torch.stack([torch.tensor(index) for index in owner.config.meta_action_token_idx[:7]])
            values = logits[:, -2, :].gather(dim=-1, index=indices.to(logits.device).unsqueeze(0))
            return torch.nn.functional.log_softmax(values, dim=-1)

        full, full_ms = timed(hidden_states)
        native_probs = action_probs(full)
        native_dtype = str(full.dtype)
        del full
        reduced, reduced_ms = timed(hidden_states[:, -2:, :])
        optimized_probs = action_probs(reduced)
        dtype = optimized_probs.dtype
        if dtype == torch.bfloat16:
            rtol, atol = .02, .03125
        elif dtype == torch.float16:
            rtol, atol = .002, .004
        else:
            rtol, atol = 1e-5, 2e-6
        native_finite = bool(torch.isfinite(native_probs).all().item())
        optimized_finite = bool(torch.isfinite(optimized_probs).all().item())
        finite = native_finite and optimized_finite
        max_error = float((native_probs.float() - optimized_probs.float()).abs().max().item()) if finite else None
        argmax_equal = bool(torch.equal(native_probs.argmax(-1), optimized_probs.argmax(-1))) if finite else False
        close = bool(torch.allclose(native_probs, optimized_probs, rtol=rtol, atol=atol)) if finite else False
        passed = finite and argmax_equal and close
        record.update(status="passed" if passed else "failed", comparisons=record["comparisons"] + 1,
                      device=str(device), hidden_dtype=str(hidden_states.dtype),
                      native_logits_dtype=native_dtype, optimized_logits_dtype=str(reduced.dtype),
                      native_finite=native_finite, optimized_finite=optimized_finite,
                      max_action_log_probability_error=max_error, argmax_equal=argmax_equal,
                      within_tolerance=close, rtol=rtol, atol=atol,
                      native_head_ms=full_ms, optimized_head_ms=reduced_ms,
                      timing="cuda_synchronized_wall" if device.type == "cuda" else "cpu_wall",
                      hidden_shape=list(hidden_states.shape), action_count=int(native_probs.shape[-1]),
                      same_hidden_states=True, representative_benchmark=False)
        if not passed:
            raise RuntimeError("MindDrive same-tensor projection validation failed: "
                               f"finite={finite}, argmax_equal={argmax_equal}, "
                               f"max_log_probability_error={max_error}, rtol={rtol}, atol={atol}. "
                               "Use native projection; the optimization has been disabled.")
        return reduced

    return project


def _restore_member(owner, name, own_value, wrapper):
    if getattr(owner, name, None) is wrapper:
        if own_value is _MISSING:
            delattr(owner, name)
        else:
            setattr(owner, name, own_value)


def _release_validation_cache(torch, audit, result):
    """Best-effort one-shot cleanup after projection temporaries have died.

    The caller has already obtained a successful native result. Never replace
    it for an optional API/statistics failure. CUDA execution errors and
    interruptions still propagate. Mark the attempt first, so failures cannot create per-tick
    retries. No tensors, owner or result references are saved in the audit.
    """
    record = audit["cache_release"]
    if record["status"] != "pending" or audit.get("validation", {}).get("status") != "passed":
        return
    record.update(status="attempted", attempts=1, release_calls=0)
    start = time.perf_counter()
    stage = "metadata"
    try:
        record["torch_version"] = str(torch.__version__)
        record["torch_cuda_version"] = getattr(getattr(torch, "version", None), "cuda", None)
        device = result[0].device
        record["result_device"] = str(device)
        if device.type != "cuda":
            record.update(status="skipped_non_cuda", allocator_backend=None)
            return
        with torch.cuda.device(device):
            # Context/statistics/synchronization use the actual result device.
            # empty_cache itself has no device argument and may release unused
            # caches from other initialized CUDA allocators in this process.
            record["allocator_backend"] = str(torch.cuda.get_allocator_backend())

            def snapshot():
                values = dict(allocated_bytes=int(torch.cuda.memory_allocated(device)),
                              reserved_bytes=int(torch.cuda.memory_reserved(device)),
                              inactive_split_bytes=None)
                if record["allocator_backend"] == "native":
                    values["inactive_split_bytes"] = torch.cuda.memory_stats(device).get(
                        "inactive_split_bytes.all.current")
                    if values["inactive_split_bytes"] is not None:
                        values["inactive_split_bytes"] = int(values["inactive_split_bytes"])
                return values

            stage = "synchronize_before"
            torch.cuda.synchronize(device)
            stage = "statistics_before"
            record["before"] = snapshot()
            record["release_calls"] = 1
            stage = "empty_cache"
            torch.cuda.empty_cache()
            stage = "synchronize_after"
            torch.cuda.synchronize(device)
            stage = "statistics_after"
            record["after"] = snapshot()
            record["reserved_bytes_released"] = record["before"]["reserved_bytes"] - record["after"]["reserved_bytes"]
            record.update(status="completed", inactive_split_applicable=record["allocator_backend"] == "native")
    except Exception as exc:
        message = str(exc)
        # An unavailable optional API is recoverable. Errors executing CUDA
        # synchronization/eviction may expose a prior asynchronous device fault
        # and must not be silently swallowed. Also recognize explicit device
        # faults raised while reading otherwise optional allocator statistics.
        execution_failure = stage in ("synchronize_before", "empty_cache", "synchronize_after") and not isinstance(
            exc, (AttributeError, NotImplementedError, TypeError))
        device_failure = any(term in message.lower() for term in (
            "cuda error", "cuda runtime error", "cuda driver error", "cuda out of memory",
            "device-side assert", "illegal memory access", "unspecified launch failure",
            "device lost", "device is lost", "context is destroyed", "driver shutting down"))
        fatal = execution_failure or device_failure
        record.update(status="failed_fatal" if fatal else "failed", error_type=type(exc).__name__,
                      error=message[:240], error_stage=stage, error_propagated=fatal)
        if fatal:
            raise
    finally:
        record["elapsed_ms"] = (time.perf_counter() - start) * 1000


def install_minddrive_projection(pcla, contract, *, mode=None):
    """Install a default-off, per-instance inference optimization and restorer.

    Source/bytecode and Linear-head validation happen before changing methods.
    A version mismatch fails explicitly in opt-in mode; native mode imports no
    model dependencies and leaves inference untouched.
    """
    if str(contract.get("selector", "")).split("_", 1)[0] != "minddrive":
        return lambda: None
    selected = os.environ.get(MODE_ENV, "native") if mode is None else mode
    if selected not in MODES:
        raise ValueError(f"{MODE_ENV} must be one of {MODES}; got {selected!r}")
    language_model = getattr(getattr(getattr(pcla, "agent_instance", None), "model", None), "lm_head", None)
    original = getattr(language_model, "inference_action_distribution", None)
    if callable(getattr(original, "__dict__", {}).get(_MARKER)):
        raise RuntimeError("MindDrive decision projection adapter is already installed")
    audit = {"schema": "minddrive_projection_v1", "mode": selected,
             "status": "native", "optimized_calls": 0, "failed_calls": 0,
             "projected_tokens": None if selected == "native" else 2,
             "vocabulary_projection": "full", "changes_training_forward": False}
    if selected == _RELEASE_MODE:
        audit["cache_release"] = dict(status="pending", attempts=0, release_calls=0,
            scope="Unused CUDA allocator cache across the process; public API is not device-exclusive",
            boundary="After successful validated native method return; full and reduced logits no longer retained",
            changes_live_tensors=False, representative_benchmark=False)
    if selected == "native":
        contract["decision_projection"] = audit
        return lambda: None

    owner = getattr(original, "__self__", None)
    if type(owner).__name__ != "LlavaQwen2ForCausalLM":
        raise RuntimeError("Unsupported MindDrive decision projection: expected bound LlavaQwen2ForCausalLM method")
    # Lazy import: actual MindDrive already uses Torch. No weights are loaded.
    import torch
    head = getattr(owner, "lm_head", None)
    if type(head) is not torch.nn.Linear:
        raise RuntimeError("Unsupported MindDrive decision projection: expected native torch.nn.Linear LM head")
    if getattr(head.forward, "__func__", None) is not torch.nn.Linear.forward:
        raise RuntimeError("Unsupported MindDrive decision projection: LM head forward has been replaced")
    if any(getattr(head, name, {}) for name in ("_forward_hooks", "_forward_pre_hooks", "_backward_hooks")):
        raise RuntimeError("Unsupported MindDrive decision projection: LM head has custom hooks")
    projector = _validation_projector(torch, audit) if selected in ("last_two_tokens_validate", _RELEASE_MODE) else None
    optimized, source_hash = _compile_projection(original, projector)
    optimized_bound = MethodType(optimized, owner)
    weak_native = weakref.WeakMethod(original)
    own_method = vars(owner).get("inference_action_distribution", _MISSING)
    original_cleanup = getattr(pcla, "cleanup", None)
    own_cleanup = vars(pcla).get("cleanup", _MISSING)
    active = True
    audit.update(status="installed", active=True, source_ast_sha256=source_hash,
                 head_weight_shape=list(head.weight.shape), head_dtype=str(head.weight.dtype))

    @functools.wraps(original)
    def inference(*args, **kwargs):
        if not active:
            return original(*args, **kwargs)
        try:
            result = optimized_bound(*args, **kwargs)
        except BaseException:
            audit["failed_calls"] += 1
            if audit.get("validation", {}).get("status") == "failed":
                restore()
            raise
        if selected == _RELEASE_MODE:
            try:
                _release_validation_cache(torch, audit, result)
            except BaseException:
                audit["failed_calls"] += 1
                raise
        audit["optimized_calls"] += 1
        try:
            audit["last_embedding_shape"] = list(result[1].shape)
        except Exception:
            pass  # Metadata must not change a successful native result.
        return result

    def restore():
        nonlocal active, owner, original, optimized_bound, own_method
        if not active:
            return
        active = False
        audit["active"] = False
        _restore_member(owner, "inference_action_distribution", own_method, inference)
        if callable(original_cleanup):
            _restore_member(pcla, "cleanup", own_cleanup, cleanup)
        # A later cleanup/inference wrapper may retain this closure after host
        # cleanup. Preserve delegation while an external owner keeps the model
        # alive, without retaining its weights merely through a cleaned host.
        inference.__wrapped__ = original.__func__
        original = restored_inference
        optimized_bound = None
        owner = None
        own_method = _MISSING

    def restored_inference(*args, **kwargs):
        method = weak_native()
        if method is None:
            raise RuntimeError("MindDrive projection model has already been released")
        return method(*args, **kwargs)

    def cleanup(*args, **kwargs):
        restore()
        return original_cleanup(*args, **kwargs)

    if callable(original_cleanup):
        cleanup = functools.wraps(original_cleanup)(cleanup)
    setattr(inference, _MARKER, restore)
    owner.inference_action_distribution = inference
    if callable(original_cleanup):
        pcla.cleanup = cleanup
    contract["decision_projection"] = audit
    return restore
