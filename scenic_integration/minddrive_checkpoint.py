"""Keep native MindDrive head checkpoint migrations inside their own subtree.

The vendored OpenMMLab loader shares one state dictionary among all modules.
MindDrive's legacy detection/map head migration rewrites every ``self_attn``
key when checkpoint version metadata is absent, including Qwen/LoRA weights.
This adapter preserves genuine head migrations while protecting sibling keys.
It imports no model dependencies and never copies tensor storage.

Recent PCLA versions provide their own strict MindDrive loader. Delegate to it
directly and retain its verification report instead of applying legacy hooks.
"""
from __future__ import annotations

from collections import OrderedDict
from contextlib import contextmanager
from copy import deepcopy
import functools
import inspect
import os
from types import FunctionType
import warnings
import zipfile


_MISSING = object()
_MARKER = "_pcla_minddrive_checkpoint_guard"
_HEADS = (("pts_bbox_head", "MinddriveHead"), ("map_head", "MinddriveHeadM"))


def _private_function(function, **globals_override):
    """Copy a native function's namespace without changing its shared module."""
    namespace = dict(function.__globals__)
    namespace.update(globals_override)
    private = FunctionType(function.__code__, namespace, function.__name__,
                           function.__defaults__, function.__closure__)
    private.__kwdefaults__ = function.__kwdefaults__
    return functools.update_wrapper(private, function)


def _memory_mapped_loader(original, filename):
    """Retain native dispatch/loading, using mmap for this local ZIP only.

    Torch 2.2 loads ZIP tensor storage through a private file mapping when
    ``mmap=True``. Native state-dict copying, dtype conversion, metadata, and
    device placement still run unchanged. A private registry subclass and
    function namespaces avoid modifying shared Torch/OpenMMLab bindings.
    """
    audit = {"profile": "minddrive-local-mmap-v1", "status": "native_fallback"}

    def fallback(reason):
        audit["reason"] = reason
        warnings.warn("MindDrive checkpoint mmap unavailable; using native loading: " + reason,
                      RuntimeWarning, stacklevel=3)
        return original, audit

    if not isinstance(filename, (str, os.PathLike)):
        return fallback("checkpoint is not a local filename")
    path = os.path.realpath(os.path.expanduser(os.fspath(filename)))
    if not os.path.isfile(path):
        return fallback("checkpoint is not an existing local file")
    if not zipfile.is_zipfile(path):
        return fallback("checkpoint uses a non-ZIP format")
    namespace = getattr(original, "__globals__", {})
    dispatch = namespace.get("_load_checkpoint")
    registry = getattr(dispatch, "__globals__", {}).get("CheckpointLoader")
    schemes = getattr(registry, "_schemes", None)
    local = schemes.get("") if isinstance(schemes, dict) else None
    native_torch = getattr(local, "__globals__", {}).get("torch")
    if (not all(isinstance(fn, FunctionType) for fn in (original, dispatch, local))
            or not callable(getattr(native_torch, "load", None))):
        return fallback("native local-loader dispatch is unsupported")
    try:
        supports_mmap = "mmap" in inspect.signature(native_torch.load).parameters
    except (TypeError, ValueError):
        supports_mmap = False
    if not supports_mmap:
        return fallback("installed torch.load does not expose mmap")

    class TorchForCheckpoint:
        def __getattr__(self, name):
            return getattr(native_torch, name)

        def load(self, source, *args, **kwargs):
            source_path = (os.path.realpath(os.path.expanduser(os.fspath(source)))
                           if isinstance(source, (str, os.PathLike)) else None)
            if source_path is not None and os.path.normcase(source_path) == os.path.normcase(path):
                # Torch 2.2 requires str even though later versions accept Path.
                source = os.fspath(source)
                kwargs = dict(kwargs, mmap=True)
                result = native_torch.load(source, *args, **kwargs)
                audit.update(status="applied", mmap=True, format="torch_zip")
                return result
            return native_torch.load(source, *args, **kwargs)

    local_private = _private_function(local, torch=TorchForCheckpoint())
    schemes_private = dict(schemes)
    schemes_private[""] = local_private
    registry_private = type("MindDriveCheckpointLoader", (registry,), {"_schemes": schemes_private})
    dispatch_private = _private_function(dispatch, CheckpointLoader=registry_private)
    audit["status"] = "prepared"
    return _private_function(original, _load_checkpoint=dispatch_private), audit


@contextmanager
def isolated_head_migrations(model):
    """Temporarily wrap only this model's two native head loading methods.

    Native methods receive a shallow, prefix-limited dictionary with the same
    metadata. Their renamed/deleted head keys are propagated to the shared
    dictionary before the native loader recursively visits the head's children.
    Parameters, tensor values, checkpoint metadata, and load order stay native.
    """
    patches = []
    observations = []
    try:
        for attribute, class_name in _HEADS:
            head = getattr(model, attribute, None)
            original = getattr(head, "_load_from_state_dict", None)
            if type(head).__name__ != class_name or not callable(original):
                raise RuntimeError(
                    f"Unsupported MindDrive checkpoint contract: expected {attribute} "
                    f"to be {class_name} with _load_from_state_dict"
                )
            own = vars(head).get("_load_from_state_dict", _MISSING)

            def make_wrapper(original, attribute):
                @functools.wraps(original)
                def load(state_dict, prefix, local_metadata, *args, **kwargs):
                    if not prefix:
                        raise RuntimeError("MindDrive head checkpoint prefix must be nonempty")
                    original_keys = [key for key in state_dict if key.startswith(prefix)]
                    scoped = OrderedDict((key, state_dict[key]) for key in original_keys)
                    if hasattr(state_dict, "_metadata"):
                        scoped._metadata = state_dict._metadata
                    result = original(scoped, prefix, local_metadata, *args, **kwargs)
                    if any(not key.startswith(prefix) for key in scoped):
                        raise RuntimeError(f"MindDrive {attribute} migration escaped its checkpoint prefix")
                    removed = [key for key in original_keys if key not in scoped]
                    for key in removed:
                        del state_dict[key]
                    state_dict.update(scoped)
                    observations.append(dict(head=attribute, prefix=prefix,
                                             input_keys=len(original_keys),
                                             migrated_keys=len(removed)))
                    return result
                return load

            wrapper = make_wrapper(original, attribute)
            head._load_from_state_dict = wrapper
            patches.append((head, own, wrapper))
        yield observations
    finally:
        for head, own, wrapper in reversed(patches):
            if getattr(head, "_load_from_state_dict", None) is wrapper:
                if own is _MISSING:
                    delattr(head, "_load_from_state_dict")
                else:
                    head._load_from_state_dict = own


def install_minddrive_checkpoint_guard(agent_module):
    """Scope the guard to this agent module's main checkpoint-load binding.

    Shared Torch/OpenMMLab functions and native source files are untouched.
    Prefer PCLA's strict loader when available. Older agents retain the scoped
    head migration and mmap adapter. Bindings are restored even if loading fails.
    """
    binding = ("load_minddrive_checkpoint"
               if callable(getattr(agent_module, "load_minddrive_checkpoint", None))
               else "load_checkpoint")
    original = getattr(agent_module, binding, None)
    if not callable(original):
        raise RuntimeError("Unsupported MindDrive agent: expected load_minddrive_checkpoint or load_checkpoint")
    if getattr(original, _MARKER, False) is True:
        return

    @functools.wraps(original)
    def load_checkpoint(model, *args, **kwargs):
        try:
            if binding == "load_minddrive_checkpoint":
                # This loader already owns strict learned-weight validation,
                # equivalent rotary-buffer checks, and memory-mapped IO. Its
                # return value is a report, not the legacy full checkpoint.
                report = original(model, *args, **kwargs)
                if (not isinstance(report, dict) or report.get("status") != "PASS"
                        or report.get("missing_count") != 0
                        or report.get("unexpected_count") != 0):
                    raise RuntimeError("MindDrive checkpoint verification did not pass: "
                                       "expected a PASS report with no missing or unexpected keys")
                setattr(model, _MARKER, {"profile": "minddrive-native-strict-v1",
                                        "status": "applied",
                                        "loader": binding,
                                        "checkpoint_report": deepcopy(report)})
                return report
            filename = args[0] if args else kwargs.get("filename")
            native_load, memory_mapping = _memory_mapped_loader(original, filename)
            with isolated_head_migrations(model) as observations:
                result = native_load(model, *args, **kwargs)
            setattr(model, _MARKER, {"profile": "minddrive-head-prefix-v1",
                                    "status": "applied", "heads": observations,
                                    "memory_mapping": memory_mapping})
            return result
        finally:
            if getattr(agent_module, binding, None) is load_checkpoint:
                setattr(agent_module, binding, original)

    setattr(load_checkpoint, _MARKER, True)
    setattr(agent_module, binding, load_checkpoint)
