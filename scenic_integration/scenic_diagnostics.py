"""Small, read-only provenance checks for the Scenic loaded by a worker.

The checkout edited by a user need not be the package imported by their worker.
Report both module paths and loaded method references without loading a map or
executing a query. Static code references are evidence, not measured cache hits.
"""
from __future__ import annotations

import hashlib
import inspect
import marshal
from pathlib import Path
import platform
import sys
from typing import Any


def _module_info(module: Any) -> dict:
    path = getattr(module, "__file__", None)
    result = {"path": str(path) if path is not None else None,
              "source_file_sha256": None}
    if path is not None:
        try:
            digest = hashlib.sha256()
            with Path(path).open("rb") as stream:
                for chunk in iter(lambda: stream.read(65536), b""):
                    digest.update(chunk)
            result["source_file_sha256"] = digest.hexdigest()
        except (OSError, TypeError, ValueError) as exc:
            result["source_file_error"] = str(exc)
    return result


def _method_info(network_class: Any, name: str) -> dict:
    method = getattr(network_class, name, None)
    result = dict(available=callable(method), canonical_helper_reference=None,
                  public_find_point_in_reference=None, source_path=None,
                  first_line=None, loaded_code_sha256=None,
                  wrapped=hasattr(method, "__wrapped__"))
    if not callable(method):
        return result
    try:
        concrete = inspect.unwrap(method)
    except ValueError as exc:
        result["inspection_error"] = str(exc)
        return result
    code = getattr(concrete, "__code__", None)
    if code is None:
        return result
    result.update(
        canonical_helper_reference="_findPointInCanonical" in code.co_names,
        public_find_point_in_reference="findPointIn" in code.co_names,
        source_path=code.co_filename,
        first_line=code.co_firstlineno,
        loaded_code_sha256=hashlib.sha256(marshal.dumps(code)).hexdigest(),
    )
    return result


def scenic_runtime_diagnostics(scenic_module: Any = None, roads_module: Any = None) -> dict:
    """Describe imported Scenic lookup capabilities; never sample or query.

    File hashes describe bytes currently on disk. Method hashes describe loaded
    Python code and are comparable only within the same Python version. Neither
    proves a path was exercised by a particular simulation. A native/custom
    method without inspectable Python code is reported as unknown, not absent.
    Optional module arguments support dependency-free launcher tests.
    """
    if scenic_module is None:
        import scenic as scenic_module
    if roads_module is None:
        from scenic.domains.driving import roads as roads_module
    network_class = getattr(roads_module, "Network", None)
    methods = {name: _method_info(network_class, name) for name in (
        "laneAt", "roadAt", "elementAt", "intersectionAt",
    )}
    fields = getattr(network_class, "__attrs_attrs__", ())
    declared = {getattr(field, "name", None) for field in fields}
    version = getattr(scenic_module, "__version__", None)
    return dict(
        schema_version=1,
        python=dict(executable=sys.executable, version=platform.python_version()),
        scenic=dict(_module_info(scenic_module),
                    module_version=str(version) if version is not None else None),
        roads=_module_info(roads_module),
        network_lookup=dict(
            canonical_helper_available=callable(getattr(network_class, "_findPointInCanonical", None)),
            concrete_helper_available=callable(getattr(network_class, "_findPointIn", None)),
            priority_cache_declared="_pointLookupPriorities" in declared,
            methods=methods,
        ),
        bubble_cache=dict(
            get_bubble_map_available=callable(getattr(network_class, "getBubbleMap", None)),
            cache_declared="bubbleMaps" in declared,
        ),
        note=("Static evidence from the worker's imported modules, not measured lookup or cache usage. "
              "Source hashes describe current disk files; method hashes describe loaded code and "
              "are comparable only for the same Python version."),
    )
