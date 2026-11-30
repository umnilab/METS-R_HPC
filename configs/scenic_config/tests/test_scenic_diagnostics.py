"""Loaded lookup provenance must distinguish native fixes from stale callers."""
from functools import wraps
import json
from pathlib import Path
import random
from types import SimpleNamespace
import tempfile
import unittest

from scenic_integration.scenic_diagnostics import scenic_runtime_diagnostics


def decorated(function):
    @wraps(function)
    def helper(*args, **kwargs):
        raise AssertionError("Diagnostics executed a distribution wrapper")
    return helper


class NativeNetwork:
    __attrs_attrs__ = tuple(SimpleNamespace(name=name) for name in
                            ("bubbleMaps", "_pointLookupPriorities"))

    def _findPointInCanonical(self, *args):
        raise AssertionError("Diagnostics executed a lookup")

    def _findPointIn(self, *args):
        raise AssertionError("Diagnostics executed a lookup")

    def getBubbleMap(self, *args):
        raise AssertionError("Diagnostics queried a bubble")

    @decorated
    @decorated
    def laneAt(self, point, reject=False):
        return self._findPointInCanonical(point, "lanes", reject)

    @decorated
    def roadAt(self, point, reject=False):
        return self._findPointInCanonical(point, "allRoads", reject)


class DiagnosticsTests(unittest.TestCase):
    def modules(self, network=NativeNetwork):
        return (SimpleNamespace(__file__=None, __version__="test-version"),
                SimpleNamespace(__file__=None, Network=network))

    def test_native_routes_are_identified_through_multiple_wrappers_without_execution(self):
        state = random.getstate()
        payload = scenic_runtime_diagnostics(*self.modules())
        self.assertEqual(random.getstate(), state)
        lookup = payload["network_lookup"]
        self.assertTrue(lookup["canonical_helper_available"])
        self.assertTrue(lookup["priority_cache_declared"])
        for name in ("laneAt", "roadAt"):
            method = lookup["methods"][name]
            self.assertTrue(method["canonical_helper_reference"])
            self.assertFalse(method["public_find_point_in_reference"])
            self.assertTrue(method["wrapped"])
            self.assertEqual(len(method["loaded_code_sha256"]), 64)
            self.assertTrue(method["source_path"].endswith("test_scenic_diagnostics.py"))
        self.assertTrue(payload["bubble_cache"]["get_bubble_map_available"])
        self.assertTrue(payload["bubble_cache"]["cache_declared"])
        self.assertEqual(payload["scenic"]["module_version"], "test-version")
        json.dumps(payload, allow_nan=False)

    def test_helper_presence_does_not_claim_old_callers_use_it(self):
        class MixedNetwork(NativeNetwork):
            @decorated
            def laneAt(self, point, reject=False):
                return self.findPointIn(point, self.lanes, reject)

        lookup = scenic_runtime_diagnostics(*self.modules(MixedNetwork))["network_lookup"]
        self.assertTrue(lookup["canonical_helper_available"])
        self.assertFalse(lookup["methods"]["laneAt"]["canonical_helper_reference"])
        self.assertTrue(lookup["methods"]["laneAt"]["public_find_point_in_reference"])

    def test_paths_and_disk_hashes_are_separate_from_loaded_method_hashes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "roads.py"
            path.write_text("old source", encoding="utf-8")
            scenic, roads = self.modules()
            roads.__file__ = str(path)
            first = scenic_runtime_diagnostics(scenic, roads)
            path.write_text("new source", encoding="utf-8")
            second = scenic_runtime_diagnostics(scenic, roads)
            self.assertEqual(first["roads"]["path"], str(path))
            self.assertNotEqual(first["roads"]["source_file_sha256"], second["roads"]["source_file_sha256"])
            self.assertEqual(first["network_lookup"]["methods"], second["network_lookup"]["methods"])

    def test_missing_file_and_uninspectable_methods_are_reported_without_failure(self):
        scenic, roads = self.modules(SimpleNamespace(laneAt=len))
        with tempfile.TemporaryDirectory() as directory:
            roads.__file__ = str(Path(directory) / "missing.py")
            payload = scenic_runtime_diagnostics(scenic, roads)
        self.assertIsNone(payload["roads"]["source_file_sha256"])
        self.assertIn("source_file_error", payload["roads"])
        lookup = payload["network_lookup"]
        self.assertFalse(lookup["canonical_helper_available"])
        self.assertTrue(lookup["methods"]["laneAt"]["available"])
        self.assertIsNone(lookup["methods"]["laneAt"]["canonical_helper_reference"])
        self.assertFalse(lookup["methods"]["roadAt"]["available"])
        json.dumps(payload, allow_nan=False)


if __name__ == "__main__":
    unittest.main()
