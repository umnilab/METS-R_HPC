"""Controller map preparation stays isolated, exact, bounded, and cancellable."""

import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np

from scenic_integration import agent_maps


class RasterStorageTests(unittest.TestCase):
    def test_import_needs_only_the_standard_library(self):
        script = """
import sys
for name in ('numpy', 'h5py', 'cv2', 'carla', 'scenic', 'PCLA'):
    sys.modules[name] = None
from scenic_integration.agent_maps import prepare_agent_map
assert callable(prepare_agent_map)
"""
        subprocess.run([sys.executable, "-c", script], check=True, capture_output=True)

    def test_only_implicit_two_dimensional_zeros_are_mapped_and_final_view_is_shared(self):
        with agent_maps._raster_arrays(np, lambda _: None) as (proxy, mappings):
            mask = proxy.zeros((3, 8))
            path = Path(mask.filename)
            self.assertTrue(path.exists())
            self.assertEqual(mask.dtype, np.uint8)
            self.assertEqual(np.count_nonzero(mask), 0)
            mask[1, 5] = 255
            final = mask.astype(np.uint8).T
            self.assertTrue(np.shares_memory(mask, final))
            self.assertEqual(final[5, 1], 255)
            self.assertEqual(proxy.zeros(3).dtype, np.float64)
            self.assertEqual(proxy.zeros((3, 8), dtype=np.float64).dtype, np.float64)
            self.assertEqual(np.zeros((3, 8)).dtype, np.float64)
            self.assertEqual(len(mappings), 1)
        self.assertTrue(mask._mmap.closed)
        self.assertFalse(path.exists())
        self.assertFalse(path.parent.exists())

    def test_exception_closes_and_removes_temporary_mappings(self):
        with self.assertRaisesRegex(RuntimeError, "cancel"):
            with agent_maps._raster_arrays(np, lambda _: None) as (proxy, _):
                mask = proxy.zeros((4, 5))
                path = Path(mask.filename)
                raise RuntimeError("cancel")
        self.assertTrue(mask._mmap.closed)
        self.assertFalse(path.parent.exists())

    @unittest.skipUnless(importlib.util.find_spec("cv2"), "Requires OpenCV")
    def test_opencv_binary_drawing_matches_float64_beyond_32767_pixels(self):
        import cv2
        original = np.zeros((5, 50000))
        polygon = np.array([[(39996, 0), (40014, 0), (40010, 4), (39998, 4)]], dtype=np.int32)
        line = np.array([[(39995, 0), (40120, 4), (49999, 1)]], dtype=np.int32)
        with agent_maps._raster_arrays(np, lambda _: None) as (proxy, _):
            actual = proxy.zeros(original.shape)
            for image in (original, actual):
                cv2.fillPoly(image, polygon, 255)
                cv2.polylines(image, line, False, 255, thickness=1)
            np.testing.assert_array_equal(actual.astype(np.uint8).T, original.astype(np.uint8).T)
            self.assertGreater(np.count_nonzero(actual[:, 39995:]), 0)


@unittest.skipUnless(importlib.util.find_spec("h5py"), "Requires HDF5")
class AgentMapTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.bird = self.root / "pcla_agents/carl/birds_eye_view"
        self.bird.mkdir(parents=True)
        self.config = self.root / "weights0/config.json"
        self.config.parent.mkdir()
        self.config.write_text(json.dumps(dict(map_folder="maps", pixels_per_meter=2)))
        (self.root / "agents.json").write_text(json.dumps({"carl": {"carl": {
            "agent": "pcla_agents/carl/eval_agent.py", "config": "weights"}}}))
        self.generator = self.bird / "birdview_map_opencv.py"
        self.generator.write_text("""
import numpy as np
from scenic_integration.agent_maps import MASK_NAMES
tqdm = lambda values: values
class MapImage:
    @staticmethod
    def draw_map_image(world, ppm):
        world.calls.append(ppm)
        masks = {}
        for index, name in enumerate(tqdm(MASK_NAMES)):
            mask = np.zeros((5, 5))
            if index % 2 == 0:
                mask[1, 3] = 255
            masks[name] = mask.astype(np.uint8).T
        masks.update(world_offset=[1, -2], pixels_per_meter=ppm,
                     width_in_pixels=5, width_in_meters=5/ppm)
        return masks
""")
        self.world = SimpleNamespace(name="Carla/Maps/Town12", calls=[], to_opendrive=lambda: "road geometry")
        self.messages = []

    def prepare(self):
        return agent_maps.prepare_agent_map(self.root, "carl_carl_0", self.world,
                                            self.root / "cache", progress=self.messages.append)

    def test_cache_reuse_exact_transposition_sparse_layers_and_absolute_path(self):
        import h5py
        first = self.prepare()
        self.assertTrue(first.is_absolute())
        self.assertEqual(self.prepare(), first)
        self.assertEqual(self.world.calls, [2])
        self.assertTrue(any("Using cached" in message for message in self.messages))
        self.assertFalse((self.bird / "maps").exists())
        with h5py.File(first / "Town12.h5", "r") as output:
            self.assertEqual(set(output), set(agent_maps.MASK_NAMES))
            for index, name in enumerate(agent_maps.MASK_NAMES):
                expected = np.zeros((5, 5), dtype=np.uint8)
                if index % 2 == 0:
                    expected[3, 1] = 255
                np.testing.assert_array_equal(output[name][:], expected)
                if index % 2:
                    self.assertEqual(output[name].id.get_storage_size(), 0)
            self.assertEqual(output.attrs["tracr_map_format_version"], 1)
            self.assertEqual(len(output.attrs["tracr_map_source_sha256"]), 64)

    def test_missing_corrupt_or_wrong_resolution_cache_is_rebuilt(self):
        import h5py
        directory = self.prepare()
        path = directory / "Town12.h5"
        for corrupt in ("missing_mask", "missing_attr", "resolution", "offset", "fingerprint", "broken_file"):
            with self.subTest(corrupt=corrupt):
                if corrupt == "broken_file":
                    path.write_bytes(b"broken")
                else:
                    with h5py.File(path, "a") as stored:
                        if corrupt == "missing_mask":
                            del stored["stopline"]
                        elif corrupt == "missing_attr":
                            del stored.attrs["width_in_pixels"]
                        elif corrupt == "resolution":
                            stored.attrs["pixels_per_meter"] = 5
                        elif corrupt == "offset":
                            stored.attrs["world_offset_in_meters"] = [float("nan"), 0]
                        else:
                            stored.attrs["tracr_map_source_sha256"] = "wrong"
                before = len(self.world.calls)
                self.assertEqual(self.prepare(), directory)
                self.assertEqual(len(self.world.calls), before + 1)
        self.assertFalse(list(directory.glob("*.tmp")))

    def test_valid_supplied_map_used_and_invalid_supplied_map_preserved(self):
        cached = self.prepare() / "Town12.h5"
        supplied = self.bird / "maps/Town12.h5"
        supplied.parent.mkdir()
        supplied.write_bytes(cached.read_bytes())
        self.assertIsNone(self.prepare())
        self.assertEqual(self.world.calls, [2])
        supplied.write_bytes(b"invalid original asset")
        self.assertEqual(self.prepare(), cached.parent)
        self.assertEqual(supplied.read_bytes(), b"invalid original asset")

    def test_source_geometry_generator_and_model_resolution_invalidate_cache(self):
        first = self.prepare()
        self.world.to_opendrive = lambda: "new geometry"
        second = self.prepare()
        self.generator.write_text(self.generator.read_text() + "\n# changed generator\n")
        third = self.prepare()
        self.config.write_text(json.dumps(dict(map_folder="maps", pixels_per_meter=5)))
        fourth = self.prepare()
        self.assertEqual(len({first, second, third, fourth}), 4)
        self.assertEqual(self.world.calls, [2, 2, 2, 5])

    def test_cancellation_restores_imports_and_removes_partial_outputs(self):
        paths, finders = sys.path[:], sys.meta_path[:]
        def cancel(message):
            if message.startswith("Writing"):
                raise RuntimeError("cancel map preparation")
        with self.assertRaisesRegex(RuntimeError, "cancel map preparation"):
            agent_maps.prepare_agent_map(self.root, "carl_carl_0", self.world,
                                         self.root / "cache", progress=cancel)
        self.assertEqual(sys.path, paths)
        self.assertEqual(sys.meta_path, finders)
        self.assertFalse(list((self.root / "cache").rglob("*.tmp")))
        self.assertFalse(list((self.root / "cache").rglob("*.h5")))

    def test_carl_helper_namespace_is_restored_after_generator_failure(self):
        (self.bird / "traffic_light.py").write_text("import birds_eye_view.transforms as transforms\nmarker = transforms.marker\n")
        (self.bird / "transforms.py").write_text("marker = 'correct CARL helper'\n")
        previous = {name: ModuleType(name) for name in ("traffic_light", "birds_eye_view", "birds_eye_view.transforms")}
        # Replace only these names; do not roll back unrelated lazy imports.
        missing = object()
        original = {name: sys.modules.get(name, missing) for name in previous}
        sys.modules.update(previous)
        try:
            with self.assertRaisesRegex(RuntimeError, "draw failure"):
                with agent_maps.map_helper_imports(self.bird):
                    self.assertEqual(sys.modules["traffic_light"].marker, "correct CARL helper")
                    raise RuntimeError("draw failure")
            for name, module in previous.items():
                self.assertIs(sys.modules[name], module)
        finally:
            for name, module in original.items():
                if module is missing:
                    sys.modules.pop(name, None)
                else:
                    sys.modules[name] = module


if __name__ == "__main__":
    unittest.main()
