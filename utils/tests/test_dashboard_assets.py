"""Dashboard asset preparation and offline cache fallback without network access."""

import io
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from utils.cosim_support import prepare_local_metsr_vis
from utils.visualization.viewer_compat import patch_binary_v9


# Minimal contracts with deliberately different minified reader identifiers.
V8_FRONTEND = 'if(![1,3,5,6,7,8].includes(m.version))throw Error("Unsupported trajectory schema version");'
V8_WORKER = '''var supported=[1,3,5,6,7,8];
var version=reader.int32(),mv=Number(manifest.version);
function gv(a,b){b.vehicleClass.push(a.int32()),b.roadId.push(null)}
function ev(c,d){d.energy.push(c.float32()),d.roadId.push(null)}
function bus(e,f){f.energy.push(e.float32()),f.roadId.push(null)}
throw Error("Unsupported METS-R binary schema version");'''


class ViewerBinaryCompatibilityTests(unittest.TestCase):
    def test_v9_worker_reads_road_id_only_for_new_chunks(self):
        patched = patch_binary_v9(V8_WORKER)
        self.assertIn("reader._metsrBinaryVersion=reader.int32()", patched)
        for reader in ("a", "c", "e"):
            self.assertIn(f"roadId.push({reader}._metsrBinaryVersion>=9?{reader}.int32():null)", patched)
        self.assertIn("[1,3,5,6,7,8,9]", patched)
        self.assertEqual(patch_binary_v9(patched), patched)

    def test_frontend_accepts_v9_and_preserves_existing_versions(self):
        self.assertIn("[1,3,5,6,7,8,9]", patch_binary_v9(V8_FRONTEND))
        self.assertEqual(patch_binary_v9("// unrelated asset"), "// unrelated asset")

    def test_changed_worker_fails_instead_of_serving_a_misaligned_decoder(self):
        with self.assertRaisesRegex(RuntimeError, "vehicle decoder contract changed"):
            patch_binary_v9(V8_WORKER.replace("f.roadId.push(null)", "f.roadId.push(0)"))


class DashboardAssetTests(unittest.TestCase):
    def setUp(self):
        self.image = "a" * 32 + ".png"
        self.icon = "b" * 32 + ".svg"
        self.files = {
            "./": b'<script src="index.js"></script><link href="style.css">',
            "index.js": f'"ws://localhost:8765";n.e(10);n.e(2);"{self.image}"'.encode(),
            "style.css": f'url("{self.image}")'.encode(),
            "2.bundle.js": f'"{self.icon}"'.encode(),
            "10.bundle.js": b"// extra chunk",
            self.image: b"image data",
            self.icon: b"svg data",
            "index.js.LICENSE.txt": b"license",
        }

    def response(self, request, timeout):
        filename = request.full_url.removeprefix("https://viz.invalid/") or "./"
        data = self.files[filename]
        if isinstance(data, Exception):
            raise data
        response = io.BytesIO(data)
        response.headers = SimpleNamespace(get_content_charset=lambda: "utf-8")
        return response

    def test_preparation_copies_lazy_assets_and_survives_offline_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch("urllib.request.urlopen", side_effect=self.response):
                result = prepare_local_metsr_vis(directory, "https://viz.invalid/", "ws://local:9999")
            assets = Path(directory, "metsr_vis")
            self.assertIn("ws://local:9999", (assets / "index.js").read_text())
            self.assertEqual((assets / self.image).read_bytes(), b"image data")
            self.assertEqual((assets / self.icon).read_bytes(), b"svg data")
            self.assertEqual(result["resource_info"], {
                "chunks": 2, "assets": 2, "total": 4, "mirrored": 4, "missing": [],
            })
            with patch("urllib.request.urlopen", side_effect=OSError("offline")):
                cached = prepare_local_metsr_vis(directory, "https://viz.invalid/", "ws://local:9999")
            self.assertEqual(cached, result)

    def test_missing_uncached_asset_is_reported_without_losing_other_assets(self):
        self.files[self.icon] = OSError("asset unavailable")
        with tempfile.TemporaryDirectory() as directory:
            with patch("urllib.request.urlopen", side_effect=self.response):
                result = prepare_local_metsr_vis(directory, "https://viz.invalid/", "ws://local:9999")
            self.assertEqual(result["resource_info"]["mirrored"], 3)
            self.assertEqual(result["resource_info"]["missing"], [
                {"file": self.icon, "error": "asset unavailable"},
            ])
            self.assertTrue(Path(directory, "metsr_vis", "index.html").is_file())

    def test_cached_v8_frontend_and_worker_are_patched_without_changing_raw_cache(self):
        self.files["index.js"] += V8_FRONTEND.encode()
        self.files["10.bundle.js"] = V8_WORKER.encode()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for session in ("first", "second"):
                download = self.response if session == "first" else OSError("offline")
                with patch("urllib.request.urlopen", side_effect=download):
                    prepare_local_metsr_vis(root / session, "https://viz.invalid/", "ws://local:9999",
                                            cache_dir=root / "cache")
                assets = root / session / "metsr_vis"
                self.assertIn("[1,3,5,6,7,8,9]", (assets / "index.js").read_text())
                self.assertEqual((assets / "10.bundle.js").read_text(), patch_binary_v9(V8_WORKER))
            cached_worker, = (root / "cache").glob("*/10.bundle.js")
            self.assertEqual(cached_worker.read_text(), V8_WORKER)


if __name__ == "__main__":
    unittest.main()
