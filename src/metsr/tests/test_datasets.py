"""Downloads of larger inputs: complete, cached, interrupted, damaged and refused."""

import contextlib
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import threading
from unittest import mock

import metsr
from metsr import cli, datasets
from metsr.errors import DatasetError
from metsr.tests.test_maps import MapCase, network_text, roads

FILES = {"City/facility/road/City.net.xml": network_text().encode(), "City/facility/road/City.geojson": json.dumps(roads()).encode(),
         "City/large.bin": bytes(range(256)) * 9000}


class Source(ThreadingHTTPServer):
    """Serves the files. ``fault`` maps a path to what goes wrong, and ``requests`` lists what was asked for."""

    def __init__(self):
        self.files, self.fault, self.requests = dict(FILES), {}, []
        source = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                name = self.path.lstrip("/")
                source.requests.append(name)
                fault, data = source.fault.get(name), source.files.get(name)
                if data is None or fault == "missing":
                    return self.send_error(404)
                body = {"damaged": data[:-1] + b"?", "longer": data + data}.get(fault, data)
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body[:len(body) // 2] if fault == "cut" else body)
                if fault == "cut":
                    self.connection.close()

            def log_message(self, *_):
                pass

        super().__init__(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.serve_forever, daemon=True).start()

    def stop(self):
        self.shutdown()
        self.server_close()


class DownloadTest(MapCase):
    def setUp(self):
        super().setUp()
        self.source = Source()
        self.addCleanup(self.source.stop)
        self.entry = {"description": "A test city", "version": "7", "license": "CC0", "attribution": "Nobody", "redistribution": "Allowed",
                      "files": [{"path": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()} for name, data in FILES.items()]}
        catalog = {"repository": "http://127.0.0.1", "base_url": f"http://127.0.0.1:{self.source.server_port}/", "datasets": {"city": self.entry}}
        for patch in (mock.patch("metsr.datasets._catalog", return_value=catalog), mock.patch("metsr.datasets.time.sleep")):
            patch.start()
            self.addCleanup(patch.stop)
        self.cache = self.folder / "home" / "datasets"

    def content(self, folder):
        return {path.relative_to(folder).as_posix(): path.read_bytes() for path in folder.rglob("*") if path.is_file() and path.name != "dataset.json"}

    def test_a_clean_download_and_an_offline_repeat(self):
        self.assertEqual([(row["name"], row["installed"], row["files"]) for row in datasets.list_available()], [("city", False, 3)])
        seen = []
        folder = datasets.download("city", progress=seen.append)
        self.assertEqual((folder, self.content(folder), sum(seen)), (self.cache / "city", FILES, sum(map(len, FILES.values()))))
        self.assertEqual((datasets.verify("city"), datasets.versions(), datasets.path("city")), ([], {"city": "7"}, folder))
        self.source.stop()
        self.source.requests.clear()
        self.assertEqual(datasets.download("city"), folder)
        self.assertEqual(self.source.requests, [])
        self.assertEqual(sorted(path.name for path in self.cache.iterdir()), ["city"], "temporary folders were left behind")
        config = metsr.resolve_config({"network_file": "data/City/facility/road/City.net.xml", "map": None})
        self.assertTrue(config.input_files()["network_file"].is_relative_to(folder))

    def test_a_download_that_fails_leaves_nothing(self):
        name = "City/large.bin"
        for fault, message in (("cut", "Could not download .*large.bin: the connection ended after 1,152,000 of 2,304,000 bytes"), ("damaged", "large.bin: the download does not match its published SHA-256"),
                               ("longer", "does not match"), ("missing", "Could not download http://127.0.0.1.*404")):
            self.source.fault[name] = fault
            self.source.requests.clear()
            with self.subTest(fault):
                with self.assertRaisesRegex(DatasetError, message):
                    datasets.download("city")
                self.assertEqual(self.source.requests.count(name), 3, "each file gets three attempts")
                self.assertEqual(list(self.cache.iterdir()), [])
                with self.assertRaisesRegex(DatasetError, "not installed. Run: metsr datasets download city"):
                    datasets.path("city")
        self.source.fault = {"City/facility/road/City.geojson": "cut"}
        with mock.patch("metsr.datasets.time.sleep", side_effect=lambda _: self.source.fault.clear()):
            self.assertEqual(self.content(datasets.download("city")), FILES, "the second attempt works")

    def test_a_failed_update_keeps_the_valid_copy(self):
        folder = datasets.download("city")
        self.entry["version"] = "8"
        self.source.fault["City/large.bin"] = "damaged"
        for call in (lambda: datasets.download("city"), lambda: datasets.download("city", force=True)):
            with self.assertRaises(DatasetError):
                call()
            self.assertEqual((self.content(folder), datasets.versions()), (FILES, {"city": "7"}))
        self.source.fault.clear()
        datasets.download("city")
        self.assertEqual(datasets.versions(), {"city": "8"})
        with self.subTest("a copy that rotted on the disk"):
            (folder / "City" / "large.bin").write_bytes(b"x")
            (folder / "City" / "facility" / "road" / "City.geojson").unlink()
            self.assertEqual(sorted(datasets.verify("city")), ["City/facility/road/City.geojson is missing", "City/large.bin has 1 bytes, expected 2,304,000"])
            self.assertEqual(self.content(datasets.download("city")), FILES)

    def test_unknown_names(self):
        with self.assertRaisesRegex(DatasetError, "Unknown dataset 'town'. Available: city"):
            datasets.download("town")
        for call in (datasets.verify, datasets.path, datasets.remove):
            with self.assertRaisesRegex(DatasetError, "not installed"):
                call("town")

    def test_a_folder_that_cannot_be_written(self):
        (self.folder / "file").write_text("", encoding="utf-8")
        with mock.patch.dict("os.environ", METSR_HOME=str(self.folder / "file")), self.assertRaisesRegex(DatasetError, "Cannot write to .*Set METSR_HOME to a writable folder"):
            datasets.download("city")
        self.assertEqual(self.source.requests, [], "nothing is downloaded that cannot be stored")

    def test_the_command_line(self):
        def run(*arguments):
            text, errors = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(text), contextlib.redirect_stderr(errors):
                code = cli.main(["datasets", *arguments])
            return code or 0, text.getvalue() + errors.getvalue()
        self.assertEqual(run("download", "city")[0], 0)
        self.assertEqual(run("verify", "city")[0], 0)
        (self.cache / "city" / "City" / "large.bin").write_bytes(b"x")
        code, text = run("verify", "city")
        self.assertEqual((code, "large.bin has 1 bytes" in text), (1, True))
        code, text = run("download", "town")
        self.assertEqual((code, "Unknown dataset 'town'" in text, "Traceback" in text), (1, True, False))


class RegistrationTest(MapCase):
    def test_local_data(self):
        self.write("mine/Village/facility/road/Village.net.xml", network_text())
        self.write("mine/note.txt", "first")
        folder = datasets.register("village", self.folder / "mine", version="2", license="CC0", attribution="Us")
        self.write("mine/note.txt", "changed later")
        self.assertEqual((folder / "note.txt").read_text(encoding="utf-8"), "first")
        self.assertEqual(datasets.verify("village"), [])
        row = next(item for item in datasets.list_available() if item["name"] == "village")
        self.assertEqual([row[key] for key in ("installed", "files", "version", "license", "attribution", "redistribution")], [True, 2, "2", "CC0", "Us", "Not stated"])
        metsr.resolve_config({"network_file": "data/Village/facility/road/Village.net.xml", "map": None}).validate()
        with self.assertRaisesRegex(DatasetError, "already exists. Pass replace=True"):
            datasets.register("village", self.folder / "mine")
        datasets.register("village", self.folder / "mine", replace=True)
        self.assertEqual((folder / "note.txt").read_text(encoding="utf-8"), "changed later")
        (self.folder / "nothing").mkdir()
        for name, source, message in (("Village", "mine", "lowercase"), ("../x", "mine", "lowercase"), ("nyc", "mine", "published dataset"),
                                      ("other", "gone", "Not a folder"), ("other", "nothing", "contains no files")):
            with self.subTest(name), self.assertRaisesRegex(DatasetError, message):
                datasets.register(name, self.folder / source)
        datasets.remove("village")
        self.assertEqual(list((self.folder / "home" / "datasets").iterdir()), [])
