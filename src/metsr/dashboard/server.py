"""The dashboard's web server and the experiments that it starts."""

import hmac
import http.server
import itertools
import json
import mimetypes
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import tempfile
import threading
import time
from urllib.parse import parse_qs, quote, unquote, urlsplit
import webbrowser

from .. import recording
from .._version import __version__
from ..errors import CommandRejectedError, ConfigurationError, LaunchError, MapError, MetsrError
from ..experiments import Experiment
from ..reports import METRICS, _short_names, differences, list_runs, load_run, save_report
from .monitor import ReplayMonitor, RunMonitor, TrainingMonitor

STATIC = Path(__file__).resolve().parent / "static"
_LOOPBACK = {"127.0.0.1", "localhost", "::1"}
_POLL_S = 10.0  # An idle page asks again after this time, which also tells the server that it is still open.
_JSON_LIMIT, _UPLOAD_LIMIT = 2 * 1024 ** 2, 512 * 1024 ** 2
_UPLOADS = (".zip", ".geojson", ".json", ".xml")
_TYPES = {".js": "text/javascript", ".mjs": "text/javascript", ".css": "text/css", ".html": "text/html",
          ".png": "image/png", ".svg": "image/svg+xml",
          ".json": "application/json", ".geojson": "application/geo+json", ".csv": "text/csv", ".jsonl": "text/plain",
          ".mp4": "video/mp4", ".bin": "application/octet-stream", ".txt": "text/plain", ".zip": "application/zip"}
_PAGE_POLICY = ("default-src 'self'; connect-src 'self'; img-src 'self' data: blob:; style-src 'self' 'unsafe-inline'; "
                "frame-src 'self'; frame-ancestors 'self'; form-action 'none'; base-uri 'none'")


class Dashboard:
    """A local web page to configure, start, watch and compare runs.

    It needs no simulator, CARLA or Kafka to start. ``launch(...,
    dashboard=True)`` opens one for a single run. Create it yourself to show
    several runs in one page. The server listens on this machine only, unless
    ``host`` names another address. The page then asks for the token in ``url``.
    """

    def __init__(self, host="127.0.0.1", port=0, output_dir="output", open_browser=False, interval=1.0):
        self.host, self.output_dir, self.interval = host, Path(output_dir or "output").resolve(), float(interval)
        self.token = secrets.token_urlsafe(24)
        self.monitors, self._keys, self._threads = {}, itertools.count(1), []
        self._viewers, self._version, self._changed = {}, 0, threading.Condition()
        self._uploads = self._catalog = None
        self.closed = False
        handler = type("Handler", (_Handler,), {"dashboard": self})
        try:
            self._server = _Server((host, port), handler)
        except OSError as exc:
            raise LaunchError(f"The dashboard cannot use {host}:{port}: {exc.strerror or exc}. "
                              "Choose another port, or omit it to get a free one.") from exc
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.2},
                                        name="metsr-dashboard", daemon=True)
        self._thread.start()
        if open_browser:
            self.open()

    @property
    def local(self):
        """True when only this machine can reach the page."""
        return self.host in _LOOPBACK

    @property
    def url(self):
        """Address of the page. It includes the access token when other computers can reach it."""
        host = "localhost" if self.host in ("0.0.0.0", "::") else f"[{self.host}]" if ":" in self.host else self.host
        return f"http://{host}:{self.port}/" + ("" if self.local else f"?token={self.token}")

    def open(self):
        """Open the page in the default browser."""
        webbrowser.open(self.url)
        return self

    # Shared with web requests
    # ------------------------

    def notify(self):
        """Wake pages that wait for news."""
        with self._changed:
            self._version += 1
            self._changed.notify_all()

    def open_panels(self, key):
        """Return the panels that some page shows for a run right now."""
        now = time.monotonic()
        with self._changed:
            return {panel for viewer in self._viewers.values() if viewer["key"] == key and viewer["until"] > now
                    for panel in viewer["panels"]}

    def _add(self, factory, *arguments, **options):
        key = f"r{next(self._keys)}"
        monitor = factory(self, key, *arguments, **options)
        self.monitors[key] = monitor
        self.notify()
        return monitor

    # Runs
    # ----

    def attach(self, session, title=None):
        """Show a session that a Python script drives. Call on the script's thread."""
        monitor = self._add(RunMonitor, title or session.run_id)
        monitor.attach(session)
        return monitor

    def detach(self, session):
        """Stop following a session. Its last values stay on the page."""
        for monitor in self.monitors.values():
            if getattr(monitor, "session", None) is session and monitor.driver == "script":
                status = session.record.manifest["status"] if session.record else "completed"
                error = session.record.manifest.get("error") if session.record else None
                monitor.finish("completed" if status == "running" else status, error)

    def launch(self, experiment, backend="docker"):
        """Start an experiment in the background. The page controls its clock."""
        experiment = experiment if isinstance(experiment, Experiment) else Experiment.load(experiment)
        experiment.resolve()
        source = experiment.config if isinstance(experiment.config, str) else "Custom configuration"
        monitor = self._add(RunMonitor, Path(source).stem if source.endswith(".json") else source, driver="dashboard",
                            experiment=experiment)
        monitor.note("start", "Starting the simulator")
        self._start(monitor, lambda: experiment.run(
            backend=backend, output_dir=str(self.output_dir), dashboard=_Owned(monitor, interactive=True)))
        return monitor

    def connect(self, host="localhost", port=4000, *, step_size=None, interactive=False):
        """Attach to a running simulator. It keeps running when the page lets go of it."""
        from ..simulation import connect
        session = connect(host, port, step_size=step_size, interactive=interactive)
        session.control.paused, session.control.can_reset = True, interactive
        monitor = self._add(RunMonitor, f"{host}:{port}", driver="attached")

        def follow():
            with session:
                monitor.attach(session)
                while True:
                    session.advance(1_000_000_000)  # Blocks while paused, and ends when the page detaches.
                    if session.control.reset_requested:
                        session.reset()

        self._start(monitor, follow)
        return monitor

    def _start(self, monitor, work):
        def run():
            state, error = "completed", None
            try:
                work()
            except BaseException as exc:  # Shown on the page. There is no caller to raise it to.
                state, error = "failed", str(exc) or type(exc).__name__
            session = monitor.session
            if error is None and session is not None and session.control.stopped and session.record:
                state = session.record.manifest["status"]
            elif error is None and monitor.driver == "attached":
                state = "stopped"
            monitor.finish(state, error)
        thread = threading.Thread(target=run, name=f"metsr-{monitor.key}", daemon=True)
        self._threads.append((thread, monitor))
        thread.start()

    def training(self, title, run_dir=None, **details):
        """Show a training run. Returns the monitor that receives its progress."""
        return self._add(TrainingMonitor, title, run_dir, details)

    def replay(self, run):
        """Open a recorded run: its directory, a bundle or a :class:`metsr.reports.Run`."""
        run = load_run(run)
        for monitor in self.monitors.values():
            if monitor.kind == "replay" and monitor.run.path == run.path:
                return monitor
        return self._add(ReplayMonitor, run)

    def compare(self, runs):
        """Return the address of a page that compares recorded runs."""
        monitors = [self.replay(run) for run in runs]
        query = "&".join(f"run={quote(monitor.run.id)}" for monitor in monitors)
        return f"{self.url}#compare?{query}"

    def find_run(self, identifier):
        """Return an opened or recorded run by its ID."""
        for monitor in self.monitors.values():
            if monitor.kind == "replay" and monitor.run.id == identifier:
                return monitor.run
            session = getattr(monitor, "session", None)
            if session is not None and session.record and session.run_id == identifier:
                return load_run(session.run_dir)  # A script can write to another folder.
        for item in list_runs(self.output_dir):
            if item["run_id"] == identifier:
                return load_run(item["path"])
        raise _NotFound(f"There is no recorded run {identifier!r} in {self.output_dir}")

    # Requests from the page
    # ----------------------

    def catalog(self):
        """List what the form can offer. Names whatever is missing for the rest."""
        if self._catalog is None:
            self._catalog = _catalog()
        from .. import maps
        return {**self._catalog, "version": __version__, "output_dir": str(self.output_dir), "local": self.local,
                "metrics": {name: list(value) for name, value in METRICS.items()},
                "maps": [{"name": item.name, "title": item.title or item.name, "version": item.version,
                          "network": item.network is not None, "bundled": item.name in maps._bundled()}
                         for item in maps.list_maps()]}

    def poll(self, request):
        """Wait until something changed for this page, then return it."""
        client, key, turn = str(request.get("client", ""))[:64], request.get("key"), request.get("turn") or 0
        seen, positions = request.get("seen", -1), request.get("positions") or {}
        panels = [str(name) for name in request.get("panels") or []][:30]
        deadline = time.monotonic() + (0 if seen != self._version else _POLL_S)
        with self._changed:
            if turn >= self._viewers.get(client, {}).get("turn", 0):  # A request that the page gave up can arrive after the next one.
                self._viewers[client] = {"key": key, "panels": panels, "turn": turn, "until": time.monotonic() + _POLL_S + 5}
            while self._version == seen and not self.closed and (left := deadline - time.monotonic()) > 0:
                self._changed.wait(left)
            version = self._version
            now = time.monotonic()
            self._viewers = {name: item for name, item in self._viewers.items() if item["until"] > now}
        reply = {"version": version, "runs": [monitor.summary() for monitor in list(self.monitors.values())]}
        monitor = self.monitors.get(key)
        if monitor is not None:
            reply["run"] = monitor.detail()
            reply["feeds"] = {name: feed.after(positions.get(name, 0)) for name, feed in monitor.feeds.items()}
        return reply

    def upload(self, name, stream, length):
        """Store one uploaded file and return its handle."""
        name = Path(name.replace("\\", "/")).name
        if not name.lower().endswith(_UPLOADS):
            raise MapError(f"{name or 'This file'} is not a map file. Use .zip, .geojson or .net.xml.")
        if self._uploads is None:
            self._uploads = tempfile.TemporaryDirectory(prefix="metsr-uploads-")
        identifier = secrets.token_hex(8)
        folder = Path(self._uploads.name) / identifier
        folder.mkdir()
        with open(folder / name, "wb") as sink:
            while length > 0:
                block = stream.read(min(length, 1 << 20))
                if not block:
                    raise MapError("The upload was interrupted")
                sink.write(block)
                length -= len(block)
        return {"id": identifier, "name": name}

    def _uploaded(self, identifier):
        folder = Path(self._uploads.name) / str(identifier) if self._uploads else None
        if folder is None or not re.fullmatch(r"[0-9a-f]{16}", str(identifier)) or not folder.is_dir():
            raise MapError("The uploaded file is gone. Choose it again.")
        return next(folder.iterdir())

    def import_map(self, request):
        """Register a map from uploaded files."""
        from .. import maps
        path = self._uploaded(request.get("file"))
        network = self._uploaded(request["network"]) if request.get("network") else None
        view = {name: request[name] for name in ("center", "zoom") if request.get(name) is not None}
        item = maps.import_map(path, name=request.get("name") or None, id_field=request.get("id_field") or None,
                               network=network, replace=bool(request.get("replace")), **view)
        self.notify()
        return {"name": item.name, "version": item.version, "network": item.network is not None,
                "report": item.validate()}

    # Lifetime
    # --------

    def serve_forever(self):
        """Keep the page available until Ctrl+C, then stop the runs that it started."""
        try:
            while self._thread.is_alive():
                self._thread.join(0.5)
        except KeyboardInterrupt:
            print("Stopping")
        finally:
            self.close()

    def close(self):
        """Stop the server and every run that the page started. Safe to call twice."""
        if self.closed:
            return
        self.closed = True
        for thread, monitor in self._threads:
            if thread.is_alive():
                try:
                    monitor.command("stop" if monitor.driver == "dashboard" else "detach",
                                    run_id=monitor.session.run_id if monitor.session else None)
                except CommandRejectedError:
                    pass  # It is already stopping.
        for thread, monitor in self._threads:
            thread.join(60)
        for monitor in self.monitors.values():
            monitor.close()
        self.notify()
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(5)
        if self._uploads is not None:
            self._uploads.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __repr__(self):
        return f"<metsr.Dashboard {self.url}, {len(self.monitors)} runs>"


class _Owned:
    """Stands in for the dashboard inside a run that the page started."""

    def __init__(self, monitor, interactive):
        self.monitor, self.interactive = monitor, interactive

    @property
    def url(self):
        """Address of the page."""
        return self.monitor.hub.url

    def attach(self, session):
        session.control.interactive = session.control.can_reset = self.interactive
        self.monitor.attach(session)

    def detach(self, session):
        """The run's thread reports the end, including errors."""


def _catalog():
    from ..config import resolve_config
    from ..installation import check_installation
    from ..policies import list_policies
    from ..scenarios import list_scenarios
    from ..tasks import list_tasks
    shown = ("sim_step_size", "num_etaxi", "num_ebus", "rh_demand_factor", "docker_cpus", "docker_memory", "n_threads")
    scenarios = []
    for item in list_scenarios():
        record = item.describe()
        if record["available"]:
            config = resolve_config(item)
            record["defaults"] = {name: config.get(name) for name in shown}
        scenarios.append(record)
    try:
        from ..v2x import describe_backends
        radio = describe_backends()
    except ImportError as exc:
        radio = {"error": str(exc)}
    report = check_installation()
    return {"scenarios": scenarios, "tasks": [item.describe() for item in list_tasks()],
            "policies": [{"name": item.name, "tasks": item.tasks, "description": item.description} for item in list_policies()],
            "radio": radio, "features": {name: value["ready"] for name, value in report["features"].items()},
            "backends": {name: value["status"] != "not found" for name, value in report["programs"].items()}}


# HTTP
# ----

class _NotFound(Exception):
    """Answered with 404."""


class _Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    # On Windows, address reuse would let two dashboards share one port.
    allow_reuse_address = os.name != "nt"

    def __init__(self, address, handler):
        self.address_family = socket.AF_INET6 if ":" in address[0] else socket.AF_INET
        super().__init__(address, handler)

    def server_bind(self):
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()

    def handle_error(self, request, client_address):
        """A browser that closes a tab is no error."""


class _Handler(http.server.BaseHTTPRequestHandler):
    """Routes requests to the dashboard."""

    protocol_version = "HTTP/1.1"
    dashboard = None

    def log_message(self, *_):
        pass

    # Access
    # ------

    def _allowed(self, query):
        """Refuse other host names, which a hostile web page could point at this machine."""
        dashboard = self.dashboard
        host = (self.headers.get("Host") or "").rsplit(":", 1)[0].strip("[]").lower()
        if dashboard.local:
            return host in _LOOPBACK
        cookie = re.search(r"metsr=([\w-]+)", self.headers.get("Cookie") or "")
        given = (query.get("token") or [cookie.group(1) if cookie else ""])[0] if "token" in query else \
            cookie.group(1) if cookie else self.headers.get("X-METSR-Token") or ""
        return hmac.compare_digest(given, dashboard.token)

    def _respond(self, status, body, kind="application/json", headers=()):
        self.send_response(status)
        self.send_header("Content-Type", kind + ("; charset=utf-8" if kind.startswith("text/") or "json" in kind else ""))
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, value, status=200):
        self._respond(status, json.dumps(value, default=str, allow_nan=False).encode())

    def _run(self, action):
        try:
            action()
        except _NotFound as exc:
            self._json({"error": str(exc)}, 404)
        except CommandRejectedError as exc:
            self._json({"error": str(exc)}, 409)
        except MetsrError as exc:
            self._json({"error": str(exc)}, 400)
        except (ConnectionError, TimeoutError):
            self.close_connection = True
        except Exception as exc:
            self.close_connection = True
            try:
                self._json({"error": f"{type(exc).__name__}: {exc}"}, 500)
            except OSError:
                pass

    def do_GET(self):
        address = urlsplit(self.path)
        query = parse_qs(address.query)
        if not self._allowed(query):
            self._json({"error": "Open the address that the dashboard printed."}, 403)
            return
        self._run(lambda: self._get(unquote(address.path), query))

    do_HEAD = do_GET

    def do_POST(self):
        address = urlsplit(self.path)
        length = int(self.headers.get("Content-Length") or 0)
        given = self.headers.get("X-METSR-Token") or ""
        if not self._allowed(parse_qs(address.query)) or not hmac.compare_digest(given, self.dashboard.token):
            self.close_connection = True
            self._json({"error": "This page belongs to an earlier dashboard. Reload it."}, 403)
            return
        upload = address.path == "/api/uploads"
        if length > (_UPLOAD_LIMIT if upload else _JSON_LIMIT):
            self.close_connection = True
            self._json({"error": f"The file is larger than {_UPLOAD_LIMIT // 1024 ** 2} MB" if upload else "Too long"}, 413)
            return

        def answer():
            if upload:
                name = (parse_qs(address.query).get("name") or [""])[0]
                self.close_connection = True  # A refused upload may have unread bytes.
                self._json(self.dashboard.upload(name, self.rfile, length))
                return
            try:
                request = json.loads(self.rfile.read(length) or b"{}")
            except ValueError as exc:
                raise ConfigurationError(f"The request is not valid JSON: {exc}") from exc
            if not isinstance(request, dict):
                raise ConfigurationError("The request has to be a JSON object")
            self._json(self._post(unquote(address.path), request))
        self._run(answer)

    # Routes
    # ------

    def _get(self, path, query):
        dashboard = self.dashboard
        if path in ("/", "/index.html"):
            page = (STATIC / "index.html").read_text(encoding="utf-8").replace("__TOKEN__", dashboard.token)
            cookie = [] if dashboard.local else [("Set-Cookie", f"metsr={dashboard.token}; HttpOnly; SameSite=Strict; Path=/")]
            self._respond(200, page.encode(), "text/html", [("Content-Security-Policy", _PAGE_POLICY), *cookie])
        elif match := re.fullmatch(r"/(static|viewer)/(.+)", path):
            self._file(STATIC if match[1] == "static" else STATIC / "viewer", match[2])
        elif path == "/api/catalog":
            self._json(dashboard.catalog())
        elif path == "/api/runs":
            self._json({"runs": list_runs(dashboard.output_dir), "folder": str(dashboard.output_dir)})
        elif path == "/api/compare":
            self._json(_comparison([dashboard.find_run(name) for name in query.get("run", [])]))
        elif path == "/api/report":
            self._report(query)
        elif match := re.fullmatch(r"/api/runs/([^/]+)/(config\.json|experiment\.py)", path):
            self._export(match[1], match[2])
        elif match := re.fullmatch(r"/api/runs/([^/]+)/panels/([^/]+)/([^/]+)\.jpg", path):
            monitor = dashboard.monitors.get(match[1])
            panel = monitor.panel(match[2]) if isinstance(monitor, RunMonitor) else None
            picture = next((item.jpeg() for item in panel.pictures if item.name == match[3]), None) if panel else None
            self._respond(200, picture, "image/jpeg") if picture else self._missing()
        elif match := re.fullmatch(r"/api/maps/([^/]+)/preview", path):
            from ..map_preview import write_preview
            self._respond(200, write_preview(_map(match[1])).encode(), "text/html")
        elif match := re.fullmatch(r"/maps/([^/]+)", path):
            self._json(self._map_index()) if match[1] == "index.json" else self._missing()
        elif match := re.fullmatch(r"/maps/([^/]+)/([^/]+)", path):
            self._map_file(match[1], match[2], query)
        elif match := re.fullmatch(r"/runs/([^/]+)/(.+)", path):
            self._run_file(dashboard.find_run(match[1]), match[2])
        else:
            self._missing()

    def _missing(self):
        raise _NotFound("There is nothing at this address")

    def _post(self, path, request):
        dashboard = self.dashboard
        if path == "/api/poll":
            return dashboard.poll(request)
        if path == "/api/check":
            experiment = _experiment(request)
            config = experiment.resolve()
            return {"python": experiment.to_python(), "fingerprint": config.fingerprint(), "seed": config.seed}
        if path == "/api/export":
            with tempfile.TemporaryDirectory() as folder:
                return json.loads(_experiment(request).save(Path(folder) / "run.json").read_text(encoding="utf-8"))
        if path == "/api/experiments":
            return dashboard.launch(_experiment(request), backend=request.get("backend") or "docker").summary()
        if path == "/api/attach":
            return dashboard.connect(str(request.get("host") or "localhost"), int(request.get("port") or 4000),
                                     step_size=request.get("step_size"), interactive=bool(request.get("interactive"))).summary()
        if path == "/api/maps":
            return dashboard.import_map(request)
        if path == "/api/replays":
            return dashboard.replay(dashboard.find_run(request.get("run"))).summary()
        if match := re.fullmatch(r"/api/runs/([^/]+)/panels/([^/]+)", path):
            monitor = dashboard.monitors.get(match[1])
            if not isinstance(monitor, RunMonitor):
                raise _NotFound("This run is not open in the dashboard")
            return monitor.choose(match[2], request.get("choice"), request.get("value"), request.get("run_id"))
        if match := re.fullmatch(r"/api/runs/([^/]+)/(commands|messages|remove)", path):
            monitor = dashboard.monitors.get(match[1])
            if monitor is None:
                raise _NotFound("This run is not open in the dashboard")
            if match[2] == "commands":
                return monitor.command(str(request.pop("action", "")), **request)
            if match[2] == "messages":
                radio = monitor.session.radio if getattr(monitor, "session", None) else None
                if radio is None or monitor.session.closed:
                    raise CommandRejectedError("This run has no radio")
                return radio.command(request)
            if monitor.state in ("starting", "running"):
                raise CommandRejectedError("Stop the run before you remove it from the page.")
            dashboard.monitors.pop(match[1]).close()
            dashboard.notify()
            return {"removed": match[1]}
        raise _NotFound("There is nothing at this address")

    # Files
    # -----

    def _file(self, root, name, download=None):
        """Send one file from below ``root``, with ranges so that videos can seek."""
        root = Path(root).resolve()
        path = (root / name).resolve()
        if not path.is_relative_to(root) or not path.is_file():
            self._missing()
        size, kind = path.stat().st_size, _TYPES.get(path.suffix.lower()) or mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        first, last, status = 0, size - 1, 200
        wanted = re.fullmatch(r"bytes=(\d*)-(\d*)", self.headers.get("Range") or "")
        if wanted and size and (wanted[1] or wanted[2]):
            first = int(wanted[1]) if wanted[1] else max(0, size - int(wanted[2]))
            last = min(int(wanted[2]), size - 1) if wanted[1] and wanted[2] else size - 1
            if first > last:
                self._respond(416, b"", kind, [("Content-Range", f"bytes */{size}")])
                return
            status = 206
        self.send_response(status)
        self.send_header("Content-Type", kind + ("; charset=utf-8" if kind.startswith("text/") else ""))
        self.send_header("Content-Length", str(last - first + 1))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("X-Content-Type-Options", "nosniff")
        if status == 206:
            self.send_header("Content-Range", f"bytes {first}-{last}/{size}")
        if download:
            self.send_header("Content-Disposition", f"attachment; filename*=UTF-8''{quote(download)}")
        self.end_headers()
        if self.command == "HEAD":
            return
        with open(path, "rb") as stream:
            stream.seek(first)
            left = last - first + 1
            while left > 0 and (block := stream.read(min(left, 1 << 18))):
                self.wfile.write(block)
                left -= len(block)

    def _map_index(self):
        from .. import maps
        return {"maps": [{"name": item.name, "title": item.title or item.name, "id": _VIEWER_IDS.get(item.name),
                          "config": f"{quote(item.name)}/map.json"} for item in maps.list_maps() if item.geojson or item.network]}

    def _map_file(self, name, file, query):
        item = _map(name, (query.get("version") or [None])[0])
        if file == "map.json":
            origin = [float((query.get(axis) or [0])[0]) for axis in ("x", "y")]
            version = f"?version={quote(item.version)}"
            descriptor = item.descriptor(origin=origin)
            descriptor["geojson"] += version
            self._json(descriptor)
            return
        layer = file[:-len(".geojson")] if file.endswith(".geojson") else None
        if layer == "roads":
            self._json(item.roads())
        elif layer in item.layers and layer != "thumbnail":
            self._file(item.layers[layer].parent, item.layers[layer].name)
        else:
            self._missing()

    def _run_file(self, run, name):
        """Serve the documented files of a recorded run and nothing else."""
        if name in ("roads.geojson", "map.json"):
            body = run.roads() if name == "roads.geojson" else None
            if name == "map.json" and (run.path / "map.json").is_file():
                body = json.dumps({**json.loads((run.path / "map.json").read_text(encoding="utf-8")),
                                   "geojson": "roads.geojson", "layers": {}}).encode()
            if body is None:
                raise _NotFound(f"The road map of {run.id} is not on this machine")
            self._respond(200, body)
            return
        if name.startswith(recording.LAYOUT["trajectory"] + "/") and name.endswith("/manifest.json"):
            trajectory = run.trajectory()
            if trajectory is None or f"{trajectory['metsr']['folder']}/manifest.json" != name:
                self._missing()
            self._json(trajectory)
            return
        parts = re.split(r"[\\/]", name)
        folders = {recording.LAYOUT[key] for key in ("trajectory", "video", "radio", "telemetry")}
        files = {recording.MANIFEST, *(recording.LAYOUT[key] for key in ("config", "metrics", "events"))}
        if name not in files and (parts[0] not in folders or ".." in parts):
            self._missing()
        self._file(run.path, name)

    def _export(self, key, name):
        monitor = self.dashboard.monitors.get(key)
        experiment = getattr(monitor, "experiment", None)
        if experiment is None and getattr(monitor, "session", None) is not None and monitor.session.config is not None:
            path = monitor.session.run_dir / recording.LAYOUT["config"]
            experiment = Experiment(str(path), seed=monitor.session.config.seed) if name.endswith(".py") else None
            if experiment is None:
                self._file(path.parent, path.name, download=f"{monitor.session.run_id}.json")
                return
        if experiment is None:
            raise _NotFound("This run has no saved configuration")
        if name.endswith(".py"):
            self._respond(200, experiment.to_python().encode(), "text/x-python",
                          [("Content-Disposition", "attachment; filename=experiment.py")])
            return
        with tempfile.TemporaryDirectory() as folder:
            body = experiment.save(Path(folder) / "run.json").read_bytes()
        self._respond(200, body, headers=[("Content-Disposition", "attachment; filename=experiment.json")])

    def _report(self, query):
        kind = (query.get("format") or ["html"])[0]
        if kind not in ("html", "csv", "zip"):
            raise ConfigurationError("Reports are available as html, csv or zip")
        runs = [self.dashboard.find_run(name) for name in query.get("run", [])]
        name = f"{runs[0].id}.{kind}" if len(runs) == 1 else f"comparison.{kind}"
        folder = tempfile.mkdtemp(prefix="metsr-report-")
        try:
            path = save_report(runs, Path(folder) / f"report.{kind}")
            self._file(path.parent, path.name, download=name)
        finally:
            shutil.rmtree(folder, ignore_errors=True)


# Map numbers in METS-R Vis, so that saved links keep working.
_VIEWER_IDS = {"NYC": 1, "Indiana": 2, "Birmingham": 3, **{f"Town{number:02d}": number + 3 for number in range(1, 8)},
               "Town10": 11, "Town12": 14}


def _map(name, version=None):
    from ..maps import get_map
    try:
        return get_map(name, version)
    except MapError as exc:
        raise _NotFound(str(exc)) from exc


_FIELDS = ("seed", "horizon_s", "record_s", "task", "policy", "v2x", "telemetry")


def _experiment(request):
    """Read the form. A configuration file can take the place of a scenario."""
    # An empty recording interval means "record nothing". Other empty fields mean "use the default".
    fields = {name: request[name] for name in _FIELDS if name in request and (name == "record_s" or request[name] not in (None, ""))}
    settings, source = request.get("settings") or {}, request.get("config")
    if isinstance(source, dict):
        block = source.pop("experiment", None) or {}
        if block.get("task"):
            source, settings = block["config"], {**(block.get("settings") or {}), **settings}
        fields = {**{name: value for name, value in block.items() if name in _FIELDS and (name == "record_s" or value is not None)},
                  **fields}
    elif not isinstance(source, str) or not source or source.lower().endswith(".json"):
        raise ConfigurationError("Choose a scenario or a map")
    return Experiment(source, settings, **fields)


def _comparison(runs):
    """Return the final values and time series of several runs."""
    if not runs:
        raise ConfigurationError("Choose at least one run")
    columns = [name for name in METRICS if any(row.get(name) is not None for run in runs for row in run.rows())]
    return {"names": _short_names(runs), "runs": [
        {"run_id": run.id, "status": run.status, "scenario": run.manifest.get("scenario"),
         "seed": (run.manifest.get("seeds") or {}).get("simulator"), "problems": run.problems(),
         "final": {name: run.final.get(name) for name in ("time_s", *columns)}} for run in runs],
        "differences": [{"name": name, "values": values} for name, values in differences(runs)],
        "metrics": [{"name": name, "label": METRICS[name][0], "unit": METRICS[name][1],
                     "series": [run.series(name) for run in runs]} for name in columns]}
