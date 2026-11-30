"""Small local HTTP interface shared by the Birmingham and Town12 demos."""
from __future__ import annotations

import csv
import io
import json
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

ASSETS = Path(__file__).parent / "web"


class DashboardHTTPServer(ThreadingHTTPServer):
    # On Windows, SO_REUSEADDR can let a second process bind an active listener.
    # Exclusive binding prevents that; on Unix retain normal restart behavior.
    allow_reuse_address = not hasattr(socket, "SO_EXCLUSIVEADDRUSE")

    def server_bind(self):
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


def make_server(service, host="127.0.0.1", port=8090):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def send(self, data, content_type="application/json; charset=utf-8", status=200, filename=None):
            if not isinstance(data, bytes):
                data = json.dumps(data, allow_nan=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if filename:
                self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            service = self.server.service
            path = urlsplit(self.path).path
            try:
                if path == "/api/state":
                    self.send(service.state())
                elif path == "/api/carla":
                    after = parse_qs(urlsplit(self.path).query).get("after", [None])[0]
                    self.send(service.camera_preview(after))
                elif path == "/preview.js":
                    from utils.dashboard.preview import PREVIEW_SCRIPT
                    self.send(PREVIEW_SCRIPT.encode("utf-8"), "text/javascript; charset=utf-8")
                elif path == "/api/network":
                    self.send({"roads": service.roads, "label": service.network_label})
                elif path == "/api/export":
                    self.send(service.export(), filename="transit-experiment.json")
                elif path == "/api/export.csv":
                    rows = service.export()["history"]
                    stream = io.StringIO(newline="")
                    if rows:
                        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
                        writer.writeheader()
                        writer.writerows(rows)
                    self.send(stream.getvalue().encode("utf-8"), "text/csv; charset=utf-8", filename="transit-scores.csv")
                elif path in {"/", "/index.html", "/app.js", "/style.css"}:
                    filename = "index.html" if path == "/" else path.lstrip("/")
                    content_type = {"html": "text/html", "js": "text/javascript", "css": "text/css"}[filename.rsplit(".", 1)[1]]
                    self.send((ASSETS / filename).read_bytes(), content_type + "; charset=utf-8")
                else:
                    self.send({"error": "Not found"}, status=404)
            except Exception as exc:
                self.send({"error": str(exc)}, status=500)

        def do_POST(self):
            service = self.server.service
            try:
                # Dashboard is local. Block cross-origin web pages from commanding SIM.
                origin = self.headers.get("Origin")
                if origin and urlsplit(origin).netloc != self.headers.get("Host"):
                    self.send({"error": "Cross-origin commands are disabled"}, status=403)
                    return
                if self.headers.get("Content-Type", "").split(";", 1)[0] != "application/json":
                    self.send({"error": "Use application/json"}, status=415)
                    return
                length = int(self.headers.get("Content-Length", 0))
                if not 0 < length <= 2_000_000:
                    self.send({"error": "JSON body must be between 1 byte and 2 MB"}, status=413)
                    return
                body = json.loads(self.rfile.read(length))
                if not isinstance(body, dict):
                    raise ValueError("JSON body must be an object")
                path = urlsplit(self.path).path
                if path == "/api/scenario":
                    response = service.set_scenario(body)
                elif path == "/api/demand":
                    response = service.set_demand(body)
                elif path == "/api/deploy":
                    response = service.deploy(body.get("taxi_count"))
                elif path == "/api/step":
                    response = service.step(body.get("seconds"), body.get("auto_dispatch", True))
                elif path == "/api/dispatch":
                    service.dispatch()
                    response = service.snapshot()
                elif path == "/api/refresh":
                    response = service.snapshot()
                elif path == "/api/select_vehicle":
                    response = service.select_vehicle(body.get("vehicle_id"))
                else:
                    self.send({"error": "Not found"}, status=404)
                    return
                self.send(response)
            except (ValueError, KeyError, TypeError) as exc:
                self.send({"error": str(exc)}, status=400)
            except Exception as exc:
                self.send({"error": str(exc), "state": service.state()}, status=502)

    server = DashboardHTTPServer((host, port), Handler)
    server.service = service
    server.daemon_threads = True
    return server


def serve(service, host="127.0.0.1", port=8090, server=None):
    # The CLI reserves the HTTP port before touching the simulator. Other demos
    # can still create and bind their server here, as before.
    if server is None:
        server = make_server(service, host, port)
    server.service = service
    print(f"{service.city} transit dashboard ({service.mode}): http://{host}:{server.server_port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
