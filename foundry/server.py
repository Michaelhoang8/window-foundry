"""Bounded loopback HTTP boundary for the local replay workbench."""

import argparse
import mimetypes
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from .contract import Conflict, canonical, exact, strict_json
from .runtime import Controller
from .source import ROOT


# The wet paint page is one file with its fonts, data and code inside.
ONE_FILE = (
    "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
    "font-src data:; frame-ancestors 'none'; base-uri 'none'"
)
mimetypes.add_type("font/woff2", ".woff2")


class Server(ThreadingHTTPServer):
    daemon_threads = True
    block_on_close = False

    def __init__(self, port, controller):
        self.controller = controller
        self.slots = threading.BoundedSemaphore(8)
        super().__init__(("127.0.0.1", port), Handler)

    def process_request(self, request, address):
        if not self.slots.acquire(blocking=False):
            try:
                request.sendall(b"HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()


class Handler(BaseHTTPRequestHandler):
    server_version = "WindowFoundry/2"

    def setup(self):
        self.request.settimeout(5)
        super().setup()

    def log_message(self, *_):
        pass

    def send(self, status, data, kind="application/json; charset=utf-8", filename=None):
        raw = data if isinstance(data, bytes) else canonical(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header(
            "Content-Security-Policy",
            ONE_FILE
            if getattr(self, "whole_page", False)
            else "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
        )
        if filename:
            self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        try:
            self.end_headers()
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self.close_connection = True

    def boundary(self):
        port = self.server.server_port
        allowed = {f"127.0.0.1:{port}", f"localhost:{port}"}
        if len(self.headers.get_all("Host", [])) != 1 or self.headers["Host"] not in allowed:
            raise PermissionError("Unexpected Host")
        origins = self.headers.get_all("Origin", [])
        if len(origins) > 1 or origins and origins[0] not in {"http://" + host for host in allowed}:
            raise PermissionError("Unexpected Origin")
        target = urlsplit(self.path)
        if target.query or target.fragment or target.scheme or target.netloc:
            raise ValueError("Query strings and absolute targets are not supported")
        return target.path

    def body(self):
        lengths = self.headers.get_all("Content-Length", [])
        if self.headers.get("Transfer-Encoding") or len(lengths) != 1 or not lengths[0].isdigit():
            raise ValueError("Exactly one decimal Content-Length is required")
        length = int(lengths[0])
        if not 1 <= length <= 65536:
            raise ValueError("Request body must contain 1–65536 bytes")
        if self.headers.get_content_type() != "application/json":
            raise ValueError("Content-Type must be application/json")
        deadline = time.monotonic() + 5
        chunks = []
        while length:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Request-body deadline exceeded")
            self.connection.settimeout(remaining)
            part = self.rfile.read1(min(length, 8192))
            if not part:
                raise ValueError("Incomplete request body")
            chunks.append(part)
            length -= len(part)
        return strict_json(b"".join(chunks))

    def route(self, mutate=False):
        try:
            path = self.boundary()
            controller = self.server.controller
            store = controller.store
            if not mutate:
                static = {
                    "/": ROOT / "web/index.html",
                    "/app.js": ROOT / "web/app.js",
                    "/style.css": ROOT / "web/style.css",
                    "/fonts/WetPaint.woff2": ROOT / "web/fonts/WetPaint.woff2",
                    "/fonts/Rubik.woff2": ROOT / "web/fonts/Rubik.woff2",
                    "/wet/": ROOT / "wet/index.html",
                }
                if path in static:
                    file = static[path]
                    self.whole_page = path == "/wet/"
                    kind = mimetypes.guess_type(str(file))[0] or "application/octet-stream"
                    return self.send(200, file.read_bytes(), kind)
                if path == "/api/studies":
                    return self.send(200, {"studies": store.list(), "worker": controller.status()})
                if path == "/api/source":
                    return self.send(
                        200,
                        {
                            "quality": controller.catalog.quality,
                            "manifest": controller.catalog.manifest,
                        },
                    )
                if path == "/api/observations":
                    return self.send(
                        200,
                        {
                            "source_sha256": controller.catalog.sha,
                            "records": list(controller.catalog.records.values()),
                        },
                    )
                if path.startswith("/api/source/"):
                    identifier = path.removeprefix("/api/source/")
                    if identifier not in controller.catalog.features:
                        raise KeyError("Source observation not found")
                    return self.send(200, controller.catalog.features[identifier])
            body = self.body() if mutate else None
            if path == "/api/studies" and mutate:
                exact(body, ["request_key", "settings"])
                return self.send(201, store.create(body["request_key"], body["settings"]))
            parts = path.strip("/").split("/")
            if len(parts) in (3, 4) and parts[:2] == ["api", "studies"]:
                study = parts[2]
                if not mutate:
                    if len(parts) == 3:
                        value = store.snapshot(study)
                        value["worker"] = controller.status()
                        return self.send(200, value)
                    if parts[3] == "export":
                        return self.send(
                            200,
                            store.snapshot(study, full=True),
                            filename=f"window-foundry-{study}.json",
                        )
                elif len(parts) == 4:
                    if parts[3] == "worker":
                        exact(body, ["mode", "limit", "rewind"])
                        return self.send(
                            202,
                            controller.start(study, body["mode"], body["limit"], body["rewind"]),
                        )
                    if parts[3] == "pause":
                        exact(body, [])
                        controller.stop(study)
                        return self.send(200, {"state": "pausing"})
                    if parts[3] == "crash":
                        exact(body, [])
                        controller.stop(study, crash=True)
                        return self.send(200, {"state": "worker-killed"})
            raise KeyError("Route not found")
        except PermissionError as error:
            self.send(403, {"error": str(error)})
        except Conflict as error:
            self.send(409, {"error": str(error)})
        except KeyError as error:
            self.send(404, {"error": str(error)})
        except (ValueError, TypeError) as error:
            self.send(400, {"error": str(error)})
        except TimeoutError:
            self.send(408, {"error": "Request deadline exceeded"})
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception:
            self.send(
                500,
                {
                    "error": "Local operation failed; retained checkpoints are unchanged by rejected requests"
                },
            )

    def do_GET(self):
        self.route()

    def do_POST(self):
        self.route(mutate=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8910)
    parser.add_argument("--workspace", type=Path, default=ROOT / ".runtime/demo")
    args = parser.parse_args()
    controller = Controller(args.workspace)
    server = Server(args.port, controller)
    print(f"Window Foundry http://127.0.0.1:{server.server_port}", flush=True)
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        controller.close()


if __name__ == "__main__":
    main()
