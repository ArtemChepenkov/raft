"""HTTP framing only; client API and inter-node RPCs have separate handlers."""
from __future__ import annotations

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from .client_api import ClientAPI, validation_error
from .rpc_api import RaftRPCAPI
from .state_machine import MAX_REQUEST_BYTES


class RaftHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(self, address, node, *, client_timeout=5.0):
        super().__init__(address, RaftRequestHandler)
        self.routes = {**ClientAPI(node, client_timeout).routes(),
                       **RaftRPCAPI(node).routes()}


class RaftRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        self.connection.settimeout(15.0)

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def _dispatch(self, method):
        parsed = urlsplit(self.path)
        handler = self.server.routes.get((method, parsed.path))
        if handler is None:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "route_not_found"})
            return
        try:
            payload = self._read_json() if method == "POST" else parse_qs(
                parsed.query, keep_blank_values=True, encoding="utf-8", errors="strict"
            )
            if parsed.path.startswith("/raft/") and not isinstance(payload, dict):
                raise ValueError("RPC body must be an object")
            status, response = handler(payload)
        except (TimeoutError, ConnectionError):
            return
        except (ValueError, UnicodeError, RecursionError) as exc:
            if parsed.path == "/query":
                status, response = validation_error(
                    ["body" if method == "POST" else "query"], str(exc)
                )
            else:
                status, response = HTTPStatus.BAD_REQUEST, {"error": str(exc)}
        try:
            self._send_json(status, response)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            pass

    def _read_json(self):
        if self.headers.get_content_type() != "application/json":
            raise ValueError("Content-Type must be application/json")
        length = self.headers.get("Content-Length")
        if length is None:
            raise ValueError("Content-Length is required")
        length = int(length)
        if not 0 <= length <= MAX_REQUEST_BYTES:
            raise ValueError("request body is too large")
        def invalid_constant(value):
            raise ValueError("non-finite JSON number: " + value)
        return json.loads(self.rfile.read(length).decode("utf-8"),
                          parse_constant=invalid_constant)

    def _send_json(self, status, payload):
        body = (json.dumps(payload, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
                + "\n").encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        if status == HTTPStatus.TEMPORARY_REDIRECT:
            self.send_header("Location", payload["leader_url"].rstrip("/") + self.path)
        if status == HTTPStatus.SERVICE_UNAVAILABLE:
            self.send_header("Retry-After", "1")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        return
