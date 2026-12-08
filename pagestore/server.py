"""Minimal HTTP front-end for the crash-safe page store.

Endpoints::

    GET  /healthz                 -> 200 ok
    PUT  /pages/<id>   raw body   -> 200 {"seq": N} after the WAL fsync
    GET  /pages/<id>              -> 200 raw payload / 404
    HEAD /pages/<id>              -> 200 with X-Page-Seq header
    GET  /stats                   -> 200 JSON counters

Run with::

    python -m pagestore.server --root ./data --port 8080

A successful PUT response is the durability point: it is sent only after
the version is fsync'd in the WAL, so every acknowledged write survives
SIGKILL and comes back during recovery.
"""

from __future__ import annotations

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .store import PageNotFoundError, PageStore


def build_handler(store: PageStore):
    class PageHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args) -> None:  # silence stderr noise
            return

        def _send_json(self, status: int, document: dict) -> None:
            body = json.dumps(document).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path == "/healthz":
                self._send_json(200, {"ok": True})
                return
            if self.path == "/stats":
                self._send_json(200, vars(store.stats))
                return
            page_id = self._page_id()
            if page_id is None:
                self._send_json(404, {"error": "unknown route"})
                return
            try:
                payload = store.read_page(page_id)
            except PageNotFoundError:
                self._send_json(404, {"error": "page not found"})
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_HEAD(self) -> None:
            page_id = self._page_id()
            if page_id is None:
                self._send_json(404, {"error": "unknown route"})
                return
            try:
                seq = store.latest_page_seq(page_id)
            except PageNotFoundError:
                self._send_json(404, {"error": "page not found"})
                return
            self.send_response(200)
            self.send_header("X-Page-Seq", str(seq))
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_PUT(self) -> None:
            page_id = self._page_id()
            if page_id is None:
                self._send_json(404, {"error": "unknown route"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            payload = self.rfile.read(length) if length else b""
            seq = store.write_page(page_id, payload)
            self._send_json(200, {"seq": seq})

        def _page_id(self) -> int | None:
            prefix = "/pages/"
            if not self.path.startswith(prefix):
                return None
            token = self.path[len(prefix) :].split("?", 1)[0]
            if not token.isdigit():
                return None
            return int(token)

    return PageHandler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Crash-safe page store server")
    parser.add_argument("--root", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--checkpoint-interval", type=float, default=0.25)
    args = parser.parse_args(argv)

    store = PageStore(args.root, checkpoint_interval=args.checkpoint_interval)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), build_handler(store))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.server_close()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
