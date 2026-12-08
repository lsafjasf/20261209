"""HTTP front-end for :class:`quota.store.QuotaStore`.

Run several processes against the same ``--db`` path to get multiple
instances sharing one durable quota store.
"""

from __future__ import annotations

import argparse
import json
import signal
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socket
import time

from .store import QuotaBusyError, QuotaNotFoundError, QuotaStore


def build_handler(store: QuotaStore) -> type[BaseHTTPRequestHandler]:
    class QuotaHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):  # quiet by default
            pass

        def _send(self, status: int, payload: dict) -> None:
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self) -> dict:
            length = int(self.headers.get("Content-Length", 0))
            if not length:
                return {}
            body = json.loads(self.rfile.read(length) or b"{}")
            if not isinstance(body, dict):
                raise json.JSONDecodeError("body must be a JSON object", "", 0)
            return body

        def _amount(self, body: dict) -> int:
            return int(body.get("amount", 1))

        def do_GET(self):
            if self.path == "/health":
                self._send(HTTPStatus.OK, {"ok": True})
                return
            parts = self.path.strip("/").split("/")
            if len(parts) != 2 or parts[0] != "quota":
                self._send(HTTPStatus.NOT_FOUND, {"error": "unknown route"})
                return
            quota = store.get(parts[1])
            self._send(
                HTTPStatus.OK if quota else HTTPStatus.NOT_FOUND,
                quota or {"error": "quota not found"},
            )

        def do_PUT(self):
            parts = self.path.strip("/").split("/")
            if len(parts) != 2 or parts[0] != "quota":
                self._send(HTTPStatus.NOT_FOUND, {"error": "unknown route"})
                return
            key = parts[1]
            try:
                total = int(self._body()["total"])
                store.create_quota(key, total)
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                self._send(HTTPStatus.BAD_REQUEST, {"error": "invalid body"})
                return
            self._send(HTTPStatus.OK, store.get(key))

        def do_POST(self):
            parts = self.path.strip("/").split("/")
            if len(parts) != 3 or parts[0] != "quota":
                self._send(HTTPStatus.NOT_FOUND, {"error": "unknown route"})
                return
            _, key, action = parts
            try:
                body = self._body()
                amount = self._amount(body) if action != "reset" else 0
            except (TypeError, ValueError, json.JSONDecodeError):
                self._send(HTTPStatus.BAD_REQUEST, {"error": "invalid body"})
                return
            try:
                if action == "acquire":
                    granted = store.try_acquire(key, amount)
                    self._send(HTTPStatus.OK, {"granted": granted})
                elif action == "release":
                    store.release(key, amount)
                    self._send(HTTPStatus.OK, store.get(key))
                elif action == "reset":
                    total = body.get("total")
                    if total is not None:
                        total = int(total)
                    store.reset(key, total)
                    self._send(HTTPStatus.OK, store.get(key))
                else:
                    self._send(HTTPStatus.NOT_FOUND, {"error": "unknown route"})
            except QuotaNotFoundError:
                self._send(HTTPStatus.NOT_FOUND, {"error": "quota not found"})
            except QuotaBusyError:
                self._send(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "try again"})
            except ValueError as exc:
                self._send(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    return QuotaHandler


class NodelayHTTPServer(ThreadingHTTPServer):
    """Threading HTTP server that disables Nagle's algorithm.

    Small JSON responses otherwise interact badly with delayed ACKs and add
    a ~40 ms stall to every keep-alive request.
    """

    def get_request(self):
        sock, addr = self.socket.accept()
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return sock, addr


def serve(db_path: str, host: str, port: int, sync: str = "FULL") -> None:
    store = QuotaStore(db_path, sync=sync)
    httpd = None
    last_error = None
    for _ in range(30):
        try:
            httpd = NodelayHTTPServer((host, port), build_handler(store))
            break
        except OSError as exc:
            last_error = exc
            time.sleep(0.2)
    if httpd is None:
        store.close()
        raise last_error

    def shutdown_handler(_signum, _frame):
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, shutdown_handler)
    signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        httpd.serve_forever()
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        httpd.server_close()
        store.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Durable multi-instance quota service")
    parser.add_argument("--db", required=True, help="SQLite database file path")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--sync", choices=["FULL", "NORMAL"], default="FULL")
    args = parser.parse_args()
    serve(args.db, args.host, args.port, args.sync)


if __name__ == "__main__":
    main()
