"""HTTP front-end for :class:`durlog.DurableLog`.

Endpoints
---------
``POST /records``   body = raw record bytes -> ``{"id": N}`` after fsync
``GET  /records``   newline-delimited JSON for every durable record
``GET  /records/N`` one record as JSON
``GET  /stats``     counters and recovery information
``GET  /healthz``   readiness probe (200 only after recovery finished)

Every 200 response from ``POST /records`` means the record is already on
persistent media (fsync'd); no response is ever sent before that point.
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .wal import DurableLog, MAX_PAYLOAD_BYTES


def _build_handler(log: DurableLog, started_at: float):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):  # silence default access log
            return

        def _send_json(self, status: int, document) -> None:
            body = json.dumps(document).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = self.path.split("?", 1)[0]
            if path == "/healthz":
                self._send_json(200, {"ok": True})
            elif path == "/stats":
                stats = log.stats()
                stats["uptime_seconds"] = round(time.time() - started_at, 3)
                stats["recovery"] = log.recovery
                self._send_json(200, stats)
            elif path == "/records":
                self._scan_records()
            elif path.startswith("/records/"):
                self._get_one(path[len("/records/") :])
            else:
                self._send_json(404, {"error": "not found"})

        def do_POST(self):
            path = self.path.split("?", 1)[0]
            if path != "/records":
                self._send_json(404, {"error": "not found"})
                return
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0:
                self._send_json(400, {"error": "empty body"})
                return
            if length > MAX_PAYLOAD_BYTES:
                self._send_json(413, {"error": "payload too large"})
                return
            payload = self.rfile.read(length)
            try:
                record_id = log.append(payload)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
                return
            self._send_json(200, {"id": record_id})

        def _scan_records(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()

            def write_chunk(body: bytes) -> bool:
                try:
                    self.wfile.write(f"{len(body):X}\r\n".encode("ascii"))
                    self.wfile.write(body)
                    self.wfile.write(b"\r\n")
                except (BrokenPipeError, ConnectionResetError):
                    return False
                return True

            try:
                for record_id, payload in log.scan():
                    line = (
                        json.dumps(
                            {"id": record_id, "data": payload.decode("latin-1")},
                            ensure_ascii=False,
                        )
                        + "\n"
                    )
                    if not write_chunk(line.encode("utf-8")):
                        return
            except (BrokenPipeError, ConnectionResetError):
                return
            if not write_chunk(b""):
                return
            self.wfile.flush()

        def _get_one(self, raw_id: str) -> None:
            try:
                wanted = int(raw_id)
            except ValueError:
                self._send_json(400, {"error": "id must be an integer"})
                return
            for record_id, payload in log.scan():
                if record_id == wanted:
                    self._send_json(
                        200,
                        {"id": record_id, "data": payload.decode("latin-1")},
                    )
                    return
                if record_id > wanted:
                    break
            self._send_json(404, {"error": "record not found"})

    return Handler


class ReusableHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def serve(
    data_dir: str,
    host: str = "127.0.0.1",
    port: int = 8642,
    segment_mb: int = 64,
) -> None:
    started_at = time.time()
    recovery_start = time.time()
    log = DurableLog(data_dir, segment_bytes=segment_mb * 1024 * 1024)
    recovery_seconds = time.time() - recovery_start
    httpd = ReusableHTTPServer(
        (host, port), _build_handler(log, started_at)
    )
    print(
        json.dumps(
            {
                "event": "ready",
                "host": host,
                "port": port,
                "data_dir": data_dir,
                "recovery_seconds": round(recovery_seconds, 4),
                "recovery": log.recovery,
            }
        ),
        flush=True,
    )
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.shutdown()
        httpd.server_close()
        log.close()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Durable record service")
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8642)
    parser.add_argument("--segment-mb", type=int, default=64)
    args = parser.parse_args(argv)
    serve(args.data_dir, args.host, args.port, args.segment_mb)


if __name__ == "__main__":
    main()
