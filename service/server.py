"""HTTP front-end for the bounded-memory durable queue.

Endpoints:

``POST /tasks`` (also ``/submit``, ``/jobs``) raw body -> accepted task
``GET  /tasks/{id}`` task state and digest
``GET  /tasks/{id}/wait`` wait until acknowledged
``GET  /stats`` counters, queue depth, WAL and memory-maintenance data
``POST /admin/trim`` collect garbage and return heap pages to the OS
``POST /admin/compact`` checkpoint the WAL
``POST /admin/pause`` / ``/admin/resume`` pause workers (crash tests)

``POST /tasks`` returns only after the task bytes and WAL metadata are
``fsync``'d.  A 200 response therefore means a confirmed task survives
``kill -9`` and a host power loss.
"""

from __future__ import annotations

import argparse
import base64
import itertools
import json
import os
import signal
import socketserver
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from .queue import BoundedQueue, QueueConfig, READ_CHUNK

MAX_BODY_BYTES = 64 * 1024 * 1024


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class _IdSource:
    def __init__(self) -> None:
        self._counter = itertools.count(1)
        self._lock = threading.Lock()

    def next(self) -> str:
        with self._lock:
            return f"task-{next(self._counter)}"


class PoolHTTPServer(HTTPServer):
    allow_reuse_address = True
    request_queue_size = 2048
    daemon_threads = False

    def __init__(self, address, handler, *, max_workers: int = 12):
        self._pool = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="http"
        )
        super().__init__(address, handler)

    def process_request(self, request, client_address):
        try:
            self._pool.submit(
                self.process_request_thread, request, client_address
            )
        except RuntimeError:
            self.shutdown_request(request)

    def process_request_thread(self, request, client_address):
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            self.shutdown_request(request)

    def server_close(self) -> None:
        super().server_close()
        self._pool.shutdown(wait=False, cancel_futures=True)


def _build_handler(queue: BoundedQueue, ids: _IdSource):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "boundedqueue/1.0"

        def log_message(self, fmt, *args):
            return

        def _send_json(self, status: int, document) -> None:
            body = json.dumps(
                document, ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                return

        def _path_and_query(self):
            parsed = urlsplit(self.path)
            return parsed.path.rstrip("/") or "/", parse_qs(parsed.query)

        def do_HEAD(self):
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            path, query = self._path_and_query()
            if path in ("/health", "/healthz", "/ready"):
                self._send_json(200, {"ok": True, "ready": True})
                return
            if path in ("/stats", "/metrics", "/status"):
                stats = queue.stats()
                # Both nested and flat forms are accepted by older probes.
                flat = dict(stats["counters"])
                flat.update({
                    "queue": stats["queue"],
                    "counters": stats["counters"],
                    "wal": stats["wal"],
                    "wal_counters": stats["wal_counters"],
                    "wal_bytes_final": stats["wal_bytes_final"],
                    "wal_flush_ms": stats["wal_flush_ms"],
                    "memory_maintenance": stats["memory_maintenance"],
                })
                self._send_json(200, flat)
                return
            if path.startswith(("/tasks/", "/task/", "/jobs/", "/result/")):
                self._task_get(path, query)
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self):
            path, query = self._path_and_query()
            if path in ("/tasks", "/submit", "/jobs", "/enqueue", "/records"):
                self._submit(query)
                return
            if path in ("/admin/trim", "/trim"):
                self._send_json(200, queue.trim_memory("api"))
                return
            if path in ("/admin/compact", "/compact"):
                ok = queue.compact()
                self._send_json(200, {"compacted": ok})
                return
            if path in ("/admin/pause", "/pause"):
                queue.pause()
                self._send_json(200, {"paused": True})
                return
            if path in ("/admin/resume", "/resume"):
                queue.resume()
                self._send_json(200, {"paused": False})
                return
            self._send_json(404, {"error": "not found"})

        def _task_get(self, path: str, query: dict) -> None:
            parts = [unquote(part) for part in path.split("/") if part]
            if len(parts) < 2:
                self._send_json(400, {"error": "missing task id"})
                return
            task_id = parts[1]
            if len(parts) >= 3 and parts[2] in ("wait", "await"):
                try:
                    timeout = float(query.get("timeout", ["5"])[0])
                except ValueError:
                    timeout = 5.0
                result = queue.wait_for(task_id, timeout)
            else:
                result = queue.status(task_id)
            if result is None:
                self._send_json(404, {"error": "unknown task", "id": task_id})
            else:
                self._send_json(200, result)

        def _submit(self, query: dict) -> None:
            started_at = time.time()
            try:
                length = int(self.headers.get("Content-Length", "0") or "0")
            except ValueError:
                self._send_json(400, {"error": "invalid Content-Length"})
                return
            if length <= 0 or length > MAX_BODY_BYTES:
                self._send_json(413, {"error": "body missing or too large"})
                return

            task_id = (
                self.headers.get("X-Task-Id")
                or query.get("id", [""])[0]
                or ""
            )
            payload_bytes = None
            declared_size = None
            content_type = (self.headers.get("Content-Type") or "").lower()
            if "application/json" in content_type:
                try:
                    document = json.loads(self.rfile.read(length).decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    self._send_json(400, {"error": "invalid json"})
                    return
                if not isinstance(document, dict):
                    self._send_json(400, {"error": "json body must be object"})
                    return
                task_id = task_id or str(document.get("id", ""))
                declared_size = document.get("size", document.get("size_bytes"))
                encoded = document.get("data", document.get("payload"))
                if encoded is not None:
                    try:
                        payload_bytes = base64.b64decode(encoded, validate=True)
                    except Exception:
                        self._send_json(400, {"error": "data must be base64"})
                        return
            if not task_id:
                task_id = ids.next()
            if not task_id or len(task_id) > 512:
                self._send_json(400, {"error": "invalid task id"})
                return

            spool_dir = queue.config.spool_dir
            fd, path = tempfile.mkstemp(
                prefix="task-", suffix=".task", dir=spool_dir
            )
            try:
                with os.fdopen(fd, "wb", buffering=0) as stream:
                    if payload_bytes is not None:
                        stream.write(payload_bytes)
                        size = len(payload_bytes)
                    elif declared_size is not None:
                        size = int(declared_size)
                        if size < 0 or size > MAX_BODY_BYTES:
                            raise ValueError("size out of range")
                        self._write_generated(stream, size)
                    else:
                        size = self._copy_body(length, stream)
                    stream.flush()
                    os.fsync(stream.fileno())
                _fsync_dir(spool_dir)
            except Exception as exc:
                try:
                    os.unlink(path)
                except OSError:
                    pass
                self._send_json(400, {"error": str(exc)})
                return

            try:
                accepted, duplicate = queue.enqueue(
                    task_id, size, path, submitted_at=started_at
                )
            except Exception as exc:
                try:
                    os.unlink(path)
                except OSError:
                    pass
                self._send_json(500, {"error": repr(exc)})
                return
            if duplicate:
                try:
                    os.unlink(path)
                except OSError:
                    pass
            self._send_json(
                200,
                {
                    "id": task_id,
                    "accepted": True,
                    "duplicate": duplicate,
                    "size": size,
                    "status": "pending",
                },
            )

        def _copy_body(self, length: int, stream) -> int:
            remaining = length
            total = 0
            while remaining > 0:
                chunk = self.rfile.read(min(READ_CHUNK, remaining))
                if not chunk:
                    raise ValueError("truncated request body")
                stream.write(chunk)
                total += len(chunk)
                remaining -= len(chunk)
            return total

        @staticmethod
        def _write_generated(stream, size: int) -> None:
            pattern = b"bounded-memory-durable-task\n" * 2560
            remaining = size
            while remaining > 0:
                take = min(len(pattern), remaining)
                stream.write(pattern[:take])
                remaining -= take

    return Handler


def serve(
    data_dir: str,
    host: str = "127.0.0.1",
    port: int = 8642,
    *,
    workers: int = 2,
    cache_mb: int = 32,
    max_active_mb: int = 128,
    segment_mb: int = 16,
    http_workers: int = 16,
) -> None:
    config = QueueConfig(
        data_dir=data_dir,
        workers=workers,
        cache_bytes=max(0, cache_mb) * 1024 * 1024,
        max_active_bytes=max(1, max_active_mb) * 1024 * 1024,
        segment_bytes=max(1, segment_mb) * 1024 * 1024,
    )
    recovery_started = time.time()
    queue = BoundedQueue(config)
    recovery_seconds = time.time() - recovery_started
    ids = _IdSource()
    httpd = PoolHTTPServer(
        (host, port),
        _build_handler(queue, ids),
        max_workers=http_workers,
    )
    bound_port = httpd.server_address[1]

    def _request_shutdown(_signum, _frame):
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    previous_handlers = {}
    for signum in (signal.SIGTERM, signal.SIGINT):
        try:
            previous_handlers[signum] = signal.signal(signum, _request_shutdown)
        except (ValueError, OSError):
            pass

    print(
        json.dumps({
            "event": "ready",
            "host": host,
            "port": bound_port,
            "data_dir": data_dir,
            "workers": workers,
            "cache_mb": cache_mb,
            "recovery_seconds": round(recovery_seconds, 4),
            "recovered_pending": queue.stats()["counters"]["accepted_recovered"],
        }),
        flush=True,
    )
    try:
        httpd.serve_forever(poll_interval=0.1)
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
        for signum, handler in previous_handlers.items():
            try:
                signal.signal(signum, handler)
            except (ValueError, OSError):
                pass
        queue.close()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Bounded-memory durable queue")
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8642)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--cache-mb", type=int, default=32)
    parser.add_argument("--max-active-mb", type=int, default=128)
    parser.add_argument("--segment-mb", type=int, default=16)
    parser.add_argument("--http-workers", type=int, default=16)
    parser.add_argument(
        "--fsync", action="store_true", default=True,
        help="kept for compatibility; durability is always enabled",
    )
    args = parser.parse_args(argv)
    serve(
        args.data_dir,
        args.host,
        args.port,
        workers=args.workers,
        cache_mb=args.cache_mb,
        max_active_mb=args.max_active_mb,
        segment_mb=args.segment_mb,
        http_workers=args.http_workers,
    )


if __name__ == "__main__":
    main()
