"""Streaming HTTP gateway in front of :class:`gateway.store.ObjectStore`.

Endpoints:

    PUT    /objects/<key>    stream a new committed generation
    GET    /objects/<key>    stream the pinned current generation
    HEAD   /objects/<key>    metadata only
    DELETE /objects/<key>    persist a tombstone
    GET    /stats            gateway, admission and store counters
    GET    /healthz          liveness

``PUT`` and ``DELETE`` are critical. ``GET`` is non-critical unless the
client sends ``X-Gateway-Critical: 1``. Only non-critical requests may be
shed, and the admission controller keeps their rolling rejection ratio
inside the configured budget.
"""

from __future__ import annotations

import json
import logging
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional
from urllib.parse import unquote, urlsplit

from .admission import AdmissionController, AdmissionRejected
from .errors import (
    IntegrityError,
    InvalidKey,
    NotFoundError,
    ObjectSizeMismatch,
    ObjectTooLarge,
    StoreError,
)
from .store import ObjectStore

LOG = logging.getLogger("gateway")


class _BoundedHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address,
        handler,
        gateway: "GatewayServer",
        max_connections: int,
    ) -> None:
        if max_connections <= 0:
            raise ValueError("max_connections must be positive")
        self.gateway = gateway
        self._connection_slots = threading.BoundedSemaphore(max_connections)
        super().__init__(server_address, handler, bind_and_activate=False)
        self.request_queue_size = max(64, min(512, max_connections))
        try:
            self.server_bind()
            self.server_activate()
        except BaseException:
            self.server_close()
            raise

    def process_request(self, request, client_address) -> None:
        if not self._connection_slots.acquire(blocking=False):
            try:
                self.gateway.admission.record_connection_rejection()
                request.sendall(
                    b"HTTP/1.1 503 Service Unavailable\r\n"
                    b"Content-Length: 0\r\nConnection: close\r\n"
                    b"Retry-After: 1\r\n\r\n"
                )
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._connection_slots.release()
            raise

    def process_request_thread(self, request, client_address) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._connection_slots.release()


class GatewayServer:
    """Owns the HTTP server, admission controller and statistics."""

    def __init__(
        self,
        store: ObjectStore,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        admission: Optional[AdmissionController] = None,
        max_connections: int = 512,
        max_active: int = 256,
        critical_reserved: int = 16,
        max_queue: int = 512,
        wait_timeout: float = 0.5,
        critical_wait_timeout: float = 5.0,
        memory_budget_bytes: int = 512 * 1024 * 1024,
        client_timeout: float = 30.0,
        reject_fraction: float = 0.10,
    ) -> None:
        if admission is None:
            chunk_size = store.chunk_size
            per_request = 2 * chunk_size + 128 * 1024
            if max_active > 1:
                critical_reserved = min(critical_reserved, max_active - 1)
            admission = AdmissionController(
                max_active=max_active,
                critical_reserved=critical_reserved,
                max_queue=max_queue,
                wait_timeout=wait_timeout,
                memory_budget_bytes=memory_budget_bytes,
                per_request_bytes=per_request,
                reject_fraction=reject_fraction,
            )
        self.store = store
        self.admission = admission
        self.critical_wait_timeout = critical_wait_timeout
        self.client_timeout = client_timeout
        self.max_connections = max_connections
        self._stats_lock = threading.Lock()
        self._stats = {
            "requests": 0,
            "responses": 0,
            "bytes_sent": 0,
            "bytes_received": 0,
            "client_disconnects": 0,
            "integrity_failures": 0,
            "rejected": 0,
        }
        self._httpd = _BoundedHTTPServer(
            (host, port), _GatewayHandler, self, max_connections
        )
        self._thread: Optional[threading.Thread] = None

    @property
    def address(self) -> tuple[str, int]:
        return self._httpd.server_address[:2]

    @property
    def url(self) -> str:
        host, port = self.address
        return f"http://{host}:{port}"

    def start(self) -> "GatewayServer":
        if self._thread is not None and self._thread.is_alive():
            return self
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="gateway-http",
            daemon=True,
        )
        self._thread.start()
        return self

    def serve_forever(self) -> None:
        self._httpd.serve_forever()

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        self._thread = None

    def __enter__(self) -> "GatewayServer":
        return self.start()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()

    def bump(self, name: str, amount: int = 1) -> None:
        with self._stats_lock:
            self._stats[name] = self._stats.get(name, 0) + amount

    def stats(self) -> dict:
        with self._stats_lock:
            server_stats = dict(self._stats)
        return {
            "server": server_stats,
            "admission": self.admission.snapshot(),
            "store": self.store.stats(),
            "connections_limit": self.max_connections,
        }


class _GatewayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "slowgw/0.1"

    # ------------------------------------------------------------------
    # Plumbing
    # ------------------------------------------------------------------

    def setup(self) -> None:
        super().setup()
        self.request.settimeout(self.server.gateway.client_timeout)
        self._headers_sent = False

    def log_message(self, fmt: str, *args) -> None:
        LOG.debug("%s - %s", self.address_string(), fmt % args)

    def _begin(self) -> None:
        self.server.gateway.bump("requests")

    def _json(
        self,
        status: int,
        payload: dict,
        *,
        close: bool = False,
        extra_headers: Optional[dict] = None,
    ) -> None:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if close:
            self.send_header("Connection", "close")
            self.close_connection = True
        for name, value in (extra_headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD" and not getattr(self, "_head_only", False):
            self.wfile.write(body)
            self.wfile.flush()
        self.server.gateway.bump("responses")

    def _empty(self, status: int, *, close: bool = False) -> None:
        self.send_response(status)
        self.send_header("Content-Length", "0")
        if close:
            self.send_header("Connection", "close")
            self.close_connection = True
        self.end_headers()
        self.server.gateway.bump("responses")

    def _reject(self, exc: AdmissionRejected) -> None:
        self.server.gateway.bump("rejected")
        self._json(
            503,
            {"error": "admission_rejected", "reason": exc.reason},
            close=True,
            extra_headers={"Retry-After": f"{exc.retry_after:.2f}"},
        )

    def _admit(self, critical: bool, timeout: Optional[float] = None):
        try:
            if critical:
                return self.server.gateway.admission.acquire(
                    True, timeout=self.server.gateway.critical_wait_timeout
                )
            return self.server.gateway.admission.acquire(False, timeout=timeout)
        except AdmissionRejected as exc:
            self._reject(exc)
            return None

    def _object_key(self) -> Optional[str]:
        path = urlsplit(self.path).path
        prefix = "/objects/"
        if not path.startswith(prefix):
            self._json(404, {"error": "not_found"}, close=True)
            return None
        key = unquote(path[len(prefix) :])
        if not key:
            self._json(400, {"error": "invalid_key"}, close=True)
            return None
        return key

    def _critical(self) -> bool:
        value = self.headers.get("X-Gateway-Critical", "")
        return value.strip().lower() in {"1", "true", "yes", "on"}

    def _disconnect(self) -> None:
        self.server.gateway.bump("client_disconnects")
        self.close_connection = True

    # ------------------------------------------------------------------
    # Endpoints
    # ------------------------------------------------------------------

    def do_GET(self) -> None:  # noqa: N802 - stdlib naming
        self._begin()
        path = urlsplit(self.path).path
        if path == "/healthz":
            self._json(200, {"status": "ok"})
            return
        if path == "/stats":
            self._json(200, self.server.gateway.stats())
            return
        key = self._object_key()
        if key is None:
            return
        lease = self._admit(self._critical())
        if lease is None:
            return
        reader = None
        try:
            reader = self.server.gateway.store.open_reader(
                key, prefetch_first=(self.command != "HEAD")
            )
            info = reader.generation
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(info.size))
            self.send_header("ETag", f'"{info.etag}"')
            self.send_header("X-Generation", str(info.generation))
            self.end_headers()
            self._headers_sent = True
            if info.size and self.command != "HEAD":
                for chunk in reader.iter_chunks():
                    self.wfile.write(chunk)
                    self.server.gateway.bump("bytes_sent", len(chunk))
            if self.command != "HEAD":
                self.wfile.flush()
            self.server.gateway.bump("responses")
        except NotFoundError:
            self._json(404, {"error": "not_found"})
        except IntegrityError as exc:
            self.server.gateway.bump("integrity_failures")
            LOG.error("integrity failure while streaming %r: %s", key, exc)
            if not self._headers_sent:
                self._json(500, {"error": "integrity_failure"}, close=True)
            else:
                self.close_connection = True
        except (BrokenPipeError, ConnectionResetError):
            self._disconnect()
        except socket.timeout:
            self._disconnect()
        finally:
            if reader is not None:
                reader.close()
            lease.release()

    def do_HEAD(self) -> None:  # noqa: N802 - stdlib naming
        self._head_only = True
        self.do_GET()

    def _body_chunks(self, length: int):
        remaining = length
        read_size = self.server.gateway.store.chunk_size
        while remaining > 0:
            piece = self.rfile.read(min(read_size, remaining))
            if not piece:
                break
            remaining -= len(piece)
            self.server.gateway.bump("bytes_received", len(piece))
            yield piece

    def do_PUT(self) -> None:  # noqa: N802 - stdlib naming
        self._begin()
        key = self._object_key()
        if key is None:
            return
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            self._json(411, {"error": "content_length_required"}, close=True)
            return
        try:
            length = int(raw_length)
        except ValueError:
            self._json(400, {"error": "invalid_content_length"}, close=True)
            return
        if length < 0:
            self._json(400, {"error": "invalid_content_length"}, close=True)
            return
        if length > self.server.gateway.store.max_object_bytes:
            self._json(413, {"error": "object_too_large"}, close=True)
            return
        lease = self._admit(True)
        if lease is None:
            return
        try:
            info = self.server.gateway.store.put_stream(
                key, self._body_chunks(length), length=length
            )
            self._json(
                201,
                {
                    "key": info.key,
                    "generation": info.generation,
                    "size": info.size,
                    "etag": info.etag,
                },
                extra_headers={"ETag": f'"{info.etag}"'},
            )
        except InvalidKey:
            self._json(400, {"error": "invalid_key"}, close=True)
        except ObjectTooLarge:
            self._json(413, {"error": "object_too_large"}, close=True)
        except ObjectSizeMismatch:
            self._json(400, {"error": "body_length_mismatch"}, close=True)
        except StoreError as exc:
            LOG.error("store failure on PUT %r: %s", key, exc)
            self._json(500, {"error": "store_failure"}, close=True)
        except (BrokenPipeError, ConnectionResetError, socket.timeout):
            self._disconnect()
        finally:
            lease.release()

    def do_DELETE(self) -> None:  # noqa: N802 - stdlib naming
        self._begin()
        key = self._object_key()
        if key is None:
            return
        lease = self._admit(True)
        if lease is None:
            return
        try:
            deleted = self.server.gateway.store.delete(key)
            if deleted:
                self._empty(204)
            else:
                self._json(404, {"error": "not_found"})
        except InvalidKey:
            self._json(400, {"error": "invalid_key"}, close=True)
        except StoreError as exc:
            LOG.error("store failure on DELETE %r: %s", key, exc)
            self._json(500, {"error": "store_failure"}, close=True)
        finally:
            lease.release()

    def do_POST(self) -> None:  # noqa: N802 - stdlib naming
        self._json(405, {"error": "method_not_allowed"}, close=True)
