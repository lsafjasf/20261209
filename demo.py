"""Small end-to-end demonstration of the slow-disk gateway contract."""

from __future__ import annotations

import gc
import hashlib
import http.client
import json
import tempfile
import threading
import time
import tracemalloc

from gateway.admission import AdmissionController
from gateway.disk import SlowDisk
from gateway.server import GatewayServer
from gateway.store import ObjectStore

OBJECT_SIZE = 4 * 1024 * 1024
CHUNK = 256 * 1024
CLIENTS = 32


def chunks_for(tag: int) -> list[bytes]:
    result = []
    for index in range(OBJECT_SIZE // CHUNK):
        seed = hashlib.sha256(f"{tag}:{index}".encode()).digest()
        result.append((seed * ((CHUNK // len(seed)) + 1))[:CHUNK])
    return result


def digest(chunks: list[bytes]) -> str:
    hasher = hashlib.sha256()
    for chunk in chunks:
        hasher.update(chunk)
    return hasher.hexdigest()


def main() -> int:
    temp = tempfile.TemporaryDirectory(prefix="slowgw-demo-")
    store = ObjectStore(
        temp.name,
        chunk_size=CHUNK,
        disk=SlowDisk(latency_seconds=0.002, serialized=False),
        gc_grace_seconds=0.5,
    )
    store.start_gc(0.5)
    admission = AdmissionController(
        max_active=32,
        critical_reserved=4,
        max_queue=64,
        wait_timeout=1.0,
        memory_budget_bytes=512 * 1024 * 1024,
        per_request_bytes=2 * CHUNK + 128 * 1024,
        max_defer_seconds=3.0,
        queue_overflow=128,
    )
    gateway = GatewayServer(store, port=0, admission=admission).start()

    a = chunks_for(100)
    b = chunks_for(1)
    store.put_stream("a", iter(a), length=OBJECT_SIZE)
    store.put_stream("b", iter(b), length=OBJECT_SIZE)
    allowed = {"a": {digest(a)}, "b": {digest(b)}}
    stop = threading.Event()
    lock = threading.Lock()
    statuses: list[int] = []
    failures: list[str] = []
    writes = 0

    def reader() -> None:
        host, port = gateway.address
        try:
            connection = http.client.HTTPConnection(host, port, timeout=10)
            for index in range(2):
                key = "a" if index == 0 else "b"
                connection.request("GET", f"/objects/{key}")
                response = connection.getresponse()
                with lock:
                    statuses.append(response.status)
                if response.status != 200:
                    response.read()
                    continue
                hasher = hashlib.sha256()
                size = 0
                while True:
                    chunk = response.read(64 * 1024)
                    if not chunk:
                        break
                    hasher.update(chunk)
                    size += len(chunk)
                if size != OBJECT_SIZE or hasher.hexdigest() not in allowed[key]:
                    with lock:
                        failures.append(key)
            connection.close()
        except BaseException as exc:  # pragma: no cover
            with lock:
                failures.append(repr(exc))

    def writer() -> None:
        nonlocal writes
        host, port = gateway.address
        connection = http.client.HTTPConnection(host, port, timeout=10)
        tag = 2
        while not stop.is_set():
            parts = chunks_for(tag)
            with lock:
                allowed["b"].add(digest(parts))
                writes += 1
            connection.putrequest("PUT", "/objects/b")
            connection.putheader("Content-Length", str(OBJECT_SIZE))
            connection.endheaders()
            for part in parts:
                connection.send(part)
            response = connection.getresponse()
            response.read()
            tag += 1
        connection.close()

    gc.collect()
    tracemalloc.start()
    started = time.monotonic()
    threads = [threading.Thread(target=reader) for _ in range(CLIENTS)]
    writers = [threading.Thread(target=writer)]
    for thread in writers:
        thread.start()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    stop.set()
    for thread in writers:
        thread.join()
    elapsed = time.monotonic() - started
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    stats = gateway.stats()
    gateway.stop()
    store.close()
    temp.cleanup()

    ok = sum(1 for status in statuses if status == 200)
    output = {
        "reads": len(statuses),
        "ok": ok,
        "rejected": len(statuses) - ok,
        "rejection_ratio": (len(statuses) - ok) / len(statuses),
        "complete_versions_only": not failures,
        "failures": failures,
        "duration_seconds": elapsed,
        "traced_peak_mb": peak / (1024 * 1024),
        "peak_reserved_mb": stats["admission"]["peak_reserved_bytes"]
        / (1024 * 1024),
        "memory_budget_mb": 512,
        "concurrent_overwrites": writes,
        "store": stats["store"],
    }
    print(json.dumps(output, indent=2, sort_keys=True))
    passed = (
        not failures
        and output["rejection_ratio"] <= 0.10
        and peak < 512 * 1024 * 1024
    )
    print("PASS" if passed else "FAIL")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
