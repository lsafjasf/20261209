"""End-to-end slow-disk contract test.

The drive injects 3 ms latency on every 256 KiB read. 96 concurrent
clients stream 8 MiB objects while two writers keep replacing one of
them. The test asserts:

* every successful body is one complete committed version (no mix);
* non-critical rejection ratio stays under 10%;
* the gateway's traced memory peak stays far below 512 MiB.
"""

from __future__ import annotations

import gc
import hashlib
import http.client
import resource
import tempfile
import threading
import time
import tracemalloc
import unittest
from pathlib import Path

from gateway.admission import AdmissionController
from gateway.disk import SlowDisk
from gateway.server import GatewayServer
from gateway.store import ObjectStore

OBJECT_SIZE = 8 * 1024 * 1024
CHUNK_SIZE = 256 * 1024
READ_CLIENTS = 96
READS_PER_CLIENT = 2


def make_chunk(tag: int, index: int) -> bytes:
    seed = hashlib.sha256(f"{tag}:{index}".encode()).digest()
    return (seed * ((CHUNK_SIZE // len(seed)) + 1))[:CHUNK_SIZE]


def version(tag: int) -> list[bytes]:
    count = OBJECT_SIZE // CHUNK_SIZE
    return [make_chunk(tag, index) for index in range(count)]


def version_hash(chunks: list[bytes]) -> str:
    digest = hashlib.sha256()
    for chunk in chunks:
        digest.update(chunk)
    return digest.hexdigest()


def put_version(
    connection: http.client.HTTPConnection, key: str, chunks: list[bytes]
) -> None:
    size = sum(len(chunk) for chunk in chunks)
    connection.putrequest("PUT", f"/objects/{key}")
    connection.putheader("Content-Length", str(size))
    connection.putheader("X-Gateway-Critical", "1")
    connection.endheaders()
    for chunk in chunks:
        connection.send(chunk)
    response = connection.getresponse()
    response.read()
    if response.status != 201:
        raise AssertionError(f"PUT failed with {response.status}")


class SlowDiskContractTests(unittest.TestCase):
    def test_slow_disk_memory_rejection_and_completeness(self) -> None:
        temp = tempfile.TemporaryDirectory()
        path = Path(temp.name)
        disk = SlowDisk(latency_seconds=0.003, serialized=False)
        store = ObjectStore(
            path,
            chunk_size=CHUNK_SIZE,
            disk=disk,
            gc_grace_seconds=0.5,
        )
        store.start_gc(0.5)
        admission = AdmissionController(
            max_active=64,
            critical_reserved=8,
            max_queue=128,
            wait_timeout=2.0,
            memory_budget_bytes=512 * 1024 * 1024,
            per_request_bytes=2 * CHUNK_SIZE + 128 * 1024,
            reject_fraction=0.10,
            max_defer_seconds=5.0,
            queue_overflow=256,
        )
        gateway = GatewayServer(
            store, port=0, admission=admission, max_connections=256
        ).start()

        static_chunks = version(100)
        first_b = version(1)
        store.put_stream("a", iter(static_chunks), length=OBJECT_SIZE)
        store.put_stream("b", iter(first_b), length=OBJECT_SIZE)
        allowed = {"a": {version_hash(static_chunks)}}
        allowed.setdefault("b", set()).add(version_hash(first_b))

        stop = threading.Event()
        lock = threading.Lock()
        failures: list[str] = []
        statuses: list[int] = []
        writer_errors: list[BaseException] = []

        def reader() -> None:
            host, port = gateway.address
            try:
                connection = http.client.HTTPConnection(host, port, timeout=12)
                for index in range(READS_PER_CLIENT):
                    key = "a" if index % 2 == 0 else "b"
                    connection.request("GET", f"/objects/{key}")
                    response = connection.getresponse()
                    with lock:
                        statuses.append(response.status)
                    if response.status != 200:
                        response.read()
                        continue
                    digest = hashlib.sha256()
                    size = 0
                    while True:
                        chunk = response.read(64 * 1024)
                        if not chunk:
                            break
                        digest.update(chunk)
                        size += len(chunk)
                    with lock:
                        accepted = allowed.get(key, set())
                    if size != OBJECT_SIZE or digest.hexdigest() not in accepted:
                        with lock:
                            failures.append(
                                f"{key}: size={size} hash={digest.hexdigest()}"
                            )
                connection.close()
            except BaseException as exc:  # pragma: no cover - assertion aid
                with lock:
                    failures.append(f"reader exception: {exc!r}")

        def writer() -> None:
            host, port = gateway.address
            try:
                connection = http.client.HTTPConnection(host, port, timeout=12)
                tag = 2
                while not stop.is_set():
                    chunks = version(tag)
                    digest = version_hash(chunks)
                    with lock:
                        allowed.setdefault("b", set()).add(digest)
                    put_version(connection, "b", chunks)
                    tag += 1
                connection.close()
            except BaseException as exc:  # pragma: no cover - assertion aid
                with lock:
                    writer_errors.append(exc)

        gc.collect()
        tracemalloc.start()
        start = time.monotonic()
        read_threads = [threading.Thread(target=reader) for _ in range(READ_CLIENTS)]
        write_threads = [threading.Thread(target=writer) for _ in range(2)]
        for thread in write_threads:
            thread.start()
        for thread in read_threads:
            thread.start()
        for thread in read_threads:
            thread.join()
        stop.set()
        for thread in write_threads:
            thread.join()
        elapsed = time.monotonic() - start
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        max_rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        stats = gateway.stats()
        gateway.stop()
        store.close()
        temp.cleanup()

        self.assertEqual(failures, [])
        self.assertEqual(writer_errors, [])
        self.assertEqual(len(statuses), READ_CLIENTS * READS_PER_CLIENT)
        rejected = sum(1 for status in statuses if status != 200)
        self.assertLessEqual(rejected / len(statuses), 0.10)
        admission_stats = stats["admission"]
        self.assertLessEqual(admission_stats["rejection_ratio"], 0.10)
        self.assertLessEqual(
            admission_stats["peak_reserved_bytes"], 512 * 1024 * 1024
        )
        self.assertLess(peak, 512 * 1024 * 1024)
        self.assertLess(max_rss_kb, 512 * 1024)
        self.assertLess(elapsed, 30.0)


if __name__ == "__main__":
    unittest.main()
