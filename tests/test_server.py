from __future__ import annotations

import hashlib
import http.client
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from gateway.disk import SlowDisk
from gateway.server import GatewayServer
from gateway.store import ObjectStore


def content(tag: int, size: int) -> bytes:
    block = hashlib.sha256(f"tag-{tag}".encode()).digest()
    return (block * ((size // len(block)) + 1))[:size]


class ServerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name)
        self.store = ObjectStore(self.path, chunk_size=4096)
        self.gateway = GatewayServer(
            self.store,
            port=0,
            max_connections=128,
            max_active=32,
            max_queue=64,
            memory_budget_bytes=64 * 1024 * 1024,
        ).start()
        self.base = self.gateway.url

    def tearDown(self) -> None:
        self.gateway.stop()
        self.store.close()
        self.temp.cleanup()

    def put(self, key: str, payload: bytes):
        request = urllib.request.Request(
            f"{self.base}/objects/{key}", data=payload, method="PUT"
        )
        return urllib.request.urlopen(request)

    def test_put_get_head_delete(self) -> None:
        payload = content(1, 10_001)
        with self.put("objects/key", payload) as response:
            self.assertEqual(response.status, 201)
            body = json.loads(response.read())
            self.assertEqual(body["size"], len(payload))
            self.assertEqual(body["generation"], 1)
        with urllib.request.urlopen(f"{self.base}/objects/objects/key") as response:
            self.assertEqual(response.status, 200)
            self.assertEqual(response.read(), payload)
            self.assertEqual(response.headers["Content-Length"], str(len(payload)))
        head = urllib.request.Request(
            f"{self.base}/objects/objects/key", method="HEAD"
        )
        with urllib.request.urlopen(head) as response:
            self.assertEqual(response.status, 200)
            self.assertEqual(response.headers["Content-Length"], str(len(payload)))
            self.assertEqual(response.read(), b"")
        delete = urllib.request.Request(
            f"{self.base}/objects/objects/key", method="DELETE"
        )
        with urllib.request.urlopen(delete) as response:
            self.assertEqual(response.status, 204)
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(f"{self.base}/objects/objects/key")
        self.assertEqual(caught.exception.code, 404)
        caught.exception.close()

    def test_stats_and_health(self) -> None:
        with self.put("k", b"abc"):
            pass
        with urllib.request.urlopen(f"{self.base}/healthz") as response:
            self.assertEqual(response.status, 200)
        with urllib.request.urlopen(f"{self.base}/stats") as response:
            stats = json.loads(response.read())
        self.assertEqual(stats["store"]["objects"], 1)
        self.assertEqual(stats["admission"]["memory_budget_bytes"], 64 * 1024 * 1024)
        self.assertEqual(stats["server"]["bytes_received"], 3)

    def test_overlarge_object_is_rejected(self) -> None:
        small = ObjectStore(self.path / "small", chunk_size=4096, max_object_bytes=8)
        gateway = GatewayServer(small, port=0, max_connections=32).start()
        try:
            request = urllib.request.Request(
                f"{gateway.url}/objects/k", data=b"123456789", method="PUT"
            )
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(request)
            self.assertEqual(caught.exception.code, 413)
            caught.exception.close()
        finally:
            gateway.stop()
            small.close()

    def test_http_overwrite_keeps_old_stream_intact(self) -> None:
        disk = SlowDisk(latency_seconds=0.005, serialized=False)
        store = ObjectStore(
            self.path / "slow", chunk_size=4096, disk=disk
        )
        gateway = GatewayServer(
            store,
            port=0,
            max_connections=64,
            max_active=16,
            max_queue=32,
            memory_budget_bytes=32 * 1024 * 1024,
        ).start()
        old = content(2, 8 * 4096)
        new = content(3, 8 * 4096)
        try:
            store.put("k", old)
            host, port = gateway.address
            connection = http.client.HTTPConnection(host, port, timeout=5)
            connection.request("GET", "/objects/k")
            response = connection.getresponse()
            self.assertEqual(response.status, 200)
            first = response.read(4096)
            request = urllib.request.Request(
                f"{gateway.url}/objects/k", data=new, method="PUT"
            )
            with urllib.request.urlopen(request) as put_response:
                self.assertEqual(put_response.status, 201)
            rest = response.read()
            self.assertEqual(first + rest, old)
            connection.close()
            self.assertEqual(store.read("k"), new)
        finally:
            gateway.stop()
            store.close()

    def test_bad_key_and_missing_length(self) -> None:
        request = urllib.request.Request(
            f"{self.base}/objects/", data=b"x", method="PUT"
        )
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(request)
        self.assertEqual(caught.exception.code, 400)
        caught.exception.close()

    def test_concurrent_gets_are_all_complete(self) -> None:
        payload = content(4, 64 * 1024)
        self.store.put("k", payload)
        digest = hashlib.sha256(payload).hexdigest()
        results: list[tuple[int, str, int]] = []
        errors: list[BaseException] = []

        def reader() -> None:
            try:
                host, port = self.gateway.address
                connection = http.client.HTTPConnection(host, port, timeout=10)
                connection.request("GET", "/objects/k")
                response = connection.getresponse()
                hasher = hashlib.sha256()
                size = 0
                while True:
                    chunk = response.read(8192)
                    if not chunk:
                        break
                    hasher.update(chunk)
                    size += len(chunk)
                connection.close()
                results.append((response.status, hasher.hexdigest(), size))
            except BaseException as exc:  # pragma: no cover - assertion aid
                errors.append(exc)

        threads = [threading.Thread(target=reader) for _ in range(24)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 24)
        for status, received_hash, size in results:
            self.assertEqual(status, 200)
            self.assertEqual(received_hash, digest)
            self.assertEqual(size, len(payload))


if __name__ == "__main__":
    unittest.main()
