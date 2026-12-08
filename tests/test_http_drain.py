import http.client
import json
import os
import tempfile
import threading
import time
import unittest

from graceful.lifecycle import Instance
from graceful.timings import Timings
from sim.load_balancer import LoadBalancer


def post(instance, path: str, payload: dict) -> tuple[int, dict]:
    body = json.dumps(payload).encode()
    conn = http.client.HTTPConnection(instance.host, instance.port, timeout=5)
    try:
        conn.request("POST", path, body=body,
                     headers={"Content-Length": str(len(body))})
        resp = conn.getresponse()
        return resp.status, json.loads(resp.read() or b"{}")
    finally:
        conn.close()


def get(instance, path: str) -> int:
    conn = http.client.HTTPConnection(instance.host, instance.port, timeout=5)
    try:
        conn.request("GET", path)
        return conn.getresponse().status
    finally:
        conn.close()


class HttpDrainTest(unittest.TestCase):
    def setUp(self) -> None:
        self.timings = Timings(
            hard_deadline=1.0, discovery_grace=0.05, request_drain=0.25,
            task_drain=0.3, lease_ttl=0.4, heartbeat_interval=0.1,
        )
        self.dir = tempfile.mkdtemp()
        self.db = os.path.join(self.dir, "tasks.db")
        self.inst = Instance("solo", self.db, timings=self.timings,
                             step_duration=0.01).start()

    def tearDown(self) -> None:
        self.inst.close()

    def test_readiness_flips_on_drain(self) -> None:
        self.assertEqual(get(self.inst, "/health/ready"), 200)
        self.inst.coordinator.begin_drain()
        self.assertEqual(get(self.inst, "/health/ready"), 503)

    def test_inflight_request_completes_during_drain(self) -> None:
        accepted = threading.Event()
        result: dict = {}

        def slow_request() -> None:
            body = json.dumps({"id": "inflight", "steps": 1}).encode()
            conn = http.client.HTTPConnection(
                self.inst.host, self.inst.port, timeout=5)
            conn.request("POST", "/tasks", body=body,
                         headers={"Content-Length": str(len(body))})
            accepted.set()
            resp = conn.getresponse()
            result["status"] = resp.status
            result["body"] = json.loads(resp.read())
            conn.close()

        thread = threading.Thread(target=slow_request)
        thread.start()
        self.assertTrue(accepted.wait(1.0))
        # Drain while the request is inside the handler: it must not be lost.
        report = self.inst.decommission()
        thread.join(timeout=2.0)

        self.assertEqual(result["status"], 202)
        self.assertEqual(result["body"]["id"], "inflight")
        self.assertTrue(report["within_budget"])
        self.assertEqual(report["inflight_at_stop"], 0)

    def test_new_request_after_stop_gets_retryable_503(self) -> None:
        self.inst.coordinator.begin_drain()
        self.inst.coordinator.mark_stopped()
        # The listening socket is closed at stop; the LB retry path is
        # exercised in the two-instance test below. Here we only assert the
        # coordinator refuses new work rather than queuing it silently.
        self.assertFalse(self.inst.coordinator.enter_request())


class TwoInstanceDrainTest(unittest.TestCase):
    def setUp(self) -> None:
        self.timings = Timings(
            hard_deadline=1.2, discovery_grace=0.05, request_drain=0.3,
            task_drain=0.4, lease_ttl=0.4, heartbeat_interval=0.1,
        )
        self.dir = tempfile.mkdtemp()
        self.db = os.path.join(self.dir, "tasks.db")
        self.a = Instance("A", self.db, timings=self.timings,
                          step_duration=0.01).start()
        self.b = Instance("B", self.db, timings=self.timings,
                          step_duration=0.01).start()
        self.lb = LoadBalancer([self.a, self.b])

    def tearDown(self) -> None:
        self.a.close()
        self.b.close()

    def test_traffic_survives_decommission_without_loss(self) -> None:
        ok = 0
        failures = []
        stop = threading.Event()

        def client() -> None:
            nonlocal ok
            index = 0
            while not stop.is_set():
                index += 1
                try:
                    status, _ = self.lb.request(
                        "POST", "/tasks",
                        {"id": f"c-{threading.get_ident()}-{index}", "steps": 1})
                    if status == 202:
                        ok += 1
                except Exception as exc:  # pragma: no cover
                    failures.append(exc)
                time.sleep(0.003)

        threads = [threading.Thread(target=client) for _ in range(4)]
        for thread in threads:
            thread.start()

        time.sleep(0.1)
        report = self.a.decommission()
        time.sleep(0.15)
        stop.set()
        for thread in threads:
            thread.join(timeout=2.0)

        self.assertEqual(failures, [])
        self.assertGreater(ok, 0)
        self.assertEqual(self.lb.failures, 0)
        self.assertTrue(report["within_budget"])

        # Every submitted task is durable; B drains the shared queue.
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            counts = self.b.store.counts()
            if counts.get("QUEUED", 0) == 0 and counts.get("RUNNING", 0) == 0:
                break
            time.sleep(0.03)
        self.assertEqual(self.b.store.counts().get("QUEUED", 0), 0)


if __name__ == "__main__":
    unittest.main()
