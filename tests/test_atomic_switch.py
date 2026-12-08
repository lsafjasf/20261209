"""Constraint tests for atomic config switching and rollback.

SLOs under test:
- switch completes within 2s (plus the granted 500ms grace -> 2.5s hard cap)
- error rate stays below 0.1% during a switch
- memory growth stays within 64 MB across many switches
- bad configs never crash the service and never reach readers
- error requests keep their original (fast) exposure time
"""

import gc
import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src.atomic_config import (  # noqa: E402
    AtomicConfig,
    ConfigError,
    make_bounded_validator,
)
from src.service import Service  # noqa: E402

GOOD_V1 = {"timeout_ms": 500, "feature_flags": {"a": True}, "rate_limit": 100}
GOOD_V2 = {"timeout_ms": 250, "feature_flags": {"a": True, "b": True},
           "rate_limit": 200}

SWITCH_HARD_CAP_S = 2.5  # 2s limit + 500ms granted grace
ERROR_RATE_CAP = 0.001
MEMORY_CAP_BYTES = 64 * 1024 * 1024


def make_service() -> Service:
    validator = make_bounded_validator(
        required_keys=("timeout_ms", "rate_limit"),
        ranges={"timeout_ms": (1, 10_000), "rate_limit": (1, 100_000)},
    )
    return Service(AtomicConfig(GOOD_V1, validator=validator))


def drive_load(service: Service, stop: threading.Event,
               latencies: list, bad_every: int = 0) -> None:
    count = 0
    while not stop.is_set():
        count += 1
        bad = bad_every > 0 and count % bad_every == 0
        start = time.perf_counter()
        service.handle_request({"bad": bad, "id": count})
        latencies.append((bad, time.perf_counter() - start))


class AtomicityTest(unittest.TestCase):
    def test_no_mixed_versions_during_switch(self) -> None:
        service = make_service()
        stop = threading.Event()
        failures: list = []
        observed_versions: set = set()

        def reader() -> None:
            try:
                while not stop.is_set():
                    response = service.handle_request({"id": 1})
                    observed_versions.add(response.config_version)
                    expected = (
                        GOOD_V1
                        if response.config_version % 2 == 1
                        else GOOD_V2
                    )
                    for payload in response.body.values():
                        # Every component in this response must reflect the
                        # SAME snapshot -- no half-old/half-new request.
                        assert payload["timeout_ms"] == expected["timeout_ms"]
                        assert payload["flags"] == expected["feature_flags"]
            except AssertionError as exc:
                failures.append(exc)

        threads = [threading.Thread(target=reader) for _ in range(8)]
        for thread in threads:
            thread.start()
        deadline = time.monotonic() + 0.5
        while time.monotonic() < deadline:
            service.config.reload(GOOD_V2)
            service.config.reload(GOOD_V1)
        stop.set()
        for thread in threads:
            thread.join()

        self.assertEqual(failures, [], f"mixed versions observed: {failures}")
        # Reloads really happened mid-traffic (versions are monotonic).
        self.assertGreaterEqual(len(observed_versions), 2)

    def test_whole_request_sees_one_snapshot(self) -> None:
        service = make_service()
        response = service.handle_request({"id": 1})
        self.assertEqual(response.status, 200)
        self.assertEqual(len(response.body), len(service.components))


class BadConfigTest(unittest.TestCase):
    def test_bad_config_rejected_and_service_survives(self) -> None:
        service = make_service()
        bad_configs = [
            {},
            {"timeout_ms": -5, "rate_limit": 100},
            {"rate_limit": 100},  # missing required key
            {"timeout_ms": 500, "rate_limit": "not-a-number"},
            {"timeout_ms": 500, "rate_limit": 10**9},
        ]
        for bad in bad_configs:
            with self.assertRaises(ConfigError):
                service.config.reload(bad)
            response = service.handle_request({"id": 1})
            self.assertEqual(response.status, 200)
            self.assertEqual(response.config_version, 1)
        self.assertEqual(service.config.get().values, GOOD_V1)

    def test_rollback_on_health_check_failure(self) -> None:
        def health_check(snapshot) -> None:
            if snapshot.values.get("rate_limit", 0) > 150:
                raise RuntimeError("downstream rejects rate_limit")

        config = AtomicConfig(
            GOOD_V1,
            validator=make_bounded_validator(
                required_keys=("timeout_ms", "rate_limit")
            ),
            health_check=health_check,
        )
        with self.assertRaises(ConfigError):
            config.reload(GOOD_V2)  # rate_limit=200 -> health check fails
        self.assertEqual(config.get().version, 1)
        self.assertEqual(config.get().values, GOOD_V1)

        ok = dict(GOOD_V2, rate_limit=120)
        config.reload(ok)
        self.assertEqual(config.get().values, ok)


class SloTest(unittest.TestCase):
    def test_switch_latency_within_cap(self) -> None:
        service = make_service()
        for _ in range(50):
            start = time.perf_counter()
            service.config.reload(GOOD_V2)
            elapsed = time.perf_counter() - start
            self.assertLessEqual(
                elapsed, SWITCH_HARD_CAP_S,
                f"switch took {elapsed:.3f}s > {SWITCH_HARD_CAP_S}s cap",
            )
            service.config.reload(GOOD_V1)

    def test_error_rate_below_cap_during_switch(self) -> None:
        service = make_service()
        stop = threading.Event()
        latencies: list = []
        threads = [
            threading.Thread(target=drive_load, args=(service, stop, latencies))
            for _ in range(8)
        ]
        for thread in threads:
            thread.start()
        for _ in range(30):
            service.config.reload(GOOD_V2)
            service.config.reload(GOOD_V1)
        stop.set()
        for thread in threads:
            thread.join()

        self.assertGreater(service.total_requests, 1000)
        self.assertEqual(
            service.error_requests, 0,
            "switching must not turn healthy requests into errors",
        )
        self.assertLessEqual(service.error_rate, ERROR_RATE_CAP)

    def test_memory_growth_within_cap(self) -> None:
        service = make_service()
        gc.collect()
        baseline = _rss_bytes()
        for _ in range(2000):
            service.config.reload(GOOD_V2)
            service.config.reload(GOOD_V1)
        gc.collect()
        growth = _rss_bytes() - baseline
        self.assertLessEqual(
            growth, MEMORY_CAP_BYTES,
            f"memory grew {growth / 2**20:.1f} MB > 64 MB cap",
        )

    def test_error_request_exposure_not_extended(self) -> None:
        service = make_service()
        stop = threading.Event()
        latencies: list = []
        threads = [
            threading.Thread(
                target=drive_load, args=(service, stop, latencies, 10)
            )
            for _ in range(4)
        ]
        for thread in threads:
            thread.start()
        for _ in range(20):
            service.config.reload(GOOD_V2)
            service.config.reload(GOOD_V1)
        stop.set()
        for thread in threads:
            thread.join()

        bad = sorted(lat for is_bad, lat in latencies if is_bad)
        good = sorted(lat for is_bad, lat in latencies if not is_bad)
        self.assertTrue(bad and good)
        p95_bad = bad[int(len(bad) * 0.95)]
        p95_good = good[int(len(good) * 0.95)]
        self.assertLessEqual(
            p95_bad, p95_good * 2 + 0.001,
            f"error p95 {p95_bad * 1e3:.3f}ms exceeds good p95 "
            f"{p95_good * 1e3:.3f}ms",
        )


def _rss_bytes() -> int:
    with open("/proc/self/status") as fh:
        for line in fh:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    raise RuntimeError("VmRSS not found")


if __name__ == "__main__":
    unittest.main()
