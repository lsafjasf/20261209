import unittest

from replica import RateLimiter


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class ThrottleTests(unittest.TestCase):
    def test_rate_limit_accounts_for_burst_and_waits(self):
        fake = FakeClock()
        limiter = RateLimiter(
            1000, burst_seconds=1.0, clock=fake.clock, sleep=fake.sleep
        )
        waited = limiter.consume(5000)
        self.assertAlmostEqual(waited, 4.0)
        self.assertGreaterEqual(fake.now, 4.0)

    def test_unlimited_is_noop(self):
        limiter = RateLimiter(None)
        self.assertEqual(limiter.consume(10**12), 0.0)


if __name__ == "__main__":
    unittest.main()
