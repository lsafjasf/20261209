import time
import unittest

from graceful.drain import DrainCoordinator, State
from graceful.timings import Timings


class DrainCoordinatorTest(unittest.TestCase):
    def setUp(self) -> None:
        self.timings = Timings().scaled(0.01)
        self.coord = DrainCoordinator(self.timings)

    def test_state_transitions_and_deadline(self) -> None:
        self.assertIs(self.coord.state, State.RUNNING)
        self.assertTrue(self.coord.enter_request())
        self.assertEqual(self.coord.inflight, 1)

        deadline = self.coord.begin_drain()
        self.assertIs(self.coord.state, State.DRAINING)
        self.assertTrue(self.coord.should_cancel())
        self.assertAlmostEqual(deadline - time.monotonic(),
                               self.timings.hard_deadline, delta=0.05)

        # Requests already accepted keep being tracked during drain.
        self.assertTrue(self.coord.enter_request())
        self.assertEqual(self.coord.inflight, 2)
        self.coord.exit_request()
        self.coord.exit_request()

        self.coord.mark_stopped()
        self.assertFalse(self.coord.enter_request(),
                         "after STOP, new work must be refused (503)")

    def test_wait_inflight_is_bounded(self) -> None:
        self.coord.enter_request()
        self.coord.begin_drain()
        start = time.monotonic()
        drained = self.coord.wait_inflight(0.05)
        elapsed = time.monotonic() - start
        self.assertFalse(drained)
        self.assertLess(elapsed, 0.2, "wait must return at its timeout, never hang")
        self.coord.exit_request()
        self.assertTrue(self.coord.wait_inflight(1.0))

    def test_remaining_never_negative(self) -> None:
        self.coord.begin_drain()
        time.sleep(self.timings.hard_deadline + 0.02)
        self.assertEqual(self.coord.remaining(), 0.0)

    def test_begin_drain_is_idempotent(self) -> None:
        first = self.coord.begin_drain()
        second = self.coord.begin_drain()
        self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
