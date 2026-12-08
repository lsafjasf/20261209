"""Errors used by the single-writer protocol and scenario harness."""


class SWError(Exception):
    """Base class for swwriter errors."""


class WriteRejected(SWError):
    """A write attempt was rejected because no safe writer was available."""

    def __init__(self, reason: str, *, leader: str | None = None,
                 epoch: int | None = None, retryable: bool = True) -> None:
        super().__init__(reason)
        self.reason = reason
        self.leader = leader
        self.epoch = epoch
        self.retryable = retryable


class OpIdConflict(WriteRejected):
    """The same idempotency key was used with a different payload."""

    def __init__(self, op_id: str) -> None:
        super().__init__(f"op_id_conflict:{op_id}", retryable=False)
        self.op_id = op_id


class SafetyViolation(SWError):
    """A protocol invariant was violated by the simulated execution."""


class TakeoverTimeout(SWError):
    """A new safe writer did not become available within the SLA."""
