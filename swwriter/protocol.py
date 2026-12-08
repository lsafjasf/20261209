"""Timing and safety parameters for the deterministic takeover model."""

HEARTBEAT_MS = 200
LEASE_TTL_MS = 3_000
ELECTION_MIN_MS = 700
ELECTION_MAX_MS = 1_400
ELECTION_TIMEOUT_MS = 1_000
RETRY_INTERVAL_MS = 200
FAILOVER_LIMIT_MS = 15_000
SCENARIO_HORIZON_MS = 22_000

NODES = ("n1", "n2", "n3")
QUORUM = 2


def election_timeout(rng) -> int:
    return rng.randint(ELECTION_MIN_MS, ELECTION_MAX_MS)
