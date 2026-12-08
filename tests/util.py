"""Shared test helpers."""

from __future__ import annotations

from shardkv import Cluster, LatencyModel, LatencyProfile, MigrationConfig
from shardkv.routing import range_plan


def fast_migration_config(**overrides) -> MigrationConfig:
    params = dict(
        batch_frames=128,
        batch_pause_ms=0.0,
        tail_pause_ms=0.0,
        grace_seconds=0.0,
        rpc_retries=5,
        retry_backoff_ms=0.0,
    )
    params.update(overrides)
    return MigrationConfig(**params)


def make_cluster(node_ids=("n0", "n1", "n2"), slot_count: int = 256,
                 planner=range_plan, profile: str | None = None,
                 fault=None, journal=None, migration_config=None,
                 read_stats=None, write_stats=None) -> Cluster:
    latency = LatencyModel(LatencyProfile.off())
    if profile == "sim":
        latency = LatencyModel(LatencyProfile.simulated())
    elif profile == "adversarial":
        latency = LatencyModel(LatencyProfile.adversarial())
    return Cluster(
        list(node_ids),
        slot_count=slot_count,
        planner=planner,
        latency=latency,
        fault=fault,
        journal=journal,
        migration_config=migration_config or fast_migration_config(),
        read_stats=read_stats,
        write_stats=write_stats,
    )


def seed_simple(cluster: Cluster, count: int, prefix: str = "k"):
    from shardkv import ShardClient
    client = ShardClient(cluster, client_id="seed")
    expected: dict[str, bytes] = {}
    acks = []
    for index in range(count):
        key = f"{prefix}-{index}"
        value = f"v-{index}".encode()
        acks.append(client.put(key, value))
        expected[key] = value
    return client, expected, acks
