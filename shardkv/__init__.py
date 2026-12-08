"""shardkv: routing-safe sharded KV with zero-loss, exactly-once migration.

Public API:

>>> from shardkv import Cluster, ShardClient, MigrationConfig
>>> cluster = Cluster(["n0", "n1", "n2"])
>>> client = ShardClient(cluster)
>>> client.put("k1", b"v1")
>>> client.get("k1")
b'v1'
>>> handle = cluster.resize(["n0", "n1", "n2", "n3"], background=True)
>>> cluster.wait_migration(handle)
>>> cluster.audit().ok
True
"""

from .client import PutAck, ShardClient
from .cluster import AuditReport, Cluster
from .errors import (
    InvariantViolation,
    MigrationError,
    MigrationFailure,
    RouteMoved,
    ShardKVError,
    TransportError,
)
from .latency import LatencyModel, LatencyProfile, LatencyStats
from .migration import MigrationConfig, MigrationHandle, MigrationManager, SlotMigration
from .node import Node, ReadResult, WriteResult
from .routing import (
    DEFAULT_SLOT_COUNT,
    MetadataCoordinator,
    RoutingTable,
    explicit_plan,
    hrw_plan,
    range_plan,
    slot_for_key,
    fnv1a64,
)
from .storage import Frame, PutOutcome, SlotStore
from .transport import Transport, TransientFaults
from .journal import MigrationJournal
from .workload import TrafficConfig, TrafficResult, reconcile, run_traffic, seed_keys
from .naive import NaiveShardCluster

__version__ = "1.0.0"

__all__ = [
    "Cluster",
    "ShardClient",
    "PutAck",
    "AuditReport",
    "MigrationConfig",
    "MigrationHandle",
    "MigrationManager",
    "SlotMigration",
    "Node",
    "ReadResult",
    "WriteResult",
    "RoutingTable",
    "MetadataCoordinator",
    "Frame",
    "PutOutcome",
    "SlotStore",
    "Transport",
    "TransientFaults",
    "MigrationJournal",
    "TrafficConfig",
    "TrafficResult",
    "run_traffic",
    "seed_keys",
    "reconcile",
    "NaiveShardCluster",
    "LatencyModel",
    "LatencyProfile",
    "LatencyStats",
    "RouteMoved",
    "TransportError",
    "MigrationError",
    "MigrationFailure",
    "InvariantViolation",
    "ShardKVError",
    "DEFAULT_SLOT_COUNT",
    "hrw_plan",
    "range_plan",
    "explicit_plan",
    "slot_for_key",
    "fnv1a64",
    "__version__",
]
