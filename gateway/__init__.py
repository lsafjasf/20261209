"""Slow-disk-safe local object storage gateway.

Public surface:

    from gateway import ObjectStore, GatewayServer, AdmissionController

The store keeps immutable, checksummed generations on disk. Reads are
streamed in bounded chunks while pinned to one generation, so a concurrent
overwrite can never mix bytes from two versions. The HTTP gateway puts a
byte budget, a bounded queue and a non-critical rejection budget in front
of those streams.
"""

from .admission import AdmissionController, AdmissionRejected
from .errors import (
    IntegrityError,
    InvalidKey,
    NotFoundError,
    ObjectTooLarge,
    StoreError,
)
from .server import GatewayServer
from .store import Generation, ObjectStore, ReadHandle

__all__ = [
    "AdmissionController",
    "AdmissionRejected",
    "GatewayServer",
    "Generation",
    "IntegrityError",
    "InvalidKey",
    "NotFoundError",
    "ObjectStore",
    "ObjectTooLarge",
    "ReadHandle",
    "StoreError",
]
