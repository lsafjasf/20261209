"""partitionlog — crash-safe partition log with restart recovery.

Public API::

    from partitionlog import PartitionLog, Consumer, OffsetStore, recover_log

    with PartitionLog("/var/lib/partition") as log:
        with log.batch() as batch:
            batch.add(b"hello").add(b"world")
            batch.commit()

        info = log.append_batch([b"one", b"two"])
        print([r.data for r in log.records()])

    consumer = Consumer(PartitionLog(path), group="analytics")
    for record in consumer.poll(100):
        process(record)
    consumer.commit()

Recovery guarantees after restart:

* frame and record sequences have zero duplicates and zero gaps;
* partial trailing frames from a killed writer are truncated;
* uncommitted batch content never reaches the log and is invisible;
* consumer offsets are atomic JSON and never move backwards.
"""

from __future__ import annotations

from .consumer import Consumer, PollResult
from .errors import (
    ChecksumError,
    DuplicateSequenceError,
    EmptyBatchError,
    FrameFormatError,
    OffsetError,
    OffsetOutOfRangeError,
    OffsetRegressionError,
    PartitionLogError,
    SequenceError,
    SequenceGapError,
    TornTailError,
    WriterBusyError,
)
from .framing import Frame, ScanResult, encode_frame, scan_bytes, scan_file
from .locking import WriterLock, lock_is_held
from .log import Batch, BatchInfo, PartitionLog, Record
from .offsets import OffsetStore, atomic_write_json
from .recovery import RecoveryReport, recover_log, verify_continuity

__version__ = "1.0.0"

__all__ = [
    "PartitionLog",
    "Batch",
    "BatchInfo",
    "Record",
    "Consumer",
    "PollResult",
    "OffsetStore",
    "atomic_write_json",
    "WriterLock",
    "lock_is_held",
    "Frame",
    "ScanResult",
    "encode_frame",
    "scan_bytes",
    "scan_file",
    "RecoveryReport",
    "recover_log",
    "verify_continuity",
    "PartitionLogError",
    "FrameFormatError",
    "TornTailError",
    "ChecksumError",
    "SequenceError",
    "DuplicateSequenceError",
    "SequenceGapError",
    "EmptyBatchError",
    "WriterBusyError",
    "OffsetError",
    "OffsetRegressionError",
    "OffsetOutOfRangeError",
    "__version__",
]
