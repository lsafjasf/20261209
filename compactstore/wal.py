"""Write-ahead log with group commit.

Durability rule: ``put``/``delete`` returns only after the record has
been appended and fsynced.  Several concurrent writes share one fsync
(group commit): the commit thread hands records to the WAL in batches,
so foreground write cost is one append + one fsync per *batch* rather
than per operation.  A record is therefore either fully durable or the
client never got an acknowledgement — there is no "confirmed then lost"
state, which is the precondition for zero resurrections after restart.

Replay stops cleanly at the first torn frame: a crash can only leave a
partial *last* write, whose client never received confirmation.
"""

from __future__ import annotations

import os

from .errors import CorruptRecordError
from .record import Record, decode_record, encode_record


class WriteAheadLog:
    def __init__(self, path: str, sync: bool = True):
        self.path = path
        self.sync = sync
        # O_APPEND makes concurrent batch appends atomic with respect to
        # one another; the engine additionally serializes callers.
        self._fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)

    def append_batch(self, records: list[Record]) -> None:
        """Append and fsync a batch as one write syscall."""
        if not records:
            return
        blob = b"".join(encode_record(record) for record in records)
        os.write(self._fd, blob)
        if self.sync:
            os.fsync(self._fd)

    def close(self, delete: bool = False) -> None:
        if self._fd >= 0:
            os.close(self._fd)
            self._fd = -1
        if delete:
            try:
                os.unlink(self.path)
            except FileNotFoundError:
                pass


def replay_wal(path: str) -> list[Record]:
    """Return all durable records; tolerate a torn tail, reject CRC rot."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except FileNotFoundError:
        return []
    try:
        size = os.fstat(fd).st_size
        data = os.pread(fd, size, 0)
    finally:
        os.close(fd)

    records: list[Record] = []
    offset = 0
    while offset < len(data):
        try:
            record, next_offset = decode_record(data, offset)
        except EOFError:
            # Torn tail from a crash mid-append: unconfirmed write.
            break
        except CorruptRecordError:
            # A fully-framed record with a bad CRC is real corruption,
            # not a torn write; surface it instead of silently dropping.
            raise
        records.append(record)
        offset = next_offset
    return records
