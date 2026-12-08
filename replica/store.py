"""Persistent versioned object store with durable tombstones."""

from __future__ import annotations

import json
import hashlib
import os
import threading
from pathlib import Path
from typing import Dict, Iterable, Optional, Sequence, Tuple

from .chunks import ChunkStore, DEFAULT_CHUNK_SIZE
from .errors import InvalidMutation, KeyDeleted, ReplicaError
from .version import Context, Record, Version, merge_records


class ReplicaStore:
    """A local replica.

    Metadata is appended to a fsynced journal, while payloads live in an
    immutable chunk store. Tombstones are ordinary journal records and are
    never dropped by this implementation.
    """

    def __init__(
        self,
        root: Path | str,
        node_id: str,
        *,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        fsync: bool = True,
    ) -> None:
        if not node_id:
            raise ValueError("node_id must not be empty")
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.root = Path(root)
        self.node_id = node_id
        self.chunk_size = chunk_size
        self.fsync = fsync
        self.chunks = ChunkStore(self.root, fsync=fsync)
        self.journal = self.root / "journal.jsonl"
        self._lock = threading.RLock()
        self._records: Dict[str, Record] = {}
        self._vector: Dict[str, int] = {node_id: 0}
        self.root.mkdir(parents=True, exist_ok=True)
        self._load()

    def _load(self) -> None:
        if not self.journal.exists():
            return
        with self.journal.open("rb") as handle:
            for raw in handle:
                try:
                    value = json.loads(raw)
                    record = Record.from_json(value)
                except (ValueError, TypeError, KeyError, InvalidMutation):
                    if raw.endswith(b"\n"):
                        raise ReplicaError("invalid journal record")
                    break
                current = self._records.get(record.key)
                self._records[record.key] = merge_records(current, record)
                self._merge_vector(record.version.context)

    def _merge_vector(self, context: Context) -> None:
        for node, counter in context:
            self._vector[node] = max(self._vector.get(node, 0), counter)
        self._vector[self.node_id] = max(self._vector.get(self.node_id, 0), 0)

    def _append(self, record: Record) -> None:
        line = json.dumps(record.to_json(), sort_keys=True, separators=(",", ":"))
        with self.journal.open("a", encoding="utf-8") as handle:
            handle.write(line)
            handle.write("\n")
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())

    def _commit(self, record: Record) -> None:
        previous = self._records.get(record.key)
        if previous == record:
            return
        self._append(record)
        self._records[record.key] = record
        self._merge_vector(record.version.context)

    def _next_version(self) -> Version:
        self._vector[self.node_id] = self._vector.get(self.node_id, 0) + 1
        context = frozenset(self._vector.items())
        return Version(
            context=context,
            writer=self.node_id,
            counter=self._vector[self.node_id],
        )

    def _split_object(self, data: bytes) -> Tuple[Sequence[str], int, str]:
        if not data:
            return (), 0, hashlib.sha256(b"").hexdigest()
        digests = []
        for chunk in ChunkStore.split(data, self.chunk_size):
            digests.append(self.chunks.put(chunk))
        return tuple(digests), len(data), hashlib.sha256(data).hexdigest()

    def put(self, key: str, data: bytes, *, sync: bool = True) -> Record:
        del sync  # Kept for API symmetry; all journal commits are durable.
        if not key:
            raise ValueError("key must not be empty")
        payload = bytes(data)
        digests, size, content_hash = self._split_object(payload)
        with self._lock:
            record = Record(
                key=key,
                version=self._next_version(),
                deleted=False,
                size=size,
                chunk_size=self.chunk_size,
                chunks=tuple(digests),
                content_hash=content_hash,
            )
            self._commit(record)
            return record

    def delete(self, key: str) -> Record:
        if not key:
            raise ValueError("key must not be empty")
        with self._lock:
            record = Record(
                key=key,
                version=self._next_version(),
                deleted=True,
            )
            self._commit(record)
            return record

    def get(self, key: str) -> bytes:
        with self._lock:
            record = self._records.get(key)
            if record is None or record.deleted:
                raise KeyDeleted(key)
            chunks = record.chunks
            expected_size = record.size
        payload = b"".join(self.chunks.get(digest) for digest in chunks)
        if len(payload) != expected_size:
            raise ReplicaError(f"object size mismatch for {key}")
        if hashlib.sha256(payload).hexdigest() != record.content_hash:
            raise ReplicaError(f"object hash mismatch for {key}")
        return payload

    def exists(self, key: str) -> bool:
        with self._lock:
            record = self._records.get(key)
            return record is not None and not record.deleted

    def is_tombstone(self, key: str) -> bool:
        with self._lock:
            record = self._records.get(key)
            return record is not None and record.deleted

    def record(self, key: str) -> Optional[Record]:
        with self._lock:
            return self._records.get(key)

    def records(self) -> Dict[str, Record]:
        with self._lock:
            return dict(self._records)

    def manifest(self) -> Dict[str, Record]:
        return self.records()

    def keys(self) -> Iterable[str]:
        with self._lock:
            return tuple(self._records)

    def missing_chunks(self, record: Record) -> Tuple[str, ...]:
        if record.deleted:
            return ()
        unique = dict.fromkeys(record.chunks)
        return tuple(digest for digest in unique if not self.chunks.has(digest))

    def read_chunk(self, digest: str) -> bytes:
        return self.chunks.get(digest)

    def write_chunk(self, data: bytes, expected_digest: str) -> None:
        self.chunks.put(data, expected_digest=expected_digest)

    def apply_record(self, incoming: Record) -> bool:
        """Merge a complete remote record.

        The caller must install every referenced chunk first. The return value
        says whether the visible value changed (context-only merges return
        false while still being persisted).
        """

        if not incoming.key:
            raise InvalidMutation("record key must not be empty")
        with self._lock:
            local = self._records.get(incoming.key)
            merged = merge_records(local, incoming)
            if not merged.deleted:
                missing_after = self.missing_chunks(merged)
                if missing_after:
                    raise ReplicaError(
                        f"cannot install {incoming.key}: missing {len(missing_after)} chunks"
                    )
            changed = local is None or _incoming_selected(local, incoming)
            self._commit(merged)
            return changed


def _incoming_selected(local: Record, incoming: Record) -> bool:
    from .version import incoming_wins

    return incoming_wins(local, incoming)
