"""Crash-safe manifest publication.

The manifest is the only authority for which segment files are live.  It is
written to a temporary file, fsynced, and atomically renamed.  A previous
good copy is kept as ``MANIFEST.bak`` for a torn/corrupt primary.
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
from dataclasses import dataclass, field
from typing import Any

from .errors import ManifestCorruption

MANIFEST_FORMAT = 1


@dataclass(slots=True)
class SegmentMeta:
    segment_id: int
    size: int
    count: int
    min_seq: int
    max_seq: int

    def to_json(self) -> dict[str, int]:
        return {
            "id": self.segment_id,
            "size": self.size,
            "count": self.count,
            "min_seq": self.min_seq,
            "max_seq": self.max_seq,
        }

    @classmethod
    def from_json(cls, raw: dict[str, Any]) -> "SegmentMeta":
        try:
            return cls(
                segment_id=int(raw["id"]),
                size=int(raw["size"]),
                count=int(raw["count"]),
                min_seq=int(raw["min_seq"]),
                max_seq=int(raw["max_seq"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ManifestCorruption(f"invalid segment metadata: {raw!r}") from exc


@dataclass(slots=True)
class ManifestData:
    epoch: int = 0
    next_seq: int = 1
    next_seg_id: int = 1
    segments: list[SegmentMeta] = field(default_factory=list)

    def body(self) -> dict[str, Any]:
        return {
            "format": MANIFEST_FORMAT,
            "epoch": self.epoch,
            "next_seq": self.next_seq,
            "next_seg_id": self.next_seg_id,
            "segments": [seg.to_json() for seg in self.segments],
        }

    @classmethod
    def parse(cls, body: dict[str, Any]) -> "ManifestData":
        if body.get("format") != MANIFEST_FORMAT:
            raise ManifestCorruption("unsupported manifest format")
        try:
            data = cls(
                epoch=int(body["epoch"]),
                next_seq=int(body["next_seq"]),
                next_seg_id=int(body["next_seg_id"]),
                segments=[
                    SegmentMeta.from_json(item)
                    for item in body.get("segments", [])
                ],
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ManifestCorruption(f"invalid manifest body: {exc}") from exc
        if data.epoch < 0 or data.next_seq < 1 or data.next_seg_id < 1:
            raise ManifestCorruption("negative manifest counters")
        ids = [seg.segment_id for seg in data.segments]
        if len(ids) != len(set(ids)):
            raise ManifestCorruption("duplicate segment ids")
        for seg in data.segments:
            if seg.size <= 0 or seg.count <= 0:
                raise ManifestCorruption("invalid segment size/count")
            if seg.min_seq < 1 or seg.max_seq < seg.min_seq:
                raise ManifestCorruption("invalid segment sequence bounds")
        return data


def _canonical(body: dict[str, Any]) -> bytes:
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _checksum(body: dict[str, Any]) -> str:
    return hashlib.sha256(_canonical(body)).hexdigest()


class ManifestStore:
    def __init__(self, directory: str):
        self.directory = directory
        self.path = os.path.join(directory, "MANIFEST")
        self.backup_path = os.path.join(directory, "MANIFEST.bak")
        self._io_lock = threading.Lock()

    def _write_atomic(self, path: str, payload: bytes) -> None:
        tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
        try:
            with open(tmp, "wb") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, path)
            dfd = os.open(self.directory, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        finally:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass

    def save(self, data: ManifestData) -> None:
        body = data.body()
        envelope = dict(body)
        envelope["checksum"] = _checksum(body)
        payload = (json.dumps(envelope, sort_keys=True, separators=(",", ":")) + "\n").encode(
            "utf-8"
        )
        with self._io_lock:
            if os.path.exists(self.path):
                try:
                    with open(self.path, "rb") as src:
                        backup = src.read()
                    self._write_atomic(self.backup_path, backup)
                except OSError:
                    pass
            self._write_atomic(self.path, payload)

    def _load_one(self, path: str) -> ManifestData:
        try:
            with open(path, "rb") as fh:
                raw = fh.read()
        except FileNotFoundError as exc:
            raise ManifestCorruption(f"missing manifest {path}") from exc
        try:
            envelope = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ManifestCorruption(f"cannot parse {path}: {exc}") from exc
        if not isinstance(envelope, dict):
            raise ManifestCorruption(f"{path}: manifest is not an object")
        checksum = envelope.pop("checksum", None)
        if not isinstance(checksum, str) or checksum != _checksum(envelope):
            raise ManifestCorruption(f"{path}: manifest checksum mismatch")
        return ManifestData.parse(envelope)

    def load(self) -> ManifestData:
        primary_error: Exception | None = None
        try:
            return self._load_one(self.path)
        except ManifestCorruption as exc:
            primary_error = exc
        try:
            return self._load_one(self.backup_path)
        except ManifestCorruption as backup_error:
            if primary_error is not None:
                raise ManifestCorruption(
                    f"both manifests are invalid ({primary_error}; {backup_error})"
                ) from backup_error
            raise

    def cleanup_tmp(self) -> None:
        prefix = os.path.basename(self.path) + ".tmp."
        backup_prefix = os.path.basename(self.backup_path) + ".tmp."
        for name in os.listdir(self.directory):
            if name.startswith(prefix) or name.startswith(backup_prefix):
                try:
                    os.unlink(os.path.join(self.directory, name))
                except FileNotFoundError:
                    pass

