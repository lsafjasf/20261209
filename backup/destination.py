"""Idempotent backup destination.

Artifacts are content-addressed by chunk id and committed atomically
(write tmp file then rename), so an interrupted or retried upload can never
leave duplicate or partial artifacts. A manifest records committed artifacts
with size and sha256, which retries use to skip already-uploaded chunks.
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
from dataclasses import dataclass, asdict


@dataclass
class ArtifactInfo:
    artifact_id: str
    size: int
    sha256: str


class Destination:
    """Abstract destination interface."""

    def has(self, artifact_id: str, sha256: str) -> bool:
        raise NotImplementedError

    def commit(self, artifact_id: str, data: bytes, sha256: str) -> ArtifactInfo:
        raise NotImplementedError

    def manifest(self) -> dict[str, ArtifactInfo]:
        raise NotImplementedError


class LocalDestination(Destination):
    """Directory-backed destination with atomic commits and a manifest."""

    def __init__(self, root: str):
        self.root = root
        self._artifacts = os.path.join(root, "artifacts")
        self._manifest_path = os.path.join(root, "manifest.json")
        self._lock = threading.Lock()
        os.makedirs(self._artifacts, exist_ok=True)
        self._manifest: dict[str, ArtifactInfo] = {}
        if os.path.exists(self._manifest_path):
            with open(self._manifest_path, "r", encoding="utf-8") as fh:
                for item in json.load(fh):
                    info = ArtifactInfo(**item)
                    self._manifest[info.artifact_id] = info

    def has(self, artifact_id: str, sha256: str) -> bool:
        with self._lock:
            info = self._manifest.get(artifact_id)
        return info is not None and info.sha256 == sha256

    def commit(self, artifact_id: str, data: bytes, sha256: str) -> ArtifactInfo:
        actual = hashlib.sha256(data).hexdigest()
        if actual != sha256:
            raise ValueError(f"checksum mismatch for {artifact_id}")
        with self._lock:
            existing = self._manifest.get(artifact_id)
            if existing is not None:
                if existing.sha256 == sha256:
                    return existing
                raise ValueError(f"conflicting artifact id {artifact_id}")
            final = os.path.join(self._artifacts, artifact_id)
            tmp = final + f".tmp-{threading.get_ident()}"
            with open(tmp, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, final)
            info = ArtifactInfo(artifact_id=artifact_id, size=len(data), sha256=sha256)
            self._manifest[artifact_id] = info
            self._persist()
            return info

    def manifest(self) -> dict[str, ArtifactInfo]:
        with self._lock:
            return dict(self._manifest)

    def _persist(self) -> None:
        tmp = self._manifest_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump([asdict(i) for i in self._manifest.values()], fh)
        os.replace(tmp, self._manifest_path)

    def artifact_names(self) -> list[str]:
        return sorted(n for n in os.listdir(self._artifacts) if ".tmp" not in n)
