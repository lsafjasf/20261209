"""Source adapters with deterministic snapshot semantics."""

from __future__ import annotations

import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Mapping

from .errors import BackupError, SourceChangedError


@dataclass(frozen=True)
class SourceItem:
    path: str
    kind: str  # "file" or "dir"
    size: int
    mode: int | None
    mtime_ns: int | None
    identity: tuple


class SourceSnapshot:
    kind = "unknown"

    @property
    def items(self) -> list[SourceItem]:
        raise NotImplementedError

    @property
    def file_count(self) -> int:
        return sum(item.kind == "file" for item in self.items)

    @property
    def total_bytes(self) -> int:
        return sum(item.size for item in self.items)

    def open_file(self, path: str) -> BinaryIO:
        raise NotImplementedError

    def check_stable(self) -> None:
        raise NotImplementedError


def _identity(st: os.stat_result) -> tuple:
    return (
        st.st_dev,
        st.st_ino,
        st.st_size,
        st.st_mtime_ns,
        st.st_ctime_ns,
        stat.S_IFMT(st.st_mode),
    )


def _validate_relative(path: str) -> str:
    if not isinstance(path, str) or not path:
        raise ValueError("source path must be a non-empty string")
    if path.startswith("/") or "\\" in path or "\x00" in path:
        raise ValueError(f"source path is not a portable relative path: {path!r}")
    parts = path.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError(f"source path contains an invalid segment: {path!r}")
    return path


class MappingSnapshot(SourceSnapshot):
    kind = "mapping"

    def __init__(self, data: Mapping[str, bytes]):
        files: dict[str, bytes] = {}
        for path, value in data.items():
            key = _validate_relative(path)
            if not isinstance(value, (bytes, bytearray, memoryview)):
                raise TypeError(f"content for {key!r} must be bytes-like")
            files[key] = value if isinstance(value, bytes) else bytes(value)
        self._items = [
            SourceItem(
                path=path,
                kind="file",
                size=len(value),
                mode=None,
                mtime_ns=None,
                identity=(),
            )
            for path, value in sorted(files.items())
        ]
        self._files = files

    @property
    def items(self) -> list[SourceItem]:
        return self._items

    def open_file(self, path: str) -> BinaryIO:
        import io

        return io.BytesIO(self._files[path])

    def check_stable(self) -> None:
        return


class DirectorySnapshot(SourceSnapshot):
    kind = "directory"

    def __init__(self, root: str | os.PathLike[str]):
        self.root = Path(root).resolve()
        if not self.root.is_dir():
            raise BackupError(f"backup source is not a directory: {self.root}")
        self._items = self._scan()
        self._by_path = {item.path: item for item in self._items}

    def _scan(self) -> list[SourceItem]:
        found: list[SourceItem] = []
        try:
            root_stat = self.root.lstat()
        except OSError as exc:
            raise BackupError(f"cannot stat source root {self.root}: {exc}") from exc
        if not stat.S_ISDIR(root_stat.st_mode):
            raise BackupError(f"source root is not a directory: {self.root}")
        for current, dirnames, filenames in os.walk(
            self.root, topdown=True, followlinks=False
        ):
            dirnames.sort()
            filenames.sort()
            current_path = Path(current)
            for name in list(dirnames):
                full = current_path / name
                st = full.lstat()
                if stat.S_ISLNK(st.st_mode):
                    raise BackupError(f"symbolic links are not supported: {full}")
                rel = full.relative_to(self.root).as_posix()
                found.append(
                    SourceItem(
                        path=_validate_relative(rel),
                        kind="dir",
                        size=0,
                        mode=stat.S_IMODE(st.st_mode),
                        mtime_ns=st.st_mtime_ns,
                        identity=_identity(st),
                    )
                )
            for name in filenames:
                full = current_path / name
                st = full.lstat()
                if stat.S_ISLNK(st.st_mode):
                    raise BackupError(f"symbolic links are not supported: {full}")
                if not stat.S_ISREG(st.st_mode):
                    raise BackupError(f"non-regular file is not supported: {full}")
                rel = full.relative_to(self.root).as_posix()
                found.append(
                    SourceItem(
                        path=_validate_relative(rel),
                        kind="file",
                        size=st.st_size,
                        mode=stat.S_IMODE(st.st_mode),
                        mtime_ns=st.st_mtime_ns,
                        identity=_identity(st),
                    )
                )
        return sorted(found, key=lambda item: item.path)

    @property
    def items(self) -> list[SourceItem]:
        return self._items

    def open_file(self, path: str) -> BinaryIO:
        item = self._by_path.get(path)
        if item is None or item.kind != "file":
            raise BackupError(f"unknown source file: {path!r}")
        full = self.root / path
        before = full.stat()
        if _identity(before) != item.identity:
            raise SourceChangedError(f"source file changed before read: {path}")
        return _CheckedReader(full, path, item.identity)

    def check_stable(self) -> None:
        current = self._scan()
        old = {item.path: item for item in self._items}
        new = {item.path: item for item in current}
        changed = sorted(
            path
            for path in set(old) | set(new)
            if old.get(path) is None
            or new.get(path) is None
            or old[path].identity != new[path].identity
        )
        if changed:
            sample = ", ".join(changed[:5])
            raise SourceChangedError(
                f"source changed during backup ({len(changed)} path(s)): {sample}"
            )


class _CheckedReader:
    """File handle that verifies the source did not change while being read."""

    def __init__(self, path: Path, rel: str, expected: tuple):
        self._path = path
        self._rel = rel
        self._expected = expected
        self._handle = open(path, "rb")
        self._closed = False

    def read(self, size: int = -1) -> bytes:
        data = self._handle.read(size)
        after = self._path.stat()
        if _identity(after) != self._expected:
            raise SourceChangedError(f"source file changed while being read: {self._rel}")
        return data

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._handle.close()

    def __enter__(self) -> "_CheckedReader":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def make_snapshot(source) -> SourceSnapshot:
    if isinstance(source, SourceSnapshot):
        return source
    if isinstance(source, Mapping):
        return MappingSnapshot(source)
    if isinstance(source, (str, os.PathLike)):
        return DirectorySnapshot(source)
    raise TypeError(
        "source must be a directory path, a mapping of relative paths to bytes, "
        "or a SourceSnapshot"
    )
