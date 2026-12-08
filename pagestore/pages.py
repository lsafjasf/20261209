"""Page files and the durable checkpoint manifest.

Each page is one file named ``pages/p-<id>.page`` carrying the payload plus
the WAL sequence number at which the content was written.  A page version is
materialised through a temp-file + fsync + atomic ``os.rename`` + directory
fsync sequence, so readers can only ever observe a complete, checksummed
version and never a torn or half-written one.

Page file layout (little endian)::

    magic        4 bytes  b"PPG1"
    seq          uint64   WAL sequence of the contained version
    page_id      uint32
    payload_len  uint32
    crc32        uint32   crc32(seq + page_id + payload)
    payload      payload_len bytes

The checkpoint manifest (``manifest.json``) records the highest WAL sequence
whose page materialisation is fully durable.  It is published atomically and
is the precondition for deleting replayed WAL segments.
"""

from __future__ import annotations

import json
import os
import struct
import tempfile
import zlib

from .wal import CRC_STRUCT, fsync_dir

PAGE_MAGIC = b"PPG1"
PAGE_HEADER = struct.Struct("<4sQII")
PAGE_HEADER_SIZE = PAGE_HEADER.size  # 20 bytes
PAGE_PREFIX = "p-"
PAGE_SUFFIX = ".page"
MANIFEST_NAME = "manifest.json"
MANIFEST_TMP = "manifest.json.tmp"


class PageCorruptionError(RuntimeError):
    """A page file fails validation; reading it must not return stale data."""


def page_path(pages_dir: str, page_id: int) -> str:
    return os.path.join(pages_dir, f"{PAGE_PREFIX}{page_id}{PAGE_SUFFIX}")


def _encode(seq: int, page_id: int, payload: bytes) -> bytes:
    crc = zlib.crc32(CRC_STRUCT.pack(seq, page_id, len(payload)))
    crc = zlib.crc32(payload, crc) & 0xFFFFFFFF
    return (
        PAGE_HEADER.pack(PAGE_MAGIC, seq, page_id, len(payload))
        + struct.pack("<I", crc)
        + payload
    )


def decode_page(blob: bytes, expected_page_id: int) -> tuple[int, bytes]:
    """Validate a page blob and return ``(seq, payload)``."""
    if len(blob) < PAGE_HEADER_SIZE + 4:
        raise PageCorruptionError("page file too short")
    magic, seq, page_id, payload_len = PAGE_HEADER.unpack(blob[:PAGE_HEADER_SIZE])
    if magic != PAGE_MAGIC:
        raise PageCorruptionError("bad page magic")
    if page_id != expected_page_id:
        raise PageCorruptionError("page id mismatch")
    crc = struct.unpack("<I", blob[PAGE_HEADER_SIZE : PAGE_HEADER_SIZE + 4])[0]
    payload_start = PAGE_HEADER_SIZE + 4
    payload = blob[payload_start : payload_start + payload_len]
    if len(payload) != payload_len:
        raise PageCorruptionError("truncated page payload")
    actual_crc = zlib.crc32(CRC_STRUCT.pack(seq, page_id, payload_len))
    actual_crc = zlib.crc32(payload, actual_crc) & 0xFFFFFFFF
    if actual_crc != crc:
        raise PageCorruptionError("page crc mismatch")
    return seq, payload


def read_page(pages_dir: str, page_id: int) -> tuple[int, bytes] | None:
    path = page_path(pages_dir, page_id)
    try:
        with open(path, "rb") as handle:
            blob = handle.read()
    except FileNotFoundError:
        return None
    return decode_page(blob, page_id)


def materialize_page(
    pages_dir: str,
    seq: int,
    page_id: int,
    payload: bytes,
    install_lock=None,
    sync_dir: bool = True,
) -> bool:
    """Durably install one page version atomically; return whether installed.

    The temp-file + fsync + rename makes the file itself all-or-nothing, but
    rename alone would let a lower-sequence writer clobber a higher-sequence
    page that appeared between the version check and the rename (e.g. a
    checkpointer racing recovery).  When ``install_lock`` is supplied the
    check-and-rename is one critical section, and a stale version is skipped.
    """
    blob = _encode(seq, page_id, payload)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{PAGE_PREFIX}{page_id}.", suffix=".tmp", dir=pages_dir
    )
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(blob)
            handle.flush()
            os.fsync(handle.fileno())
        if install_lock is not None:
            install_lock.acquire()
        try:
            existing = read_page(pages_dir, page_id)
            if existing is not None and existing[0] >= seq:
                os.unlink(tmp_name)
                return False
        finally:
            if install_lock is not None:
                install_lock.release()
        os.rename(tmp_name, page_path(pages_dir, page_id))
        if sync_dir:
            fsync_dir(pages_dir)
        return True
    except BaseException:
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass
        raise


def materialize_batch(
    pages_dir: str,
    versions: dict[int, tuple[int, bytes]],
    install_lock=None,
    dir_fsync_every: int = 256,
) -> int:
    """Install the highest version of many pages during recovery.

    Each page is still written through its own temp file + fsync + atomic
    rename, but the directory fsync is amortised over ``dir_fsync_every``
    renames.  Returns the number of pages actually installed (already
    up-to-date pages are skipped under the install lock).
    """
    installed_count = 0
    since_dir_fsync = 0
    for page_id, (seq, payload) in versions.items():
        if materialize_page(
            pages_dir, seq, page_id, payload, install_lock, sync_dir=False
        ):
            installed_count += 1
            since_dir_fsync += 1
            if since_dir_fsync >= dir_fsync_every:
                fsync_dir(pages_dir)
                since_dir_fsync = 0
    fsync_dir(pages_dir)
    return installed_count


def list_page_files(pages_dir: str) -> list[tuple[int, str]]:
    pages: list[tuple[int, str]] = []
    for name in os.listdir(pages_dir):
        if not (name.startswith(PAGE_PREFIX) and name.endswith(PAGE_SUFFIX)):
            continue
        middle = name[len(PAGE_PREFIX) : -len(PAGE_SUFFIX)]
        if middle.isdigit():
            pages.append((int(middle), os.path.join(pages_dir, name)))
    pages.sort()
    return pages


def cleanup_temp_files(pages_dir: str) -> None:
    """Remove leftovers of crashes between temp creation and rename."""
    for name in os.listdir(pages_dir):
        if name.startswith(f".{PAGE_PREFIX}") and name.endswith(".tmp"):
            os.unlink(os.path.join(pages_dir, name))
    fsync_dir(pages_dir)


def publish_manifest(
    root: str, wal_durable_seq: int, wal_pending_seq: int | None = None
) -> None:
    """Atomically publish checkpoint watermarks.

    ``wal_durable_seq``: every page version up to this seq is confirmed
    materialised on disk, so WAL frames up to it may be reclaimed.
    ``wal_pending_seq``: a checkpoint round materialised pages up to this
    seq but the confirmation was not published; recovery must still replay
    the WAL up to it because some page renames may not have survived.
    """
    document = json.dumps(
        {
            "format": "pagestore-manifest-v1",
            "wal_durable_seq": wal_durable_seq,
            "wal_pending_seq": wal_pending_seq if wal_pending_seq is not None else 0,
        },
        separators=(",", ":"),
    ).encode("utf-8")
    tmp_path = os.path.join(root, MANIFEST_TMP)
    with open(tmp_path, "wb") as handle:
        handle.write(document)
        handle.flush()
        os.fsync(handle.fileno())
    os.rename(tmp_path, os.path.join(root, MANIFEST_NAME))
    fsync_dir(root)


def load_manifest(root: str) -> int:
    """Return the durable WAL sequence from the manifest, or 0 if absent.

    A torn manifest (crash during rename is impossible; a torn write can
    only hit the temp file) means we conservatively replay the whole WAL.
    """
    tmp_path = os.path.join(root, MANIFEST_TMP)
    if os.path.exists(tmp_path):
        os.unlink(tmp_path)
    path = os.path.join(root, MANIFEST_NAME)
    try:
        with open(path, "rb") as handle:
            document = json.loads(handle.read().decode("utf-8"))
        seq = int(document.get("wal_durable_seq", 0))
        return seq if seq >= 0 else 0
    except (FileNotFoundError, ValueError, KeyError, TypeError):
        return 0


def load_manifest_pending(root: str) -> int:
    """Return the unconfirmed checkpoint watermark, or 0 if absent."""
    path = os.path.join(root, MANIFEST_NAME)
    try:
        with open(path, "rb") as handle:
            document = json.loads(handle.read().decode("utf-8"))
        seq = int(document.get("wal_pending_seq", 0))
        return seq if seq >= 0 else 0
    except (FileNotFoundError, ValueError, KeyError, TypeError):
        return 0
