"""Chunked content-addressed object store.

Layout under the store root:

    objects/<sha256(content)>   committed manifests (visible only after commit)
    chunks/<sha256(chunk)>      content-addressed chunk payloads (shared)
    staging/<upload_id>/        private scratch space for in-flight uploads

Visibility: a manifest is written to a staging file and atomically renamed
into ``objects/`` at finalize time, so queries never observe partial
objects.  Chunks are published (rename into ``chunks/``) as soon as they
are complete; because they are content-addressed, concurrent uploads of
the same content deduplicate naturally and committing the same object
twice is an idempotent no-op.

Bounded resources: bytes held in ``staging/`` are reserved against a
fixed quota (default 256 MiB) with backpressure, and chunks orphaned by
failed uploads are reclaimed by :meth:`ObjectStore.gc`, so temporary
space can never grow without bound.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import os
import shutil
import threading
import time
import uuid

DEFAULT_CHUNK_SIZE = 8 * 1024 * 1024          # 8 MiB
DEFAULT_STAGING_LIMIT = 256 * 1024 * 1024     # 256 MiB
_GC_GRACE_SECONDS = 60.0


class ObjectNotFoundError(KeyError):
    """Raised when an object id is not committed in the store."""


class UploadStateError(RuntimeError):
    """Raised when an upload session is used after finalize/abort."""


def _dir_bytes(path):
    total = 0
    if not os.path.isdir(path):
        return 0
    for dirpath, _dirnames, filenames in os.walk(path):
        for name in filenames:
            try:
                total += os.lstat(os.path.join(dirpath, name)).st_size
            except FileNotFoundError:
                pass
    return total


class UploadSession:
    """One in-flight upload.  Not thread-safe; use one per producer."""

    def __init__(self, store, upload_id):
        self._store = store
        self.upload_id = upload_id
        self._dir = os.path.join(store._staging_dir, upload_id)
        os.makedirs(self._dir)
        self._state = "open"
        self._hasher = hashlib.sha256()
        self._size = 0
        self._chunk_hashes = []
        self._buf = bytearray()
        # The manifest on disk is rewritten (it is only a few KB) after
        # every published chunk, so it is always complete and finalize()
        # degenerates to a single atomic rename.  This keeps the commit
        # tail latency at syscall scale.
        self._manifest_path = os.path.join(self._dir, "manifest")
        # Unbuffered: every rewrite hits the page cache directly and
        # close() during finalize() is a bare syscall.
        self._manifest = open(self._manifest_path, "wb", buffering=0)
        self._rewrite_manifest()

    def write(self, data):
        self._check_open()
        view = memoryview(data)
        self._hasher.update(view)
        self._size += len(view)
        chunk_size = self._store._chunk_size
        offset = 0
        if self._buf:
            # Top up the partial chunk left over from previous writes.
            need = chunk_size - len(self._buf)
            self._buf.extend(view[:need])
            offset = min(need, len(view))
            if len(self._buf) == chunk_size:
                self._publish_chunk(self._buf)
                self._buf = bytearray()
        # Zero-copy fast path: publish full chunks straight from the
        # caller's buffer, no per-chunk memcpy.
        while len(view) - offset >= chunk_size:
            self._publish_chunk(view[offset:offset + chunk_size])
            offset += chunk_size
        if offset < len(view):
            self._buf.extend(view[offset:])
        return len(data)

    def finalize(self):
        """Commit the object atomically and return its object id."""
        self._check_open()
        if self._buf:
            self._publish_chunk(self._buf)
            self._buf = bytearray()
        object_id = self._hasher.hexdigest()
        final_path = os.path.join(self._store._objects_dir, object_id)
        # Atomic commit: the object becomes visible in exactly one
        # rename.  Re-committing identical content is idempotent.
        # The manifest is unbuffered, so its content is already in the
        # page cache; closing the fd is janitor work, not commit work.
        os.replace(self._manifest_path, final_path)
        self._state = "committed"
        # Single short lock: end the session and hand the manifest fd
        # plus the now-empty scratch dir to the janitor (reclaimed off
        # the critical path).
        self._store._end_session(self, reclaim=(self._dir, self._manifest))
        self._manifest = None
        return object_id

    def abort(self):
        """Discard the upload and release all staging quota."""
        if self._state != "open":
            return
        self._state = "aborted"
        try:
            self._manifest.close()
        except Exception:
            pass
        self._store._end_session(self)
        shutil.rmtree(self._dir, ignore_errors=True)

    def _check_open(self):
        if self._state != "open":
            raise UploadStateError("upload %s is %s" % (self.upload_id, self._state))

    def _publish_chunk(self, payload):
        """Persist a full chunk under staging quota, then move it into
        the shared content-addressed chunk pool.

        The content hash runs on a worker thread concurrently with the
        staging write (hashlib releases the GIL on large buffers), so
        the extra integrity pass costs no wall-clock time.  Everything
        stays synchronous with the write() call, which keeps finalize()
        free of hashing work.
        """
        store = self._store
        tmp_path = os.path.join(self._dir, "chunk.tmp")
        hash_task = store._hash_pool.submit(
            lambda: hashlib.sha256(payload).hexdigest())
        store._reserve_staging(len(payload))
        try:
            with open(tmp_path, "wb") as fh:
                fh.write(payload)
            digest = hash_task.result()
            final_path = os.path.join(store._chunks_dir, digest)
            if os.path.exists(final_path):
                os.unlink(tmp_path)  # identical chunk already pooled
            else:
                try:
                    os.rename(tmp_path, final_path)
                except FileExistsError:
                    os.unlink(tmp_path)
        finally:
            store._release_staging(len(payload))
        self._chunk_hashes.append(digest)
        self._rewrite_manifest()

    def _rewrite_manifest(self):
        """Rewrite the (small) manifest so it is complete on disk at all
        times: header line, one line per chunk hash, size trailer."""
        self._manifest.seek(0)
        self._manifest.truncate()
        header = {"chunk_size": self._store._chunk_size}
        self._manifest.write(json.dumps(header).encode() + b"\n")
        for digest in self._chunk_hashes:
            self._manifest.write(digest.encode() + b"\n")
        trailer = {"size": self._size}
        self._manifest.write(json.dumps(trailer).encode() + b"\n")

    @property
    def chunk_hashes(self):
        return tuple(self._chunk_hashes)


class ObjectStore:
    """Content-addressed object store with atomic upload lifecycle."""

    def __init__(self, root, chunk_size=DEFAULT_CHUNK_SIZE,
                 staging_limit_bytes=DEFAULT_STAGING_LIMIT):
        self.root = os.path.abspath(root)
        self._chunk_size = chunk_size
        self._staging_limit = staging_limit_bytes
        self._objects_dir = os.path.join(self.root, "objects")
        self._chunks_dir = os.path.join(self.root, "chunks")
        self._staging_dir = os.path.join(self.root, "staging")
        for path in (self._objects_dir, self._chunks_dir, self._staging_dir):
            os.makedirs(path, exist_ok=True)
        self._cond = threading.Condition()
        self._staging_reserved = 0
        self._staging_reserved_peak = 0
        self._sessions = {}
        # Chunk hashing overlaps with staging writes on these workers.
        self._hash_pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=2, thread_name_prefix="objectstore-hash")
        # Janitor: reclaims empty scratch dirs off the commit critical
        # path so finalize() stays a single rename.
        self._janitor_queue = []
        self._janitor_done = False
        self._janitor = threading.Thread(target=self._janitor_loop,
                                         name="objectstore-janitor",
                                         daemon=True)
        self._janitor.start()
        # Crash recovery: staging holds only uncommitted uploads, which
        # are never visible, so leftovers from a previous run are safe
        # to drop here.  Orphaned chunks are reclaimed by gc().
        self._sweep_staging()

    # -- upload lifecycle ---------------------------------------------

    def begin_upload(self):
        upload_id = uuid.uuid4().hex
        session = UploadSession(self, upload_id)
        with self._cond:
            self._sessions[upload_id] = session
        return session

    def upload(self, chunks):
        """Convenience: stream an iterable of bytes through the full
        begin/write/finalize lifecycle and return the object id."""
        session = self.begin_upload()
        try:
            for data in chunks:
                session.write(data)
            return session.finalize()
        except BaseException:
            session.abort()
            raise

    def _end_session(self, session, reclaim=None):
        # No notify here on purpose: quota waiters are woken by
        # _release_staging and the janitor polls on a timer, so the
        # commit tail stays a bare rename plus one short lock.
        with self._cond:
            self._sessions.pop(session.upload_id, None)
            if reclaim is not None:
                self._janitor_queue.append(reclaim)

    # -- queries (committed objects only) ------------------------------

    def list_objects(self):
        return sorted(os.listdir(self._objects_dir))

    def has_object(self, object_id):
        return os.path.exists(os.path.join(self._objects_dir, object_id))

    def _manifest_path(self, object_id):
        path = os.path.join(self._objects_dir, object_id)
        if not os.path.isfile(path):
            raise ObjectNotFoundError(object_id)
        return path

    def _read_manifest(self, object_id):
        with open(self._manifest_path(object_id), "rb") as fh:
            lines = fh.read().splitlines()
        header = json.loads(lines[0])
        trailer = json.loads(lines[-1])
        hashes = [line.decode() for line in lines[1:-1]]
        return header["chunk_size"], hashes, trailer["size"]

    def stat_object(self, object_id):
        _chunk_size, hashes, size = self._read_manifest(object_id)
        return {"object_id": object_id, "size": size, "chunks": len(hashes)}

    def open_object(self, object_id):
        """Return a streaming reader over the committed object."""
        _chunk_size, hashes, _size = self._read_manifest(object_id)
        return _ObjectReader(self._chunks_dir, hashes)

    def read_object(self, object_id):
        with self.open_object(object_id) as reader:
            return reader.read()

    def verify_object(self, object_id):
        """Re-hash the committed content; return True iff it matches."""
        hasher = hashlib.sha256()
        total = 0
        with self.open_object(object_id) as reader:
            while True:
                block = reader.read(self._chunk_size)
                if not block:
                    break
                hasher.update(block)
                total += len(block)
        return hasher.hexdigest() == object_id and total >= 0

    # -- bounded staging quota -----------------------------------------

    def _reserve_staging(self, nbytes):
        """Block until ``nbytes`` of staging quota is available."""
        with self._cond:
            while self._staging_reserved + nbytes > self._staging_limit:
                self._cond.wait()
            self._staging_reserved += nbytes
            self._staging_reserved_peak = max(self._staging_reserved_peak,
                                              self._staging_reserved)

    def _release_staging(self, nbytes):
        with self._cond:
            self._staging_reserved -= nbytes
            self._cond.notify_all()

    # -- garbage collection ---------------------------------------------

    def _sweep_staging(self):
        if not os.path.isdir(self._staging_dir):
            return
        for name in os.listdir(self._staging_dir):
            shutil.rmtree(os.path.join(self._staging_dir, name),
                          ignore_errors=True)

    # -- janitor (asynchronous scratch cleanup) -------------------------

    def _janitor_loop(self):
        while True:
            with self._cond:
                # Timed wait: finalize() never needs to wake us, which
                # keeps the commit tail free of notify/wakeup costs.
                self._cond.wait(timeout=0.1)
                if self._janitor_done and not self._janitor_queue:
                    return
                queue, self._janitor_queue = self._janitor_queue, []
            for path, fh in queue:
                try:
                    if fh is not None:
                        fh.close()
                except Exception:
                    pass
                shutil.rmtree(path, ignore_errors=True)

    def close(self):
        """Flush pending janitor work; optional (thread is a daemon)."""
        with self._cond:
            self._janitor_done = True
            self._cond.notify_all()
        self._janitor.join(timeout=5.0)
        self._hash_pool.shutdown(wait=False)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def gc(self, grace_seconds=_GC_GRACE_SECONDS):
        """Delete chunks not referenced by any committed manifest.

        Chunks younger than ``grace_seconds`` and chunks published by
        still-active uploads are protected, so running this concurrently
        with healthy uploads is safe.  Returns reclaimed bytes.
        """
        referenced = set()
        for name in os.listdir(self._objects_dir):
            try:
                _cs, hashes, _size = self._read_manifest(name)
            except Exception:
                continue
            referenced.update(hashes)
        with self._cond:
            for session in self._sessions.values():
                referenced.update(session.chunk_hashes)
        cutoff = time.time() - grace_seconds
        reclaimed = 0
        for name in os.listdir(self._chunks_dir):
            if name in referenced:
                continue
            path = os.path.join(self._chunks_dir, name)
            try:
                st = os.lstat(path)
            except FileNotFoundError:
                continue
            if st.st_mtime > cutoff:
                continue
            try:
                os.unlink(path)
                reclaimed += st.st_size
            except FileNotFoundError:
                pass
        return reclaimed

    # -- introspection ---------------------------------------------------

    def stats(self):
        objects = [
            os.path.join(self._objects_dir, n)
            for n in os.listdir(self._objects_dir)
        ]
        object_bytes = sum(os.lstat(p).st_size for p in objects)
        chunk_count = 0
        chunk_bytes = 0
        for name in os.listdir(self._chunks_dir):
            chunk_count += 1
            chunk_bytes += os.lstat(os.path.join(self._chunks_dir, name)).st_size
        with self._cond:
            active = len(self._sessions)
            reserved = self._staging_reserved
            reserved_peak = self._staging_reserved_peak
        return {
            "object_count": len(objects),
            "object_bytes": object_bytes,
            "chunk_count": chunk_count,
            "chunk_bytes": chunk_bytes,
            "active_uploads": active,
            "staging_reserved_bytes": reserved,
            "staging_reserved_peak_bytes": reserved_peak,
            "staging_limit_bytes": self._staging_limit,
            "staging_disk_bytes": _dir_bytes(self._staging_dir),
        }


class _ObjectReader:
    """Sequential reader over a committed object's chunks."""

    def __init__(self, chunks_dir, hashes):
        self._chunks_dir = chunks_dir
        self._hashes = hashes
        self._index = 0
        self._current = None
        self._closed = False

    def read(self, size=-1):
        if self._closed:
            raise ValueError("read on closed reader")
        parts = []
        remaining = size
        while size < 0 or remaining > 0:
            if self._current is None:
                if self._index >= len(self._hashes):
                    break
                path = os.path.join(self._chunks_dir, self._hashes[self._index])
                self._index += 1
                self._current = open(path, "rb")
            want = -1 if size < 0 else remaining
            data = self._current.read(want)
            if not data:
                self._current.close()
                self._current = None
                continue
            parts.append(data)
            if size >= 0:
                remaining -= len(data)
        return b"".join(parts)

    def close(self):
        if not self._closed:
            self._closed = True
            if self._current is not None:
                self._current.close()
                self._current = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False
