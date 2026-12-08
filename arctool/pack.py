"""Archive writer.

Each input file becomes one entry: a META block (JSON metadata) followed
by independently compressed DATA blocks of ``block_size`` bytes.  Files
that look like arctool archives themselves are flagged as nested archives
so the extractor can recurse into them with resource limits applied.
"""

import json
import os
import zlib

from .format import (
    ARCHIVE_MAGIC,
    BLOCK_ENTRY_DATA,
    BLOCK_ENTRY_META,
    BLOCK_HEADER,
    BLOCK_MAGIC,
    DEFAULT_BLOCK_SIZE,
    END_MAGIC,
    FLAG_LAST,
    FOOTER,
)


def _looks_like_archive(path):
    try:
        with open(path, "rb") as fh:
            return fh.read(4) == ARCHIVE_MAGIC
    except OSError:
        return False


def _write_block(out, block_type, entry_id, flags, payload, index):
    compressed = zlib.compress(payload, 6)
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    header = BLOCK_HEADER.pack(
        BLOCK_MAGIC, block_type, entry_id, flags,
        len(compressed), len(payload), crc,
    )
    offset = out.tell()
    out.write(header)
    out.write(compressed)
    index.append(
        {
            "entry_id": entry_id,
            "type": block_type,
            "offset": offset,
            "total_len": len(header) + len(compressed),
        }
    )


def _iter_inputs(paths):
    for path in paths:
        if os.path.isdir(path):
            for root, dirs, files in os.walk(path):
                dirs.sort()
                for name in sorted(files):
                    yield os.path.join(root, name)
        else:
            yield path


def pack(inputs, out_path, block_size=DEFAULT_BLOCK_SIZE, base_dir=None):
    """Pack ``inputs`` (files/dirs) into ``out_path``. Returns entry count."""
    index = []
    entry_id = 0
    with open(out_path, "wb") as out:
        out.write(ARCHIVE_MAGIC)
        for path in _iter_inputs(inputs):
            arcname = os.path.relpath(path, base_dir) if base_dir else os.path.basename(path)
            arcname = arcname.replace(os.sep, "/")
            size = os.path.getsize(path)
            meta = {
                "path": arcname,
                "size": size,
                "archive": _looks_like_archive(path),
            }
            _write_block(
                out, BLOCK_ENTRY_META, entry_id, FLAG_LAST,
                json.dumps(meta).encode("utf-8"), index,
            )
            with open(path, "rb") as fh:
                while True:
                    chunk = fh.read(block_size)
                    last = len(chunk) < block_size
                    flags = FLAG_LAST if last else 0
                    _write_block(out, BLOCK_ENTRY_DATA, entry_id, flags, chunk, index)
                    if last:
                        break
            entry_id += 1
        index_blob = zlib.compress(json.dumps(index).encode("utf-8"), 6)
        out.write(index_blob)
        out.write(FOOTER.pack(len(index_blob), zlib.crc32(index_blob) & 0xFFFFFFFF, END_MAGIC))
    return entry_id
