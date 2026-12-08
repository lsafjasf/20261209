"""Naive reference extractor used as the timing baseline.

Sequential, no corruption isolation (one bad block aborts everything),
no atomic rename.  The optimized extractor in ``arctool.unpack`` must
stay within 150% of this baseline's wall time.
"""

import json
import os
import zlib

from arctool.format import (
    BLOCK_ENTRY_DATA,
    BLOCK_ENTRY_META,
    BLOCK_HEADER,
    BLOCK_HEADER_SIZE,
    BLOCK_MAGIC,
    END_MAGIC,
    FOOTER,
    FOOTER_SIZE,
)


def baseline_unpack(archive_path, out_dir):
    """Extract sequentially; raises on the first corrupt block."""
    os.makedirs(out_dir, exist_ok=True)
    with open(archive_path, "rb") as fh:
        fh.seek(0, os.SEEK_END)
        size = fh.tell()
        fh.seek(size - FOOTER_SIZE)
        index_len, index_crc, magic = FOOTER.unpack(fh.read(FOOTER_SIZE))
        if magic != END_MAGIC:
            raise ValueError("not an arctool archive")
        fh.seek(size - FOOTER_SIZE - index_len)
        index = json.loads(zlib.decompress(fh.read(index_len)).decode("utf-8"))

        metas = {}
        for rec in index:
            fh.seek(rec["offset"])
            magic, btype, eid, flags, clen, ulen, crc = BLOCK_HEADER.unpack(
                fh.read(BLOCK_HEADER_SIZE)
            )
            if magic != BLOCK_MAGIC:
                raise ValueError("corrupt block")
            data = zlib.decompress(fh.read(clen))
            if (zlib.crc32(data) & 0xFFFFFFFF) != crc:
                raise ValueError("corrupt block")
            if btype == BLOCK_ENTRY_META:
                metas[eid] = json.loads(data.decode("utf-8"))
            elif btype == BLOCK_ENTRY_DATA:
                dest = os.path.join(out_dir, metas[eid]["path"])
                os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
                with open(dest, "ab") as out:
                    out.write(data)
    return sorted(m["path"] for m in metas.values())


if __name__ == "__main__":
    import sys

    baseline_unpack(sys.argv[1], sys.argv[2])
