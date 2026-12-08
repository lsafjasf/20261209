"""On-disk archive layout.

The archive is a sequence of independently-framed blocks followed by a
compressed index and a fixed-size footer::

    [block]* [zlib(index json)] [footer]

Every block carries its own magic, length and CRC so a damaged block can
be skipped without losing stream synchronisation.  The footer index maps
entry ids to their block offsets, which lets the extractor isolate a bad
block to the single entry it belongs to.

Block header (little endian)::

    magic      4s   BLOCK_MAGIC
    type       B    BLOCK_ENTRY_META | BLOCK_ENTRY_DATA
    entry_id   I    owner entry
    flags      B    bit0: last block of the entry
    comp_len   I    compressed payload length
    uncomp_len I    uncompressed payload length
    crc32      I    CRC-32 of the *uncompressed* payload
"""

import struct

ARCHIVE_MAGIC = b"ARC1"
BLOCK_MAGIC = b"BLK1"
END_MAGIC = b"ARC1END!"

BLOCK_ENTRY_META = 1
BLOCK_ENTRY_DATA = 2

FLAG_LAST = 0x01

BLOCK_HEADER = struct.Struct("<4sBIBIII")
BLOCK_HEADER_SIZE = BLOCK_HEADER.size

# footer: index_len (Q), index_crc32 (I), magic (8s)
FOOTER = struct.Struct("<QI8s")
FOOTER_SIZE = FOOTER.size

DEFAULT_BLOCK_SIZE = 4 * 1024 * 1024
IO_CHUNK = 1024 * 1024

# Safety limits for nested (archive-inside-archive) extraction.
MAX_NESTED_DEPTH = 8
