"""Tagged, self-describing codec for the JSON data model.

Every JSON value carries an explicit type tag on the wire.  The codec never
infers or coerces types, so the distinctions a naive converter loses are all
preserved bit-for-bit at the data-model level:

* explicit ``null`` vs an absent object key vs ``""`` vs ``0`` vs ``False``;
* ``bool`` vs integer (``true`` is not ``1``);
* arbitrary-precision integers and IEEE-754 float bits (including NaN/Inf);
* strings (including lone surrogates and non-ASCII) as UTF-8;
* ordered arrays and ordered objects with arbitrary, possibly unknown, keys
  (for example ``x-vendor-ext`` extension fields).

The wire format is a sequence of self-delimiting tagged values, which makes a
concatenated chunk payload trivially decodable without a schema.
"""

from __future__ import annotations

import struct
from typing import Any, Iterator

TAG_NULL = 0
TAG_FALSE = 1
TAG_TRUE = 2
TAG_INT = 3
TAG_FLOAT = 4
TAG_STR = 5
TAG_ARRAY = 6
TAG_OBJECT = 7

_U32 = struct.Struct("<I")
_U64 = struct.Struct("<Q")
_F64 = struct.Struct("<d")


class LosslessError(ValueError):
    """Base class for codec / conversion contract violations."""


class TruncatedPayload(LosslessError):
    """A tagged value or frame ended before its declared content."""


def type_name(value: Any) -> str:
    """Stable, schema-like type name used by ``rcf info`` / reports."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "str"
    if isinstance(value, (list, tuple)):
        return "array"
    if isinstance(value, dict):
        return "object"
    return type(value).__name__


def encode_value(
    value: Any,
    out: bytearray,
    *,
    _append=bytearray.append,
    _extend=bytearray.extend,
    _pack_u32=_U32.pack,
    _pack_u64=_U64.pack,
    _pack_f64=_F64.pack,
) -> None:
    """Append one tagged encoding of ``value`` to ``out``.

    The hot path binds the bytearray/struct methods as defaults so the
    per-value work stays in cheap C calls; exact ``type(...) is`` checks
    keep ``bool`` distinct from ``int`` without subclass surprises.
    """
    if value is None:
        _append(out, TAG_NULL)
        return

    kind = type(value)

    if kind is str:
        raw = value.encode("utf-8", "surrogatepass")
        if len(raw) > 0xFFFFFFFF:
            raise LosslessError("string exceeds the 4 GiB length limit")
        _append(out, TAG_STR)
        _extend(out, _pack_u32(len(raw)))
        _extend(out, raw)
        return
    if kind is bool:
        _append(out, TAG_TRUE if value else TAG_FALSE)
        return
    if kind is int:
        raw = str(value).encode("ascii")
        _append(out, TAG_INT)
        _extend(out, _pack_u32(len(raw)))
        _extend(out, raw)
        return
    if kind is float:
        _append(out, TAG_FLOAT)
        _extend(out, _pack_f64(value))
        return
    if kind is list or kind is tuple:
        _append(out, TAG_ARRAY)
        _extend(out, _pack_u64(len(value)))
        for item in value:
            encode_value(item, out)
        return
    if kind is dict:
        _append(out, TAG_OBJECT)
        _extend(out, _pack_u64(len(value)))
        for key, item in value.items():
            if type(key) is not str:
                raise LosslessError(
                    f"JSON object keys must be strings, got {type_name(key)}"
                )
            key_raw = key.encode("utf-8", "surrogatepass")
            if len(key_raw) > 0xFFFFFFFF:
                raise LosslessError("object key exceeds the 4 GiB length limit")
            _extend(out, _pack_u32(len(key_raw)))
            _extend(out, key_raw)
            # Inline the primitive leaf encodings to avoid one recursive
            # dispatch per field on the hot record path; containers and
            # unsupported values still go through encode_value.  The emitted
            # bytes are identical to the generic path.
            item_kind = type(item)
            if item is None:
                _append(out, TAG_NULL)
            elif item_kind is str:
                raw = item.encode("utf-8", "surrogatepass")
                if len(raw) > 0xFFFFFFFF:
                    raise LosslessError("string exceeds the 4 GiB length limit")
                _append(out, TAG_STR)
                _extend(out, _pack_u32(len(raw)))
                _extend(out, raw)
            elif item_kind is bool:
                _append(out, TAG_TRUE if item else TAG_FALSE)
            elif item_kind is int:
                raw = str(item).encode("ascii")
                _append(out, TAG_INT)
                _extend(out, _pack_u32(len(raw)))
                _extend(out, raw)
            elif item_kind is float:
                _append(out, TAG_FLOAT)
                _extend(out, _pack_f64(item))
            else:
                encode_value(item, out)
        return

    raise LosslessError(f"cannot encode JSON value of type {kind!r}")


class ByteReader:
    """Sequential little-endian reader over a bytes payload."""

    __slots__ = ("buf", "pos", "end")

    def __init__(self, buf: bytes, pos: int = 0) -> None:
        self.buf = buf
        self.pos = pos
        self.end = len(buf)

    def read_u8(self) -> int:
        if self.pos + 1 > self.end:
            raise TruncatedPayload("unexpected end of payload (u8)")
        value = self.buf[self.pos]
        self.pos += 1
        return value

    def read_u32(self) -> int:
        if self.pos + 4 > self.end:
            raise TruncatedPayload("unexpected end of payload (u32)")
        value = _U32.unpack_from(self.buf, self.pos)[0]
        self.pos += 4
        return value

    def read_u64(self) -> int:
        if self.pos + 8 > self.end:
            raise TruncatedPayload("unexpected end of payload (u64)")
        value = _U64.unpack_from(self.buf, self.pos)[0]
        self.pos += 8
        return value

    def take(self, length: int) -> bytes:
        if length < 0 or self.pos + length > self.end:
            raise TruncatedPayload(
                f"want {length} bytes at {self.pos}, have {self.end - self.pos}"
            )
        chunk = self.buf[self.pos:self.pos + length]
        self.pos += length
        return chunk

    def read_text(self, length: int) -> str:
        return self.take(length).decode("utf-8", errors="surrogatepass")

    def remaining(self) -> int:
        return self.end - self.pos


def decode_value(reader: ByteReader) -> Any:
    """Decode one tagged value from ``reader``."""
    tag = reader.read_u8()

    if tag == TAG_NULL:
        return None
    if tag == TAG_FALSE:
        return False
    if tag == TAG_TRUE:
        return True
    if tag == TAG_INT:
        length = reader.read_u32()
        return int(reader.take(length).decode("ascii"))
    if tag == TAG_FLOAT:
        return _F64.unpack(reader.take(8))[0]
    if tag == TAG_STR:
        length = reader.read_u32()
        return reader.read_text(length)
    if tag == TAG_ARRAY:
        count = reader.read_u64()
        return [decode_value(reader) for _ in range(count)]
    if tag == TAG_OBJECT:
        count = reader.read_u64()
        result: dict[str, Any] = {}
        for _ in range(count):
            key_length = reader.read_u32()
            key = reader.read_text(key_length)
            result[key] = decode_value(reader)
        return result

    raise LosslessError(f"unknown tagged value tag 0x{tag:02x}")


def decode_records(payload: bytes, count: int) -> Iterator[Any]:
    """Yield ``count`` top-level values from one chunk payload."""
    reader = ByteReader(payload)
    for _ in range(count):
        yield decode_value(reader)
    if reader.remaining() != 0:
        raise LosslessError(
            f"chunk payload has {reader.remaining()} trailing bytes after records"
        )


def encode_records(records: Iterator[Any] | list[Any]) -> tuple[bytearray, int]:
    """Encode a batch of records; return the buffer and record count."""
    out = bytearray()
    count = 0
    for record in records:
        encode_value(record, out)
        count += 1
    return out, count


def same_value(left: Any, right: Any) -> bool:
    """Type-strict structural equality used by the lossless verifier.

    Unlike Python's ``==`` this never collapses ``1``/``1.0`` or
    ``True``/``1``, and compares floats by their exact IEEE bits so NaN and
    signed zero round-trip comparisons are meaningful.
    """
    if left is None or right is None:
        return left is None and right is None

    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left == right

    if isinstance(left, int) and isinstance(right, int):
        return left == right

    if isinstance(left, float) and isinstance(right, float):
        return _F64.pack(left) == _F64.pack(right)

    if isinstance(left, str) and isinstance(right, str):
        return left == right

    if isinstance(left, (list, tuple)) and isinstance(right, (list, tuple)):
        return len(left) == len(right) and all(
            same_value(a, b) for a, b in zip(left, right)
        )

    if isinstance(left, dict) and isinstance(right, dict):
        left_keys = list(left.keys())
        right_keys = list(right.keys())
        if left_keys != right_keys:
            return False
        return all(same_value(left[k], right[k]) for k in left_keys)

    return False
