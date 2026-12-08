"""Tests for the tagged value codec and type-strict comparison."""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import math
import struct
import unittest

from convtool.model import (
    ByteReader,
    LosslessError,
    decode_value,
    encode_value,
    same_value,
    type_name,
)


def round_trip(value):
    out = bytearray()
    encode_value(value, out)
    return decode_value(ByteReader(bytes(out)))


class CodecRoundTripTests(unittest.TestCase):
    def test_scalars_keep_exact_types(self):
        cases = [
            None,
            True,
            False,
            0,
            1,
            -123456789012345678901234567890,
            10 ** 200,
            1.0,
            1.5,
            -0.0,
            1e308,
            float("inf"),
            float("-inf"),
            float("nan"),
            "",
            "hello",
            "héllo 😀",
            "lone surrogate \ud800 end",
        ]
        for value in cases:
            with self.subTest(value=repr(value)[:40]):
                decoded = round_trip(value)
                if isinstance(value, float) and math.isnan(value):
                    self.assertTrue(math.isnan(decoded))
                    self.assertEqual(
                        struct.pack("<d", decoded), struct.pack("<d", value)
                    )
                else:
                    self.assertTrue(same_value(value, decoded))
                    self.assertEqual(type(decoded), type(value))

    def test_float_bits_are_preserved(self):
        for bits in (0x0000000000000001, 0x7FF0000000000000, 0xFFF8000000000000):
            value = struct.unpack("<d", struct.pack("<Q", bits))[0]
            decoded = round_trip(value)
            self.assertEqual(
                struct.pack("<d", decoded), struct.pack("<d", value)
            )

    def test_nested_containers_and_key_order(self):
        value = {
            "z": [1, {"a": None, "b": [True, False, 1.0]}],
            "a": {"x-vendor-ext": {"keep": [1, 2, 3]}},
            "empty_object": {},
            "empty_array": [],
        }
        decoded = round_trip(value)
        self.assertTrue(same_value(value, decoded))
        self.assertEqual(list(decoded.keys()), list(value.keys()))
        self.assertEqual(
            list(decoded["z"][1].keys()), list(value["z"][1].keys())
        )

    def test_explicit_null_differs_from_missing_key_and_empty_string(self):
        explicit_null = {"field": None}
        missing = {}
        empty_string = {"field": ""}
        zero = {"field": 0}
        false = {"field": False}
        self.assertFalse(same_value(explicit_null, missing))
        self.assertFalse(same_value(explicit_null, empty_string))
        self.assertFalse(same_value(empty_string, zero))
        self.assertFalse(same_value(zero, false))
        # Round trip each distinctly.
        for record in (explicit_null, missing, empty_string, zero, false):
            self.assertTrue(same_value(record, round_trip(record)))

    def test_numeric_type_distinctions(self):
        self.assertFalse(same_value(1, 1.0))
        self.assertFalse(same_value(1.0, 1))
        self.assertFalse(same_value(True, 1))
        self.assertFalse(same_value(False, 0))
        self.assertFalse(same_value("123", 123))
        self.assertTrue(same_value(123, 123))
        self.assertTrue(same_value(1.5, 1.5))

    def test_type_name(self):
        self.assertEqual(type_name(None), "null")
        self.assertEqual(type_name(True), "bool")
        self.assertEqual(type_name(1), "int")
        self.assertEqual(type_name(1.0), "float")
        self.assertEqual(type_name("s"), "str")
        self.assertEqual(type_name([]), "array")
        self.assertEqual(type_name({}), "object")

    def test_unsupported_value_rejected(self):
        with self.assertRaises(LosslessError):
            encode_value(object(), bytearray())
        with self.assertRaises(LosslessError):
            encode_value({1: "non-string key"}, bytearray())

    def test_trailing_bytes_rejected_by_record_decoder(self):
        from convtool.model import decode_records

        out = bytearray()
        encode_value(1, out)
        out.append(0xFF)  # bogus extra tag
        with self.assertRaises(LosslessError):
            list(decode_records(bytes(out), 1))


if __name__ == "__main__":
    unittest.main()
