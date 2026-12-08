"""End-to-end JSONL <-> RCF losslessness and CLI tests."""

import base64
import json
import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from convtool.convert import (
    convert_jsonl_to_rcf,
    convert_rcf_to_jsonl,
    verify_lossless,
)
from convtool.model import same_value
from convtool.rcf import read_header_only, scan_rcf

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


RICH_LINES = [
    {
        "id": 1,
        "name": "alice",
        "explicit_null": None,
        "missing_like": None,
        "empty_string": "",
        "zero": 0,
        "false_flag": False,
        "true_flag": True,
        "int_value": 42,
        "float_value": 1.5,
        "float_one": 1.0,
        "big_int": 10 ** 120 + 7,
        "negative_float": -0.0,
        "string_number": "12345",
        "unicode": "h\u00e9llo \U0001F600 \ud800",
        "x-vendor-extension": {
            "vendor": "acme",
            "priority": 9,
            "tags": ["a", "b", None],
            "nested": {"keep": [1, 2.0, True, "x"]},
        },
        "_unknown_ext": [{"opaque": True, "bytes": "AAECAw=="}],
    },
    {
        "id": 2,
        "name": "bob",
        "explicit_null": None,
        "empty_string": "",
        "zero": 0,
        "false_flag": False,
        "float_value": 1e308,
        "nan_value": float("nan"),
        "inf_value": float("inf"),
        "x-custom": {"deep": {"deeper": [None, {}, []]}},
    },
    None,
    42,
    "scalar string",
    True,
    False,
    [],
    {},
]


def write_jsonl(path, records, raw_text=None):
    with open(path, "w", encoding="utf-8") as handle:
        if raw_text is not None:
            handle.write(raw_text)
            return
        for record in records:
            # ensure_ascii=True emits the lone surrogate as a valid
            # \ud800 JSON escape, exactly like real-world JSONL exports.
            handle.write(json.dumps(record, ensure_ascii=True, allow_nan=True) + "\n")


def read_jsonl(path):
    records = []
    with open(path, "rb") as handle:
        for line in handle:
            if line.strip():
                records.append(json.loads(line))
    return records


class ConversionRoundTripTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = self.tmp.name
        self.src = os.path.join(self.dir, "sample.jsonl")
        write_jsonl(self.src, RICH_LINES)

    def tearDown(self):
        self.tmp.cleanup()

    def assertLosslessRoundTrip(self, compression, chunk_bytes=4096):
        rcf_path = os.path.join(self.dir, f"sample-{compression}.rcf")
        back_path = os.path.join(self.dir, f"sample-{compression}.jsonl")

        forward = convert_jsonl_to_rcf(
            self.src,
            rcf_path,
            chunk_target=chunk_bytes,
            compression=compression,
        )
        self.assertEqual(forward.records, len(RICH_LINES))
        self.assertGreater(forward.chunks, 0)
        self.assertTrue(os.path.exists(rcf_path))

        result = verify_lossless(self.src, rcf_path)
        self.assertTrue(result.ok, msg=result.mismatches)
        self.assertEqual(result.jsonl_records, len(RICH_LINES))
        self.assertEqual(result.rcf_records, len(RICH_LINES))

        convert_rcf_to_jsonl(rcf_path, back_path)
        original = read_jsonl(self.src)
        restored = read_jsonl(back_path)
        self.assertEqual(len(original), len(restored))
        for index, (left, right) in enumerate(zip(original, restored)):
            self.assertTrue(
                same_value(left, right),
                msg=f"record {index} differs:\n{left!r}\nvs\n{right!r}",
            )

        # No staging/lock residue after a successful run.
        leftovers = [
            name
            for name in os.listdir(self.dir)
            if name.endswith((".convstage", ".convlock"))
        ]
        self.assertEqual(leftovers, [])
        return rcf_path, back_path, forward

    def test_zlib_roundtrip_preserves_everything(self):
        self.assertLosslessRoundTrip("zlib", chunk_bytes=512)

    def test_uncompressed_roundtrip_preserves_everything(self):
        self.assertLosslessRoundTrip("none", chunk_bytes=512)

    def test_single_chunk_path(self):
        self.assertLosslessRoundTrip("zlib", chunk_bytes=64 * 1024 * 1024)

    def test_raw_utf8_jsonl_is_supported(self):
        raw_src = os.path.join(self.dir, "raw-utf8.jsonl")
        with open(raw_src, "wb") as handle:
            handle.write(
                json.dumps(
                    {"greeting": "héllo wörld 😀", "n": 7, "ok": True},
                    ensure_ascii=False,
                ).encode("utf-8")
                + b"\n"
            )
        rcf_path = os.path.join(self.dir, "raw-utf8.rcf")
        convert_jsonl_to_rcf(raw_src, rcf_path, chunk_target=1024)
        self.assertTrue(verify_lossless(raw_src, rcf_path).ok)
        back = os.path.join(self.dir, "raw-utf8-back.jsonl")
        convert_rcf_to_jsonl(rcf_path, back)
        restored = read_jsonl(back)
        self.assertEqual(restored[0]["greeting"], "héllo wörld 😀")

    def test_blank_lines_keep_frame_offsets_contiguous(self):
        mixed_src = os.path.join(self.dir, "blanks-mixed.jsonl")
        with open(mixed_src, "w", encoding="utf-8") as handle:
            for i in range(300):
                if i % 7 == 0:
                    handle.write("\n")
                handle.write(json.dumps({"i": i, "pad": "x" * 120}) + "\n")
                if i % 5 == 0:
                    handle.write("   \n")
        mixed_rcf = os.path.join(self.dir, "blanks-mixed.rcf")
        convert_jsonl_to_rcf(mixed_src, mixed_rcf, chunk_target=2048)
        scan = scan_rcf(mixed_rcf)
        self.assertTrue(scan.complete, msg=scan.error)
        self.assertTrue(scan.totals_consistent())
        self.assertTrue(verify_lossless(mixed_src, mixed_rcf).ok)

    def test_verify_detects_mismatched_files(self):
        other = os.path.join(self.dir, "other.jsonl")
        write_jsonl(other, [{"a": 1}, {"b": 2}])
        rcf_a = os.path.join(self.dir, "a.rcf")
        rcf_b = os.path.join(self.dir, "b.rcf")
        convert_jsonl_to_rcf(self.src, rcf_a, chunk_target=1024)
        convert_jsonl_to_rcf(other, rcf_b, chunk_target=1024)

        result = verify_lossless(other, rcf_a)
        self.assertFalse(result.ok)
        self.assertTrue(result.mismatches)

        count_result = verify_lossless(self.src, rcf_b)
        self.assertFalse(count_result.ok)
        self.assertTrue(
            any(item["kind"] == "count" for item in count_result.mismatches)
        )

    def test_corrupt_rcf_is_detected(self):
        rcf_path = os.path.join(self.dir, "corrupt.rcf")
        convert_jsonl_to_rcf(self.src, rcf_path, chunk_target=512)
        with open(rcf_path, "r+b") as handle:
            handle.seek(max(64, os.path.getsize(rcf_path) // 2))
            byte = handle.read(1)
            handle.seek(-1, os.SEEK_CUR)
            handle.write(bytes([byte[0] ^ 0xFF]))
        with self.assertRaises(Exception):
            verify_lossless(self.src, rcf_path)
        scan = scan_rcf(rcf_path)
        self.assertFalse(scan.complete)

    def test_empty_and_blank_only_inputs(self):
        empty_src = os.path.join(self.dir, "empty.jsonl")
        open(empty_src, "w").close()
        empty_rcf = os.path.join(self.dir, "empty.rcf")
        report = convert_jsonl_to_rcf(empty_src, empty_rcf)
        self.assertEqual(report.records, 0)
        self.assertTrue(verify_lossless(empty_src, empty_rcf).ok)
        empty_back = os.path.join(self.dir, "empty-back.jsonl")
        convert_rcf_to_jsonl(empty_rcf, empty_back)
        self.assertEqual(open(empty_back, "rb").read(), b"")

        blank_src = os.path.join(self.dir, "blanks.jsonl")
        with open(blank_src, "w") as handle:
            handle.write("\n   \n\t\n")
        blank_rcf = os.path.join(self.dir, "blanks.rcf")
        convert_jsonl_to_rcf(blank_src, blank_rcf)
        self.assertTrue(verify_lossless(blank_src, blank_rcf).ok)

    def test_invalid_json_fails_and_leaves_no_stage(self):
        bad_src = os.path.join(self.dir, "bad.jsonl")
        with open(bad_src, "w") as handle:
            handle.write('{"ok": 1}\n')
            handle.write('{not valid json\n')
        bad_rcf = os.path.join(self.dir, "bad.rcf")
        with self.assertRaises(Exception):
            convert_jsonl_to_rcf(bad_src, bad_rcf, chunk_target=1024)
        self.assertFalse(os.path.exists(bad_rcf))
        self.assertFalse(os.path.exists(bad_rcf + ".convstage"))
        self.assertFalse(os.path.exists(bad_rcf + ".convlock"))

    def test_meta_and_unknown_extension_blocks_survive_header(self):
        meta_path = os.path.join(self.dir, "meta.json")
        with open(meta_path, "w", encoding="utf-8") as handle:
            json.dump({"source-system": "feishu-export", "version": 3, "keep": [1, 2]}, handle)
        ext_path = os.path.join(self.dir, "vendor.bin")
        ext_payload = bytes(range(256)) * 4
        with open(ext_path, "wb") as handle:
            handle.write(ext_payload)

        rcf_path = os.path.join(self.dir, "meta.rcf")
        meta = json.load(open(meta_path, encoding="utf-8"))
        extensions = [
            {
                "id": "x-vendor-unknown",
                "encoding": "base64",
                "data": base64.b64encode(ext_payload).decode("ascii"),
            }
        ]
        convert_jsonl_to_rcf(
            self.src, rcf_path, meta=meta, extensions=extensions, chunk_target=1024
        )
        header = read_header_only(rcf_path)
        self.assertEqual(header["meta"]["source-system"], "feishu-export")
        self.assertEqual(header["meta"]["version"], 3)
        self.assertEqual(header["extensions"][0]["id"], "x-vendor-unknown")
        restored = base64.b64decode(header["extensions"][0]["data"])
        self.assertEqual(restored, ext_payload)

    def test_second_conversion_is_idempotent(self):
        rcf_path = os.path.join(self.dir, "idem.rcf")
        first = convert_jsonl_to_rcf(self.src, rcf_path, chunk_target=1024)
        mtime_before = os.stat(rcf_path).st_mtime_ns
        second = convert_jsonl_to_rcf(self.src, rcf_path, chunk_target=1024)
        self.assertEqual(second.recovery, "already-complete")
        self.assertEqual(os.stat(rcf_path).st_mtime_ns, mtime_before)
        self.assertEqual(first.records, second.records)


class CliSubprocessTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = self.tmp.name
        self.src = os.path.join(self.dir, "cli.jsonl")
        write_jsonl(self.src, RICH_LINES[:4])
        self.env = dict(os.environ, PYTHONPATH=REPO_ROOT)

    def tearDown(self):
        self.tmp.cleanup()

    def run_cli(self, *args):
        return subprocess.run(
            [sys.executable, "-m", "convtool", *args],
            cwd=REPO_ROOT,
            env=self.env,
            capture_output=True,
            text=True,
            timeout=120,
        )

    def test_cli_convert_verify_info_roundtrip(self):
        rcf_path = os.path.join(self.dir, "cli.rcf")
        back_path = os.path.join(self.dir, "cli-back.jsonl")
        report_path = os.path.join(self.dir, "report.json")

        done = self.run_cli(
            "convert", self.src, rcf_path, "--chunk-bytes", "1024",
            "--report", report_path,
        )
        self.assertEqual(done.returncode, 0, msg=done.stderr)
        self.assertIn("jsonl->rcf", done.stdout)
        report = json.load(open(report_path, encoding="utf-8"))
        self.assertEqual(report["records"], 4)
        self.assertLess(report["peak_rss_kb"], 512 * 1024)

        verified = self.run_cli("verify", self.src, rcf_path)
        self.assertEqual(verified.returncode, 0, msg=verified.stderr)
        self.assertIn("OK", verified.stdout)

        info = self.run_cli("info", rcf_path)
        self.assertEqual(info.returncode, 0, msg=info.stderr)
        self.assertIn("records in", info.stdout)

        header = self.run_cli("header", rcf_path)
        self.assertEqual(header.returncode, 0, msg=header.stderr)
        self.assertEqual(json.loads(header.stdout)["fmt"], "rcf")

        back = self.run_cli("convert", rcf_path, back_path)
        self.assertEqual(back.returncode, 0, msg=back.stderr)
        self.assertIn("rcf->jsonl", back.stdout)

        self.assertTrue(verify_lossless(self.src, rcf_path).ok)
        original = read_jsonl(self.src)
        restored = read_jsonl(back_path)
        self.assertEqual(len(original), len(restored))
        self.assertTrue(all(same_value(a, b) for a, b in zip(original, restored)))

    def test_cli_verify_failure_exit_code(self):
        other = os.path.join(self.dir, "other.jsonl")
        write_jsonl(other, [{"totally": "different"}])
        rcf_path = os.path.join(self.dir, "cli.rcf")
        self.run_cli("convert", self.src, rcf_path, "--chunk-bytes", "1024")
        result = self.run_cli("verify", other, rcf_path)
        self.assertEqual(result.returncode, 1)
        self.assertIn("MISMATCH", result.stderr)

    def test_cli_bad_input_exit_code(self):
        bad = os.path.join(self.dir, "bad.jsonl")
        with open(bad, "w") as handle:
            handle.write("{broken\n")
        out = os.path.join(self.dir, "bad.rcf")
        result = self.run_cli("convert", bad, out)
        self.assertEqual(result.returncode, 2)
        self.assertIn("error", result.stderr)
        self.assertFalse(os.path.exists(out))


if __name__ == "__main__":
    unittest.main()
