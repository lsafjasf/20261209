import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import zlib

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

from arctool import pack, unpack
from arctool.errors import CorruptBlockError
from arctool.format import BLOCK_ENTRY_DATA, BLOCK_HEADER_SIZE
from arctool.unpack import _read_index


def make_file(path, size, fill="random"):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if fill == "zeros":
        with open(path, "wb") as fh:
            fh.truncate(size)
    else:
        with open(path, "wb") as fh:
            fh.write(os.urandom(size))
    return path


def read_index(archive):
    with open(archive, "rb") as fh:
        return _read_index(fh)


def corrupt_data_block(archive, entry_id, occurrence=0):
    """Flip bytes inside the payload of the n-th DATA block of an entry."""
    index = read_index(archive)
    recs = [r for r in index if r["entry_id"] == entry_id and r["type"] == BLOCK_ENTRY_DATA]
    rec = recs[occurrence]
    with open(archive, "r+b") as fh:
        fh.seek(rec["offset"] + BLOCK_HEADER_SIZE)
        byte = fh.read(1)
        fh.seek(rec["offset"] + BLOCK_HEADER_SIZE)
        fh.write(bytes([byte[0] ^ 0xFF]))
    return rec


def list_files(root):
    out = []
    for dirpath, _dirs, files in os.walk(root):
        for name in files:
            out.append(os.path.relpath(os.path.join(dirpath, name), root))
    return sorted(out)


class TempDirCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="arctool-test-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)

    def path(self, *parts):
        return os.path.join(self.tmp, *parts)


class RoundTripTest(TempDirCase):
    def test_roundtrip_multiple_entries(self):
        src = self.path("src")
        make_file(os.path.join(src, "a.bin"), 3_000_000)
        make_file(os.path.join(src, "b.bin"), 1_000_000)
        make_file(os.path.join(src, "empty.bin"), 0)
        arc = self.path("t.arc")
        self.assertEqual(pack([src], arc, base_dir=src), 3)
        out = self.path("out")
        report = unpack(arc, out)
        self.assertTrue(report.ok, report.failed)
        for name in ("a.bin", "b.bin", "empty.bin"):
            with open(os.path.join(src, name), "rb") as f1, open(
                os.path.join(out, name), "rb"
            ) as f2:
                self.assertEqual(f1.read(), f2.read(), name)


class CorruptionIsolationTest(TempDirCase):
    def setUp(self):
        super().setUp()
        self.src = self.path("src")
        self.files = {}
        for i, name in enumerate(("a.bin", "b.bin", "c.bin")):
            self.files[name] = make_file(
                os.path.join(self.src, name), 2_000_000 + i * 1000
            )
        self.arc = self.path("t.arc")
        pack([self.src], self.arc, base_dir=self.src)

    def test_bad_block_does_not_take_down_healthy_entries(self):
        corrupt_data_block(self.arc, entry_id=1)  # b.bin
        out = self.path("out")
        report = unpack(self.arc, out)
        self.assertEqual(sorted(report.extracted), ["a.bin", "c.bin"])
        self.assertEqual(len(report.failed), 1)
        self.assertEqual(report.failed[0][0], "b.bin")
        for name in ("a.bin", "c.bin"):
            with open(os.path.join(self.src, name), "rb") as f1, open(
                os.path.join(out, name), "rb"
            ) as f2:
                self.assertEqual(f1.read(), f2.read(), name)

    def test_failed_entry_leaves_no_visible_output(self):
        corrupt_data_block(self.arc, entry_id=1)
        out = self.path("out")
        unpack(self.arc, out)
        self.assertEqual(list_files(out), ["a.bin", "c.bin"])

    def test_damaged_footer_falls_back_to_scan(self):
        with open(self.arc, "r+b") as fh:
            fh.seek(-8, os.SEEK_END)
            fh.write(b"GARBAGE!")
        out = self.path("out")
        report = unpack(self.arc, out)
        self.assertTrue(report.ok, report.failed)
        self.assertEqual(sorted(report.extracted), ["a.bin", "b.bin", "c.bin"])

    def test_corrupt_meta_only_fails_its_entry(self):
        index = read_index(self.arc)
        meta = [r for r in index if r["entry_id"] == 0 and r["type"] == 1][0]
        with open(self.arc, "r+b") as fh:
            fh.seek(meta["offset"] + BLOCK_HEADER_SIZE)
            byte = fh.read(1)
            fh.seek(meta["offset"] + BLOCK_HEADER_SIZE)
            fh.write(bytes([byte[0] ^ 0xFF]))
        out = self.path("out")
        report = unpack(self.arc, out)
        self.assertEqual(sorted(report.extracted), ["b.bin", "c.bin"])
        self.assertEqual(len(report.failed), 1)


class AtomicityTest(TempDirCase):
    def setUp(self):
        super().setUp()
        self.src = self.path("src")
        for name in ("a.bin", "b.bin"):
            make_file(os.path.join(self.src, name), 2_000_000)
        self.arc = self.path("t.arc")
        pack([self.src], self.arc, base_dir=self.src)

    def test_interrupt_leaves_no_partial_output(self):
        calls = {"n": 0}

        def hook():
            calls["n"] += 1
            if calls["n"] == 1:
                raise KeyboardInterrupt

        out = self.path("out")
        with self.assertRaises(KeyboardInterrupt):
            unpack(self.arc, out, workers=1, progress_hook=hook)
        self.assertEqual(list_files(out), [])

    def test_block_error_cleans_partial_and_continues(self):
        calls = {"n": 0}

        def hook():
            calls["n"] += 1
            if calls["n"] == 1:
                raise CorruptBlockError("simulated")

        out = self.path("out")
        report = unpack(self.arc, out, workers=1, progress_hook=hook)
        self.assertEqual(len(report.failed), 1)
        self.assertEqual(len(report.extracted), 1)
        self.assertEqual(len(list_files(out)), 1)

    def test_stale_partials_swept_on_next_run(self):
        out = self.path("out")
        os.makedirs(out)
        stale = os.path.join(out, ".ghost.bin.part-99999")
        with open(stale, "wb") as fh:
            fh.write(b"debris")
        report = unpack(self.arc, out)
        self.assertTrue(report.ok, report.failed)
        self.assertNotIn(".ghost.bin.part-99999", list_files(out))


class NestedArchiveTest(TempDirCase):
    def _build(self):
        # level 2 (innermost)
        l2_src = self.path("l2src")
        make_file(os.path.join(l2_src, "deep.txt"), 100_000)
        l2_arc = self.path("l2.arc")
        pack([l2_src], l2_arc, base_dir=l2_src)
        # level 1
        l1_src = self.path("l1src")
        os.makedirs(l1_src)
        shutil.copy(l2_arc, os.path.join(l1_src, "inner.arc"))
        make_file(os.path.join(l1_src, "mid.txt"), 200_000)
        l1_arc = self.path("l1.arc")
        pack([l1_src], l1_arc, base_dir=l1_src)
        # level 0
        l0_src = self.path("l0src")
        os.makedirs(l0_src)
        shutil.copy(l1_arc, os.path.join(l0_src, "outer.arc"))
        make_file(os.path.join(l0_src, "top.txt"), 50_000)
        l0_arc = self.path("l0.arc")
        pack([l0_src], l0_arc, base_dir=l0_src)
        return l0_arc

    def test_nested_archives_expand_recursively(self):
        arc = self._build()
        out = self.path("out")
        report = unpack(arc, out)
        self.assertTrue(report.ok, report.failed)
        files = list_files(out)
        self.assertIn("top.txt", files)
        self.assertIn("outer.arc", files)
        self.assertIn("outer.arc.unpacked/mid.txt", files)
        self.assertIn("outer.arc.unpacked/inner.arc", files)
        self.assertIn("outer.arc.unpacked/inner.arc.unpacked/deep.txt", files)

    def test_corruption_inside_nested_archive_is_isolated(self):
        arc = self._build()
        out = self.path("out")
        # corrupt one block inside the *innermost* archive by first
        # corrupting the copy that gets packed at level 1.
        # Rebuild with a corrupted inner archive instead:
        l2_src = self.path("l2src")
        l2_arc = self.path("l2.arc")
        corrupt_data_block(l2_arc, entry_id=0)
        l1_src = self.path("l1src")
        shutil.copy(l2_arc, os.path.join(l1_src, "inner.arc"))
        l1_arc = self.path("l1.arc")
        pack([l1_src], l1_arc, base_dir=l1_src)
        l0_src = self.path("l0src")
        shutil.copy(l1_arc, os.path.join(l0_src, "outer.arc"))
        pack([l0_src], arc, base_dir=l0_src)

        report = unpack(arc, out)
        files = list_files(out)
        self.assertIn("top.txt", files)
        self.assertIn("outer.arc.unpacked/mid.txt", files)
        self.assertEqual(len(report.failed), 1)
        self.assertIn("deep.txt", report.failed[0][0])

    def test_depth_limit_stops_recursion(self):
        arc = self._build()
        out = self.path("out")
        report = unpack(arc, out, max_depth=1)
        files = list_files(out)
        self.assertIn("outer.arc", files)
        self.assertNotIn("outer.arc.unpacked/mid.txt", files)


class ResourceLimitTest(TempDirCase):
    def test_temp_budget_enforced_gracefully(self):
        src = self.path("src")
        make_file(os.path.join(src, "big.bin"), 4_000_000)
        arc = self.path("t.arc")
        pack([src], arc, base_dir=src)
        out = self.path("out")
        report = unpack(arc, out, temp_budget=1_000_000)
        self.assertEqual(report.extracted, [])
        self.assertEqual(len(report.failed), 1)
        self.assertIn("temp disk budget", report.failed[0][1])
        self.assertEqual(list_files(out), [])

    def test_path_traversal_rejected(self):
        # hand-build an archive whose meta points outside the output dir
        from arctool.format import (
            ARCHIVE_MAGIC, BLOCK_ENTRY_META, END_MAGIC, FLAG_LAST, FOOTER,
        )
        from arctool.pack import _write_block

        arc = self.path("evil.arc")
        index = []
        with open(arc, "wb") as out:
            out.write(ARCHIVE_MAGIC)
            meta = json.dumps(
                {"path": "../escape.txt", "size": 0, "archive": False}
            ).encode()
            _write_block(out, BLOCK_ENTRY_META, 0, FLAG_LAST, meta, index)
            blob = zlib.compress(json.dumps(index).encode())
            out.write(blob)
            out.write(FOOTER.pack(len(blob), zlib.crc32(blob) & 0xFFFFFFFF, END_MAGIC))
        out_dir = self.path("out")
        report = unpack(arc, out_dir)
        self.assertEqual(report.extracted, [])
        self.assertFalse(os.path.exists(self.path("escape.txt")))

    def _measure_child_peak_rss_mb(self, argv):
        wrapper = (
            "import resource,subprocess,sys;"
            "subprocess.run(sys.argv[1:],check=True);"
            "print(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss/1024)"
        )
        proc = subprocess.run(
            [sys.executable, "-c", wrapper] + argv,
            capture_output=True, text=True, cwd=REPO_ROOT,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return float(proc.stdout.strip().splitlines()[-1])

    def test_nested_unpack_memory_bounded(self):
        # 300 MB of zeros nested three levels deep must unpack with
        # far less than 512 MB of resident memory.
        l2_src = self.path("l2src")
        make_file(os.path.join(l2_src, "blob.bin"), 300 * 1024 * 1024, fill="zeros")
        l2_arc = self.path("l2.arc")
        pack([l2_src], l2_arc, base_dir=l2_src)
        l1_src = self.path("l1src")
        os.makedirs(l1_src)
        shutil.copy(l2_arc, os.path.join(l1_src, "inner.arc"))
        l1_arc = self.path("l1.arc")
        pack([l1_src], l1_arc, base_dir=l1_src)
        l0_src = self.path("l0src")
        os.makedirs(l0_src)
        shutil.copy(l1_arc, os.path.join(l0_src, "outer.arc"))
        l0_arc = self.path("l0.arc")
        pack([l0_src], l0_arc, base_dir=l0_src)

        out = self.path("out")
        peak_mb = self._measure_child_peak_rss_mb(
            [sys.executable, "-m", "arctool", "unpack", l0_arc, "-o", out]
        )
        self.assertLess(peak_mb, 512)
        deep = os.path.join(
            out, "outer.arc.unpacked", "inner.arc.unpacked", "blob.bin"
        )
        self.assertEqual(os.path.getsize(deep), 300 * 1024 * 1024)
