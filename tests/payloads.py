"""Deterministic, self-validating page payloads for tests."""

from __future__ import annotations

import struct


def make_payload(page_id: int, version: int) -> bytes:
    # 16-byte fixed prefix + recognizable body so any stale version is caught.
    body = f"page={page_id};version={version};".encode("utf-8")
    return struct.pack("<II", page_id, version) + body


def payload_version(payload: bytes) -> tuple[int, int]:
    page_id, version = struct.unpack("<II", payload[:8])
    expected = f"page={page_id};version={version};".encode("utf-8")
    if not payload.startswith(struct.pack("<II", page_id, version) + expected):
        raise AssertionError("corrupt or stale payload")
    return page_id, version
