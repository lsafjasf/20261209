"""Deterministic, self-validating payloads for store tests."""

import hashlib


def make_payload(key: str, seq: int, size: int = 4096) -> bytes:
    header = f"{key}|{seq}|".encode()
    block = hashlib.sha256(header).digest()
    body = (block * (size // len(block) + 1))[: max(0, size - len(header))]
    return header + body


def validate_payload(data: bytes) -> tuple[str, int]:
    parts = data.split(b"|", 2)
    if len(parts) != 3:
        raise ValueError("corrupt payload header")
    key = parts[0].decode()
    seq = int(parts[1])
    if data != make_payload(key, seq, len(data)):
        raise ValueError("payload body mismatch")
    return key, seq
