"""Deterministic payloads and small source-tree builders."""

from __future__ import annotations

import hashlib
import os


def payload(marker: str, name: str, size: int = 8192) -> bytes:
    header = f"{marker}|{name}|".encode()
    seed = hashlib.sha256(header).digest()
    body = (seed * (size // len(seed) + 1))[: size - len(header)]
    return header + body


def read_marker(data: bytes) -> str:
    return data.split(b"|", 2)[0].decode()


def write_tree(root: str, marker: str, files: int, size: int = 8192) -> str:
    os.makedirs(root, exist_ok=True)
    for index in range(files):
        path = os.path.join(root, f"file-{index:04d}.dat")
        with open(path, "wb") as handle:
            handle.write(payload(marker, f"file-{index:04d}", size))
    return root
