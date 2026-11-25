"""SHA-256 hashing and deterministic file partitioning utilities."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass


@dataclass(frozen=True)
class ChunkSlice:
    chunk_index: int
    data: bytes
    size_bytes: int
    checksum: str


def sha256_bytes(data: bytes) -> str:
    """Compute SHA-256 hex digest for a byte buffer."""
    return hashlib.sha256(data).hexdigest()


def split_bytes_into_chunks(data: bytes, chunk_size: int) -> list[ChunkSlice]:
    """Partition raw bytes into fixed-size chunks with SHA-256 checksums.

    An empty file (0 bytes) produces one zero-byte chunk so replication and
    recovery invariants apply uniformly to every file.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")

    if len(data) == 0:
        return [ChunkSlice(chunk_index=0, data=b"", size_bytes=0, checksum=sha256_bytes(b""))]

    chunks: list[ChunkSlice] = []
    for idx, offset in enumerate(range(0, len(data), chunk_size)):
        part = data[offset : offset + chunk_size]
        chunks.append(
            ChunkSlice(
                chunk_index=idx,
                data=part,
                size_bytes=len(part),
                checksum=sha256_bytes(part),
            )
        )
    return chunks
