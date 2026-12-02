"""Atomic local disk chunk storage engine for DataNodes."""

from __future__ import annotations

import os
import re
import shutil
import uuid

from src.common.hashing import sha256_bytes

_SAFE_CHUNK_RE = re.compile(r"^[A-Za-z0-9_.-]+$")


class InvalidChunkIdError(ValueError):
    """Raised when a chunk_id contains unsafe path characters."""


class ChecksumMismatchError(ValueError):
    """Raised when incoming chunk bytes do not match X-Chunk-Checksum."""

    def __init__(self, chunk_id: str, expected: str, actual: str) -> None:
        super().__init__(f"Checksum mismatch for {chunk_id}: expected {expected}, got {actual}")
        self.chunk_id = chunk_id
        self.expected = expected
        self.actual = actual


class ChunkStorage:
    """Manages persistent atomic chunk I/O and integrity checks on local disk."""

    def __init__(self, data_dir: str) -> None:
        self.data_dir = os.path.abspath(data_dir)
        self.chunks_dir = os.path.join(self.data_dir, "chunks")
        os.makedirs(self.chunks_dir, exist_ok=True)
        self._cleanup_temp_files()

    def _cleanup_temp_files(self) -> None:
        for entry in os.listdir(self.chunks_dir):
            if entry.endswith(".tmp"):
                try:
                    os.remove(os.path.join(self.chunks_dir, entry))
                except OSError:
                    pass

    def _chunk_path(self, chunk_id: str) -> str:
        if not chunk_id or chunk_id in (".", "..") or not _SAFE_CHUNK_RE.match(chunk_id):
            raise InvalidChunkIdError(f"Invalid chunk_id: {chunk_id!r}")
        return os.path.join(self.chunks_dir, f"{chunk_id}.bin")

    def write_chunk(
        self,
        chunk_id: str,
        data: bytes,
        *,
        expected_checksum: str | None = None,
    ) -> int:
        """Verify optional SHA-256 checksum and persist chunk atomically via temp file + fsync."""
        target_path = self._chunk_path(chunk_id)
        if expected_checksum:
            actual = sha256_bytes(data)
            if actual != expected_checksum:
                raise ChecksumMismatchError(chunk_id, expected_checksum, actual)

        tmp_path = os.path.join(self.chunks_dir, f".{chunk_id}.{uuid.uuid4().hex}.tmp")
        try:
            with open(tmp_path, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, target_path)
        except Exception:
            if os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
            raise
        return len(data)

    def read_chunk(self, chunk_id: str) -> bytes:
        path = self._chunk_path(chunk_id)
        if not os.path.exists(path):
            raise FileNotFoundError(f"Chunk {chunk_id} not found")
        with open(path, "rb") as f:
            return f.read()

    def delete_chunk(self, chunk_id: str) -> bool:
        path = self._chunk_path(chunk_id)
        if not os.path.exists(path):
            return False
        os.remove(path)
        return True

    def has_chunk(self, chunk_id: str) -> bool:
        return os.path.exists(self._chunk_path(chunk_id))

    def list_chunk_ids(self) -> list[str]:
        ids = [
            entry[:-4]
            for entry in os.listdir(self.chunks_dir)
            if entry.endswith(".bin") and os.path.isfile(os.path.join(self.chunks_dir, entry))
        ]
        ids.sort()
        return ids

    def chunk_count(self) -> int:
        return len(self.list_chunk_ids())

    def get_disk_stats(self) -> tuple[int, int, int]:
        usage = shutil.disk_usage(self.chunks_dir)
        return int(usage.total), int(usage.used), int(usage.free)

    def verify_chunks(self, expected: list[tuple[str, str]]) -> tuple[list[str], list[str], list[str]]:
        """Verify local chunks against expected (chunk_id, sha256) pairs."""
        healthy: list[str] = []
        corrupted: list[str] = []
        missing: list[str] = []
        for chunk_id, expected_sha in expected:
            try:
                data = self.read_chunk(chunk_id)
            except (FileNotFoundError, InvalidChunkIdError):
                missing.append(chunk_id)
                continue
            if sha256_bytes(data) == expected_sha:
                healthy.append(chunk_id)
            else:
                corrupted.append(chunk_id)
        return healthy, corrupted, missing
