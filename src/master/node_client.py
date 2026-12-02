"""Async HTTP client for Master -> DataNode chunk and replication operations."""

from __future__ import annotations

import httpx

from src.common.hashing import sha256_bytes
from src.common.schemas import (
    ChunkChecksumSpec,
    ReplicateChunkRequest,
    ReplicateChunkResponse,
    VerifyChunksRequest,
    VerifyChunksResponse,
)
from src.master.metadata_db import NodeRecord


class DataNodeClientError(RuntimeError):
    """Raised when communication with a DataNode fails."""


class ChunkCorruptedError(DataNodeClientError):
    """Raised when a retrieved chunk fails SHA-256 verification."""

    def __init__(self, node_id: str, chunk_id: str, expected: str, actual: str) -> None:
        super().__init__(
            f"Chunk {chunk_id} on {node_id} corrupted: expected {expected}, got {actual}"
        )
        self.node_id = node_id
        self.chunk_id = chunk_id
        self.expected = expected
        self.actual = actual


class DataNodeClient:
    """Pooled async HTTP client targeting DataNode internal endpoints."""

    def __init__(
        self,
        timeout_sec: float = 15.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_sec),
            limits=httpx.Limits(max_connections=128, max_keepalive_connections=40),
            trust_env=False,
        )

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    @staticmethod
    def _base_url(host: str, port: int) -> str:
        return f"http://{host}:{port}"

    async def store_chunk(
        self,
        node: NodeRecord,
        *,
        chunk_id: str,
        file_id: str,
        chunk_index: int,
        checksum: str,
        data: bytes,
    ) -> None:
        url = f"{self._base_url(node.host, node.port)}/internal/chunks/{chunk_id}"
        headers = {
            "Content-Type": "application/octet-stream",
            "X-File-Id": file_id,
            "X-Chunk-Index": str(chunk_index),
            "X-Chunk-Checksum": checksum,
        }
        try:
            resp = await self._client.put(url, content=data, headers=headers)
        except httpx.HTTPError as exc:
            raise DataNodeClientError(
                f"Failed to store chunk {chunk_id} on {node.node_id}: {exc}"
            ) from exc

        if resp.status_code >= 300:
            raise DataNodeClientError(
                f"DataNode {node.node_id} rejected chunk {chunk_id}: HTTP {resp.status_code} {resp.text}"
            )

    async def retrieve_chunk(
        self,
        node: NodeRecord,
        *,
        chunk_id: str,
        expected_checksum: str,
    ) -> bytes:
        url = f"{self._base_url(node.host, node.port)}/internal/chunks/{chunk_id}"
        try:
            resp = await self._client.get(url)
        except httpx.HTTPError as exc:
            raise DataNodeClientError(
                f"Failed to retrieve chunk {chunk_id} from {node.node_id}: {exc}"
            ) from exc

        if resp.status_code >= 300:
            raise DataNodeClientError(
                f"DataNode {node.node_id} failed GET chunk {chunk_id}: HTTP {resp.status_code}"
            )

        data = resp.content
        actual_checksum = sha256_bytes(data)
        if actual_checksum != expected_checksum:
            raise ChunkCorruptedError(
                node_id=node.node_id,
                chunk_id=chunk_id,
                expected=expected_checksum,
                actual=actual_checksum,
            )
        return data

    async def replicate_chunk(
        self,
        *,
        source_node: NodeRecord,
        target_node: NodeRecord,
        chunk_id: str,
        file_id: str,
        chunk_index: int,
        expected_checksum: str,
    ) -> ReplicateChunkResponse:
        url = f"{self._base_url(source_node.host, source_node.port)}/internal/replicate"
        payload = ReplicateChunkRequest(
            chunk_id=chunk_id,
            file_id=file_id,
            chunk_index=chunk_index,
            expected_checksum=expected_checksum,
            target_node_id=target_node.node_id,
            target_host=target_node.host,
            target_port=target_node.port,
        )
        try:
            resp = await self._client.post(url, json=payload.model_dump())
        except httpx.HTTPError as exc:
            raise DataNodeClientError(
                f"Failed replicate RPC {chunk_id} ({source_node.node_id} -> {target_node.node_id}): {exc}"
            ) from exc

        if resp.status_code >= 300:
            raise DataNodeClientError(
                f"DataNode {source_node.node_id} failed replicate {chunk_id}: HTTP {resp.status_code} {resp.text}"
            )

        result = ReplicateChunkResponse.model_validate(resp.json())
        if not result.ok:
            raise DataNodeClientError(result.error or "Replication returned ok=False")
        return result

    async def delete_chunk(self, host: str, port: int, chunk_id: str) -> bool:
        url = f"{self._base_url(host, port)}/internal/chunks/{chunk_id}"
        try:
            resp = await self._client.delete(url)
            return resp.status_code in (200, 204, 404)
        except httpx.HTTPError:
            return False

    async def verify_chunks(
        self,
        node: NodeRecord,
        expected: list[tuple[str, str]],
    ) -> VerifyChunksResponse:
        url = f"{self._base_url(node.host, node.port)}/internal/verify"
        payload = VerifyChunksRequest(
            expected=[ChunkChecksumSpec(chunk_id=cid, checksum=sha) for cid, sha in expected]
        )
        try:
            resp = await self._client.post(url, json=payload.model_dump())
        except httpx.HTTPError as exc:
            raise DataNodeClientError(f"Failed verify RPC on {node.node_id}: {exc}") from exc

        if resp.status_code >= 300:
            raise DataNodeClientError(
                f"DataNode {node.node_id} failed /internal/verify: HTTP {resp.status_code}"
            )
        return VerifyChunksResponse.model_validate(resp.json())
