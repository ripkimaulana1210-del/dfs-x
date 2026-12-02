"""FastAPI application factory for a DFS-X Data Node."""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from typing import AsyncIterator

import httpx
from fastapi import FastAPI, HTTPException, Request, Response, status

from src.common.config import DataNodeConfig
from src.common.hashing import sha256_bytes
from src.common.schemas import (
    ReplicateChunkRequest,
    ReplicateChunkResponse,
    VerifyChunksRequest,
    VerifyChunksResponse,
)
from src.datanode.heartbeat import HeartbeatWorker
from src.datanode.storage import ChecksumMismatchError, ChunkStorage, InvalidChunkIdError


def create_app(
    config: DataNodeConfig | None = None,
    *,
    storage: ChunkStorage | None = None,
    master_client: httpx.AsyncClient | None = None,
    peer_client: httpx.AsyncClient | None = None,
) -> FastAPI:
    cfg = config or DataNodeConfig.from_env()
    chunk_storage = storage or ChunkStorage(cfg.data_dir)
    owns_peer_client = peer_client is None
    p_client = peer_client or httpx.AsyncClient(
        timeout=httpx.Timeout(cfg.request_timeout_sec),
        limits=httpx.Limits(max_connections=64, max_keepalive_connections=20),
        trust_env=False,
    )
    hb_worker = HeartbeatWorker(cfg, chunk_storage, client=master_client)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if cfg.enable_heartbeat:
            await hb_worker.register_once()
            hb_worker.start()
        try:
            yield
        finally:
            await hb_worker.stop()
            if owns_peer_client:
                await p_client.aclose()

    app = FastAPI(
        title=f"DFS-X DataNode ({cfg.node_id})",
        description="Worker storage node handling atomic chunk storage, retrieval, and peer replication.",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.config = cfg
    app.state.storage = chunk_storage
    app.state.heartbeat_worker = hb_worker
    app.state.peer_client = p_client

    @app.get("/health")
    async def health() -> dict[str, object]:
        return {
            "status": "ok",
            "role": "datanode",
            "node_id": cfg.node_id,
            "chunk_count": chunk_storage.chunk_count(),
        }

    @app.put("/internal/chunks/{chunk_id}")
    async def store_chunk(chunk_id: str, request: Request) -> dict[str, object]:
        data = await request.body()
        expected_checksum = request.headers.get("X-Chunk-Checksum")
        try:
            written = await asyncio.to_thread(
                chunk_storage.write_chunk, chunk_id, data, expected_checksum=expected_checksum
            )
        except InvalidChunkIdError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        except ChecksumMismatchError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        return {"ok": True, "chunk_id": chunk_id, "bytes_written": written}

    @app.get("/internal/chunks/{chunk_id}")
    async def retrieve_chunk(chunk_id: str) -> Response:
        try:
            data = await asyncio.to_thread(chunk_storage.read_chunk, chunk_id)
        except InvalidChunkIdError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        except FileNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
        return Response(
            content=data,
            media_type="application/octet-stream",
            headers={"X-Chunk-Checksum": sha256_bytes(data)},
        )

    @app.delete("/internal/chunks/{chunk_id}")
    async def delete_chunk(chunk_id: str) -> dict[str, object]:
        try:
            deleted = await asyncio.to_thread(chunk_storage.delete_chunk, chunk_id)
        except InvalidChunkIdError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        return {"ok": True, "deleted": deleted}

    @app.post("/internal/verify", response_model=VerifyChunksResponse)
    async def verify_chunks(req: VerifyChunksRequest) -> VerifyChunksResponse:
        pairs = [(item.chunk_id, item.checksum) for item in req.expected]
        healthy, corrupted, missing = await asyncio.to_thread(chunk_storage.verify_chunks, pairs)
        return VerifyChunksResponse(
            healthy_chunks=healthy,
            corrupted_chunks=corrupted,
            missing_chunks=missing,
        )

    @app.post("/internal/replicate", response_model=ReplicateChunkResponse)
    async def replicate_chunk(req: ReplicateChunkRequest) -> ReplicateChunkResponse:
        started = time.perf_counter()
        try:
            data = await asyncio.to_thread(chunk_storage.read_chunk, req.chunk_id)
        except (InvalidChunkIdError, FileNotFoundError) as exc:
            return ReplicateChunkResponse(ok=False, error=str(exc))

        actual_checksum = sha256_bytes(data)
        if actual_checksum != req.expected_checksum:
            return ReplicateChunkResponse(
                ok=False,
                error=f"Source chunk checksum mismatch: expected {req.expected_checksum}, got {actual_checksum}",
            )

        target_url = f"http://{req.target_host}:{req.target_port}/internal/chunks/{req.chunk_id}"
        headers = {
            "Content-Type": "application/octet-stream",
            "X-File-Id": req.file_id,
            "X-Chunk-Index": str(req.chunk_index),
            "X-Chunk-Checksum": req.expected_checksum,
        }
        try:
            resp = await p_client.put(target_url, content=data, headers=headers)
        except httpx.HTTPError as exc:
            return ReplicateChunkResponse(
                ok=False,
                error=f"Failed transferring chunk to {req.target_node_id} ({target_url}): {exc}",
            )

        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        if resp.status_code >= 300:
            return ReplicateChunkResponse(
                ok=False,
                error=f"Target {req.target_node_id} rejected chunk: HTTP {resp.status_code} {resp.text}",
                elapsed_ms=elapsed_ms,
            )

        return ReplicateChunkResponse(
            ok=True,
            bytes_transferred=len(data),
            elapsed_ms=elapsed_ms,
        )

    return app
