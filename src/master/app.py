"""FastAPI application factory for the DFS-X Master / Coordinator Node."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator

from fastapi import FastAPI, File, HTTPException, Query, UploadFile, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, PlainTextResponse, Response
from fastapi.staticfiles import StaticFiles

from src.common.config import MasterConfig
from src.common.schemas import (
    ClusterEventsResponse,
    ClusterStatusResponse,
    ClusterVerifyResponse,
    DeleteFileResponse,
    FileListResponse,
    FileMetadataResponse,
    HeartbeatRequest,
    HeartbeatResponse,
    NodeRegisterRequest,
    NodeRegisterResponse,
    RecoveryRunResponse,
    UploadResponse,
)
from src.master.metadata_db import MetadataDB
from src.master.node_client import DataNodeClient
from src.master.recovery import FaultRecoveryManager
from src.master.scheduler import PlacementScheduler
from src.master.service import MasterService


def create_app(
    config: MasterConfig | None = None,
    *,
    db: MetadataDB | None = None,
    node_client: DataNodeClient | None = None,
) -> FastAPI:
    cfg = config or MasterConfig()
    metadata_db = db or MetadataDB(cfg.db_path)
    scheduler = PlacementScheduler()
    client = node_client or DataNodeClient(timeout_sec=cfg.request_timeout_sec)
    recovery = FaultRecoveryManager(
        config=cfg,
        db=metadata_db,
        scheduler=scheduler,
        node_client=client,
    )
    service = MasterService(
        config=cfg,
        db=metadata_db,
        scheduler=scheduler,
        node_client=client,
        recovery_manager=recovery,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if cfg.enable_background_recovery:
            recovery.start()
        try:
            yield
        finally:
            await recovery.stop()
            await service.wait_background_tasks()
            await client.close()
            if db is None:
                metadata_db.close()

    app = FastAPI(
        title="DFS-X Master Coordinator Node",
        description="Distributed File Storage Coordinator with Partitioning, Replication, and Fault Recovery.",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.master_service = service
    app.state.metadata_db = metadata_db
    app.state.recovery_manager = recovery

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "role": "master"}

    # ------------------------------------------------------------------
    # Internal DataNode Coordination Endpoints (for Orang 2)
    # ------------------------------------------------------------------

    @app.post("/internal/register", response_model=NodeRegisterResponse)
    async def register_node(req: NodeRegisterRequest) -> NodeRegisterResponse:
        return service.register_node(req)

    @app.post("/internal/heartbeat", response_model=HeartbeatResponse)
    async def heartbeat(req: HeartbeatRequest) -> HeartbeatResponse:
        return service.handle_heartbeat(req)

    # ------------------------------------------------------------------
    # Public Client / Web UI / Benchmark Endpoints (for Orang 3)
    # ------------------------------------------------------------------

    @app.post("/api/files/upload", response_model=UploadResponse)
    async def upload_file(file: UploadFile = File(...)) -> UploadResponse:
        content = await file.read()
        return await service.upload_file(
            filename=file.filename or "unnamed.bin",
            content_type=file.content_type or "application/octet-stream",
            data=content,
        )

    @app.get("/api/files", response_model=FileListResponse)
    async def list_files() -> FileListResponse:
        return service.list_files()

    @app.get("/api/files/{file_id}", response_model=FileMetadataResponse)
    async def get_file(file_id: str) -> FileMetadataResponse:
        return service.get_file(file_id)

    @app.get("/api/files/{file_id}/download")
    async def download_file(file_id: str) -> Response:
        meta, payload = await service.download_file(file_id)
        return Response(
            content=payload,
            media_type=meta.content_type,
            headers={
                "Content-Disposition": f'attachment; filename="{meta.filename}"',
                "X-File-Checksum": meta.file_checksum,
            },
        )

    @app.delete("/api/files/{file_id}", response_model=DeleteFileResponse)
    async def delete_file(file_id: str) -> DeleteFileResponse:
        return await service.delete_file(file_id)

    @app.get("/api/cluster/status", response_model=ClusterStatusResponse)
    async def cluster_status() -> ClusterStatusResponse:
        return service.get_cluster_status()

    @app.get("/api/cluster/events", response_model=ClusterEventsResponse)
    async def cluster_events(limit: int = Query(100, ge=1, le=1000)) -> ClusterEventsResponse:
        return service.get_cluster_events(limit=limit)

    @app.post("/api/cluster/recover", response_model=RecoveryRunResponse)
    async def trigger_recovery() -> RecoveryRunResponse:
        return await service.trigger_recovery()

    @app.post("/api/cluster/verify", response_model=ClusterVerifyResponse)
    async def verify_cluster() -> ClusterVerifyResponse:
        return await service.verify_cluster_consistency()

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics() -> PlainTextResponse:
        return PlainTextResponse(service.render_prometheus_metrics(), media_type="text/plain")

    bench_dir = Path(__file__).resolve().parent.parent.parent / "benchmarks" / "results"

    @app.get("/api/benchmarks/latest")
    async def latest_benchmarks() -> dict[str, object]:
        bench_file = bench_dir / "latest.json"
        if not bench_file.is_file():
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="No benchmark results available yet.",
            )
        return json.loads(bench_file.read_text(encoding="utf-8"))

    if bench_dir.is_dir():
        app.mount("/benchmarks-img", StaticFiles(directory=str(bench_dir)), name="benchmarks_img")

    web_dir = Path(__file__).resolve().parent.parent / "web"
    if web_dir.is_dir():
        app.mount("/static", StaticFiles(directory=str(web_dir)), name="static")

        @app.get("/", include_in_schema=False)
        async def web_index() -> FileResponse:
            return FileResponse(web_dir / "index.html")

    return app
