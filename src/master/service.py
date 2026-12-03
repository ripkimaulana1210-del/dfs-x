"""Core Master Node orchestration service for parallel upload, download, delete, and cluster status."""

from __future__ import annotations

import asyncio
import time
import uuid

from fastapi import HTTPException, status

from src.common.config import MasterConfig
from src.common.hashing import sha256_bytes, split_bytes_into_chunks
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
from src.master.metadata_db import ChunkPlacementSpec, MetadataDB, NodeRecord
from src.master.node_client import ChunkCorruptedError, DataNodeClient, DataNodeClientError
from src.master.recovery import FaultRecoveryManager
from src.master.scheduler import PlacementScheduler


class MasterService:
    """Coordinates distributed file storage operations across registered DataNodes."""

    def __init__(
        self,
        config: MasterConfig,
        db: MetadataDB,
        scheduler: PlacementScheduler,
        node_client: DataNodeClient,
        recovery_manager: FaultRecoveryManager,
    ) -> None:
        self.config = config
        self.db = db
        self.scheduler = scheduler
        self.node_client = node_client
        self.recovery_manager = recovery_manager
        self._background_tasks: set[asyncio.Task[object]] = set()

    # ------------------------------------------------------------------
    # Node registration & heartbeat
    # ------------------------------------------------------------------

    def register_node(self, req: NodeRegisterRequest) -> NodeRegisterResponse:
        is_rejoin, orphan_ids = self.db.upsert_node_registration(req)
        action = "rejoined" if is_rejoin else "registered"
        return NodeRegisterResponse(
            ok=True,
            message=f"Node {req.node_id} {action} successfully",
            heartbeat_interval_sec=self.config.heartbeat_interval_sec,
            orphan_chunk_ids=orphan_ids,
        )

    def handle_heartbeat(self, req: HeartbeatRequest) -> HeartbeatResponse:
        found, orphan_ids = self.db.record_heartbeat(req)
        if not found:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Unknown node_id '{req.node_id}'. Call /internal/register first.",
            )
        return HeartbeatResponse(
            ok=True,
            server_time_ms=int(time.time() * 1000),
            orphan_chunk_ids=orphan_ids,
        )

    # ------------------------------------------------------------------
    # File operations (Upload, Download, List, Inspect, Delete)
    # ------------------------------------------------------------------

    async def upload_file(
        self,
        *,
        filename: str,
        content_type: str,
        data: bytes,
    ) -> UploadResponse:
        started = time.perf_counter()
        online_nodes = self.db.list_nodes(online_only=True)
        if not online_nodes:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="No ONLINE DataNodes available to store file",
            )

        file_id = uuid.uuid4().hex
        file_checksum = sha256_bytes(data)
        slices = split_bytes_into_chunks(data, self.config.chunk_size)
        effective_rf = min(self.config.replication_factor, len(online_nodes))

        stored_counts = self.db.get_chunk_counts_by_node()
        pending_counts: dict[str, int] = {}
        node_by_id = {n.node_id: n for n in online_nodes}

        placement_specs: list[ChunkPlacementSpec] = []
        write_tasks_meta: list[tuple[ChunkPlacementSpec, bytes, NodeRecord]] = []

        for sl in slices:
            chunk_id = f"{file_id}_{sl.chunk_index}"
            targets = self.scheduler.select_target_nodes(
                online_nodes=online_nodes,
                replication_factor=effective_rf,
                chunk_index=sl.chunk_index,
                pending_counts=pending_counts,
                stored_counts=stored_counts,
            )
            spec = ChunkPlacementSpec(
                chunk_id=chunk_id,
                chunk_index=sl.chunk_index,
                size_bytes=sl.size_bytes,
                checksum=sl.checksum,
                target_node_ids=[t.node_id for t in targets],
            )
            placement_specs.append(spec)
            for target in targets:
                write_tasks_meta.append((spec, sl.data, target))

        self.db.create_file_uploading(
            file_id=file_id,
            filename=filename,
            content_type=content_type or "application/octet-stream",
            total_size=len(data),
            file_checksum=file_checksum,
            chunk_size=self.config.chunk_size,
            replication_factor=self.config.replication_factor,
            chunks=placement_specs,
        )

        # Dispatch all chunk & replica writes in parallel
        sem = asyncio.Semaphore(16)

        async def _write_one(spec: ChunkPlacementSpec, payload: bytes, node: NodeRecord) -> None:
            async with sem:
                await self.node_client.store_chunk(
                    node,
                    chunk_id=spec.chunk_id,
                    file_id=file_id,
                    chunk_index=spec.chunk_index,
                    checksum=spec.checksum,
                    data=payload,
                )

        results = await asyncio.gather(
            *(_write_one(spec, payload, node_by_id[node.node_id]) for spec, payload, node in write_tasks_meta),
            return_exceptions=True,
        )
        errors = [r for r in results if isinstance(r, Exception)]

        if errors:
            # Atomic consistency rollback: clean all planned chunk targets and drop DB state
            await asyncio.gather(
                *(
                    self.node_client.delete_chunk(node.host, node.port, spec.chunk_id)
                    for spec, _, node in write_tasks_meta
                ),
                return_exceptions=True,
            )
            self.db.rollback_file(file_id, reason=str(errors[0]))
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=f"Upload aborted due to DataNode write failure: {errors[0]}",
            )

        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        self.db.commit_file(file_id, elapsed_ms=elapsed_ms)
        meta = self.db.get_file_metadata(file_id)
        assert meta is not None
        return UploadResponse(file=meta, elapsed_ms=elapsed_ms)

    async def download_file(self, file_id: str) -> tuple[FileMetadataResponse, bytes]:
        meta = self.db.get_file_metadata(file_id)
        if meta is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="File not found")

        online_by_id = {n.node_id: n for n in self.db.list_nodes(online_only=True)}
        sem = asyncio.Semaphore(16)

        async def _fetch_chunk(chunk_idx: int) -> bytes:
            chunk = meta.chunks[chunk_idx]
            healthy_nodes = [
                online_by_id[r.node_id]
                for r in chunk.replicas
                if r.replica_status == "HEALTHY" and r.node_id in online_by_id
            ]
            fallback_nodes = [
                online_by_id[r.node_id]
                for r in chunk.replicas
                if r.replica_status != "HEALTHY" and r.node_id in online_by_id
            ]
            ordered = self.scheduler.select_read_order(healthy_nodes, chunk.chunk_index) + fallback_nodes
            if not ordered:
                raise DataNodeClientError(f"No ONLINE replica available for chunk {chunk.chunk_id}")

            last_err: Exception | None = None
            for node in ordered:
                try:
                    async with sem:
                        return await self.node_client.retrieve_chunk(
                            node,
                            chunk_id=chunk.chunk_id,
                            expected_checksum=chunk.checksum,
                        )
                except ChunkCorruptedError as exc:
                    last_err = exc
                    self.db.mark_replica_corrupt(chunk.chunk_id, node.node_id)
                    self._schedule_background(
                        self.recovery_manager.repair_corrupted_replica(
                            chunk_id=chunk.chunk_id,
                            file_id=meta.file_id,
                            chunk_index=chunk.chunk_index,
                            expected_checksum=chunk.checksum,
                            bad_node_id=node.node_id,
                        )
                    )
                except DataNodeClientError as exc:
                    last_err = exc

            raise DataNodeClientError(
                f"All replicas failed for chunk {chunk.chunk_id}: {last_err}"
            )

        try:
            parts = await asyncio.gather(*(_fetch_chunk(i) for i in range(len(meta.chunks))))
        except DataNodeClientError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(exc),
            ) from exc

        assembled = b"".join(parts)
        if sha256_bytes(assembled) != meta.file_checksum:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Reassembled file checksum mismatch",
            )
        return meta, assembled

    def list_files(self) -> FileListResponse:
        files = self.db.list_files()
        return FileListResponse(files=files, total_files=len(files))

    def get_file(self, file_id: str) -> FileMetadataResponse:
        meta = self.db.get_file_metadata(file_id)
        if meta is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="File not found")
        return meta

    async def delete_file(self, file_id: str) -> DeleteFileResponse:
        found, cleanup_plan = self.db.delete_file(file_id)
        if not found:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="File not found")

        delete_coros = [
            self.node_client.delete_chunk(host, port, chunk_id)
            for chunk_id, targets in cleanup_plan
            for _, host, port in targets
        ]
        if delete_coros:
            await asyncio.gather(*delete_coros, return_exceptions=True)

        return DeleteFileResponse(ok=True, file_id=file_id, deleted_chunks=len(cleanup_plan))

    # ------------------------------------------------------------------
    # Cluster status, events, recovery, and metrics
    # ------------------------------------------------------------------

    def get_cluster_status(self) -> ClusterStatusResponse:
        stats = self.db.get_cluster_stats()
        return ClusterStatusResponse(
            master_status="HEALTHY",
            replication_factor=self.config.replication_factor,
            chunk_size=self.config.chunk_size,
            **stats,
        )

    def get_cluster_events(self, limit: int = 100) -> ClusterEventsResponse:
        return ClusterEventsResponse(events=self.db.list_events(limit=limit))

    async def trigger_recovery(self) -> RecoveryRunResponse:
        return await self.recovery_manager.run_once()

    async def verify_cluster_consistency(self) -> ClusterVerifyResponse:
        """Audit SHA-256 checksums across all ONLINE DataNodes and auto-heal discrepancies."""
        started = time.perf_counter()
        online_by_id = {n.node_id: n for n in self.db.list_nodes(online_only=True)}
        expected_map = self.db.get_expected_chunks_by_online_node()

        nodes_checked = 0
        chunks_verified = 0
        corrupted_found = 0
        missing_found = 0

        async def _audit_node(node: NodeRecord, expected: list[tuple[str, str]]) -> tuple[str, list[str], list[str], int]:
            resp = await self.node_client.verify_chunks(node, expected)
            return node.node_id, resp.corrupted_chunks, resp.missing_chunks, len(expected)

        coros = [
            _audit_node(online_by_id[nid], pairs)
            for nid, pairs in expected_map.items()
            if nid in online_by_id and pairs
        ]
        if coros:
            outcomes = await asyncio.gather(*coros, return_exceptions=True)
            for out in outcomes:
                if isinstance(out, Exception):
                    continue
                nid, corrupted, missing, count = out
                nodes_checked += 1
                chunks_verified += count
                for cid in corrupted:
                    self.db.mark_replica_corrupt(cid, nid)
                    corrupted_found += 1
                for cid in missing:
                    self.db.remove_missing_replica(cid, nid)
                    missing_found += 1

        recovered_replicas = 0
        if corrupted_found > 0 or missing_found > 0:
            rec = await self.recovery_manager.run_once()
            recovered_replicas = rec.replicated_success

        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        self.db.record_event(
            event_type="CONSISTENCY_AUDIT_COMPLETED",
            detail=(
                f"Verified {chunks_verified} replicas on {nodes_checked} nodes: "
                f"corrupt={corrupted_found}, missing={missing_found}, healed={recovered_replicas}"
            ),
            duration_ms=elapsed_ms,
        )
        return ClusterVerifyResponse(
            nodes_checked=nodes_checked,
            chunks_verified=chunks_verified,
            corrupted_found=corrupted_found,
            missing_found=missing_found,
            recovered_replicas=recovered_replicas,
            elapsed_ms=elapsed_ms,
        )

    def render_prometheus_metrics(self) -> str:
        status_resp = self.get_cluster_status()
        lines = [
            "# HELP dfsx_nodes_total Total registered DataNodes",
            "# TYPE dfsx_nodes_total gauge",
            f"dfsx_nodes_total {status_resp.total_nodes}",
            "# HELP dfsx_nodes_online Number of ONLINE DataNodes",
            "# TYPE dfsx_nodes_online gauge",
            f"dfsx_nodes_online {status_resp.online_nodes}",
            "# HELP dfsx_files_total Total committed files",
            "# TYPE dfsx_files_total gauge",
            f"dfsx_files_total {status_resp.total_files}",
            "# HELP dfsx_chunks_total Total committed chunks",
            "# TYPE dfsx_chunks_total gauge",
            f"dfsx_chunks_total {status_resp.total_chunks}",
            "# HELP dfsx_under_replicated_chunks Chunks currently below target replication factor",
            "# TYPE dfsx_under_replicated_chunks gauge",
            f"dfsx_under_replicated_chunks {status_resp.under_replicated_chunks}",
            "# HELP dfsx_storage_free_bytes Free storage bytes across ONLINE nodes",
            "# TYPE dfsx_storage_free_bytes gauge",
            f"dfsx_storage_free_bytes {status_resp.free_storage_bytes}",
        ]
        for node in status_resp.nodes:
            online_val = 1 if node.status == "ONLINE" else 0
            lines.append(f'dfsx_node_online{{node_id="{node.node_id}"}} {online_val}')
            lines.append(f'dfsx_node_cpu_percent{{node_id="{node.node_id}"}} {node.cpu_percent}')
            lines.append(f'dfsx_node_memory_percent{{node_id="{node.node_id}"}} {node.memory_percent}')
            lines.append(f'dfsx_node_chunks{{node_id="{node.node_id}"}} {node.chunk_count}')
            lines.append(f'dfsx_node_net_tx_bytes_total{{node_id="{node.node_id}"}} {node.net_bytes_sent}')
            lines.append(f'dfsx_node_net_rx_bytes_total{{node_id="{node.node_id}"}} {node.net_bytes_recv}')
            lines.append(f'dfsx_node_net_tx_kbps{{node_id="{node.node_id}"}} {node.net_tx_kbps}')
            lines.append(f'dfsx_node_net_rx_kbps{{node_id="{node.node_id}"}} {node.net_rx_kbps}')
        return "\n".join(lines) + "\n"

    async def wait_background_tasks(self) -> None:
        if self._background_tasks:
            await asyncio.gather(*list(self._background_tasks), return_exceptions=True)

    def _schedule_background(self, coro: object) -> None:
        task = asyncio.create_task(coro)  # type: ignore[arg-type]
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
