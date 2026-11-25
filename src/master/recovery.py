"""Background fault detector, automatic chunk re-replication, and read-repair manager."""

from __future__ import annotations

import asyncio
import logging
import time

from src.common.config import MasterConfig
from src.common.schemas import RecoveryRunResponse
from src.master.metadata_db import MetadataDB
from src.master.node_client import DataNodeClient, DataNodeClientError
from src.master.scheduler import PlacementScheduler, ReplicationTask

logger = logging.getLogger("dfsx.master.recovery")


class FaultRecoveryManager:
    """Monitors node heartbeats and restores under-replicated chunks automatically."""

    def __init__(
        self,
        config: MasterConfig,
        db: MetadataDB,
        scheduler: PlacementScheduler,
        node_client: DataNodeClient,
    ) -> None:
        self._config = config
        self._db = db
        self._scheduler = scheduler
        self._node_client = node_client
        self._cycle_lock = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self._bg_task: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._bg_task is not None:
            return
        self._stop_event.clear()
        self._bg_task = asyncio.create_task(self._loop(), name="dfsx-recovery-loop")

    async def stop(self) -> None:
        if self._bg_task is None:
            return
        self._stop_event.set()
        self._bg_task.cancel()
        try:
            await self._bg_task
        except asyncio.CancelledError:
            pass
        self._bg_task = None

    async def _loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.run_once()
            except Exception as exc:  # pragma: no cover - defensive guard for background loop
                logger.exception("Recovery loop iteration failed: %s", exc)
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self._config.recovery_interval_sec,
                )
            except asyncio.TimeoutError:
                continue

    async def run_once(self, now: float | None = None) -> RecoveryRunResponse:
        """Execute one deterministic failure-detection and re-replication pass."""
        async with self._cycle_lock:
            started = time.perf_counter()
            marked_offline = self._db.mark_stale_nodes_offline(
                self._config.heartbeat_timeout_sec,
                now=now,
            )

            under_replicated = self._db.get_under_replicated_chunks()
            online_nodes = self._db.list_nodes(online_only=True)
            stored_counts = self._db.get_chunk_counts_by_node()

            tasks = self._scheduler.build_recovery_plan(
                under_replicated=under_replicated,
                online_nodes=online_nodes,
                stored_counts=stored_counts,
                max_tasks=max(32, self._config.max_recovery_concurrency * 4),
            )

            success_count = 0
            failed_count = 0
            if tasks:
                sem = asyncio.Semaphore(self._config.max_recovery_concurrency)

                async def _exec(task: ReplicationTask) -> bool:
                    async with sem:
                        return await self._execute_replication_task(task)

                outcomes = await asyncio.gather(*(_exec(t) for t in tasks))
                success_count = sum(1 for ok in outcomes if ok)
                failed_count = len(outcomes) - success_count

            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            if tasks:
                self._db.record_event(
                    event_type="RECOVERY_COMPLETED",
                    detail=(
                        f"Recovery cycle finished: {success_count}/{len(tasks)} chunks replicated "
                        f"(failed={failed_count})"
                    ),
                    duration_ms=elapsed_ms,
                )

            return RecoveryRunResponse(
                marked_offline_nodes=marked_offline,
                under_replicated_found=len(under_replicated),
                replicated_success=success_count,
                replicated_failed=failed_count,
                elapsed_ms=elapsed_ms,
            )

    async def _execute_replication_task(self, task: ReplicationTask) -> bool:
        try:
            resp = await self._node_client.replicate_chunk(
                source_node=task.source_node,
                target_node=task.target_node,
                chunk_id=task.chunk_id,
                file_id=task.file_id,
                chunk_index=task.chunk_index,
                expected_checksum=task.checksum,
            )
            self._db.upsert_healthy_replica(task.chunk_id, task.target_node.node_id)
            self._db.record_event(
                event_type="CHUNK_REPLICATED",
                node_id=task.target_node.node_id,
                file_id=task.file_id,
                chunk_id=task.chunk_id,
                detail=(
                    f"Replicated chunk {task.chunk_index} from {task.source_node.node_id} "
                    f"to {task.target_node.node_id} ({resp.bytes_transferred} bytes)"
                ),
                duration_ms=resp.elapsed_ms,
            )
            return True
        except DataNodeClientError as exc:
            err_msg = str(exc)
            if "checksum" in err_msg.lower() or "corrupt" in err_msg.lower():
                self._db.mark_replica_corrupt(task.chunk_id, task.source_node.node_id)
            self._db.record_event(
                event_type="RECOVERY_FAILED",
                node_id=task.target_node.node_id,
                file_id=task.file_id,
                chunk_id=task.chunk_id,
                detail=f"Failed replicating from {task.source_node.node_id} to {task.target_node.node_id}: {err_msg}",
            )
            return False

    async def repair_corrupted_replica(
        self,
        *,
        chunk_id: str,
        file_id: str,
        chunk_index: int,
        expected_checksum: str,
        bad_node_id: str,
    ) -> bool:
        """Read-repair: copy a verified chunk from a healthy replica back onto bad_node_id."""
        bad_node = self._db.get_node(bad_node_id)
        if bad_node is None or bad_node.status != "ONLINE":
            return False

        meta = self._db.get_file_metadata(file_id)
        if meta is None:
            return False

        target_chunk = next((c for c in meta.chunks if c.chunk_id == chunk_id), None)
        if target_chunk is None:
            return False

        online_by_id = {n.node_id: n for n in self._db.list_nodes(online_only=True)}
        healthy_sources = [
            online_by_id[r.node_id]
            for r in target_chunk.replicas
            if r.node_id != bad_node_id
            and r.replica_status == "HEALTHY"
            and r.node_id in online_by_id
        ]
        if not healthy_sources:
            return False

        source_node = healthy_sources[0]
        try:
            resp = await self._node_client.replicate_chunk(
                source_node=source_node,
                target_node=bad_node,
                chunk_id=chunk_id,
                file_id=file_id,
                chunk_index=chunk_index,
                expected_checksum=expected_checksum,
            )
            self._db.upsert_healthy_replica(chunk_id, bad_node_id)
            self._db.record_event(
                event_type="READ_REPAIR_COMPLETED",
                node_id=bad_node_id,
                file_id=file_id,
                chunk_id=chunk_id,
                detail=f"Read-repair restored chunk {chunk_index} on {bad_node_id} from {source_node.node_id}",
                duration_ms=resp.elapsed_ms,
            )
            return True
        except DataNodeClientError as exc:
            logger.warning("Read-repair failed for %s on %s: %s", chunk_id, bad_node_id, exc)
            return False
