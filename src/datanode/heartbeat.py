"""DataNode registration, periodic heartbeat sender, and orphan cleanup worker."""

from __future__ import annotations

import asyncio
import logging
import time

import httpx
import psutil

from src.common.config import DataNodeConfig
from src.common.schemas import (
    HeartbeatRequest,
    HeartbeatResponse,
    NodeRegisterRequest,
    NodeRegisterResponse,
)
from src.datanode.storage import ChunkStorage

logger = logging.getLogger("dfsx.datanode.heartbeat")


class HeartbeatWorker:
    """Registers the DataNode with Master and sends periodic resource telemetry."""

    def __init__(
        self,
        config: DataNodeConfig,
        storage: ChunkStorage,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._config = config
        self._storage = storage
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(config.request_timeout_sec),
            trust_env=False,
        )
        self._registered = False
        self._interval_sec = config.heartbeat_interval_sec
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        # Prime psutil CPU and network I/O baselines
        psutil.cpu_percent(interval=None)
        self._last_net_io = psutil.net_io_counters()
        self._last_net_ts = time.monotonic()

    def _sample_network_io(self) -> tuple[int, int, float, float]:
        """Return (bytes_sent, bytes_recv, tx_kbps, rx_kbps) since the prior heartbeat."""
        net = psutil.net_io_counters()
        now = time.monotonic()
        if net is None:
            self._last_net_ts = now
            return 0, 0, 0.0, 0.0
        dt = max(0.05, now - self._last_net_ts)
        prev = self._last_net_io
        tx_kbps = 0.0
        rx_kbps = 0.0
        if prev is not None:
            tx_kbps = max(0.0, (net.bytes_sent - prev.bytes_sent) / 1024.0 / dt)
            rx_kbps = max(0.0, (net.bytes_recv - prev.bytes_recv) / 1024.0 / dt)
        self._last_net_io = net
        self._last_net_ts = now
        return int(net.bytes_sent), int(net.bytes_recv), round(tx_kbps, 2), round(rx_kbps, 2)

    def start(self) -> None:
        if self._task is not None:
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._loop(), name=f"heartbeat-{self._config.node_id}")

    async def stop(self) -> None:
        if self._task is not None:
            self._stop_event.set()
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        if self._owns_client:
            await self._client.aclose()

    async def close_client(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def register_once(self) -> bool:
        """Register (or rejoin) this DataNode with Master and prune returned orphans."""
        disk_total, disk_used, disk_free = self._storage.get_disk_stats()
        payload = NodeRegisterRequest(
            node_id=self._config.node_id,
            host=self._config.advertise_host,
            port=self._config.http_port,
            disk_total_bytes=disk_total,
            disk_used_bytes=disk_used,
            disk_free_bytes=disk_free,
            existing_chunk_ids=self._storage.list_chunk_ids(),
        )
        url = f"{self._config.master_url}/internal/register"
        try:
            resp = await self._client.post(url, json=payload.model_dump())
            resp.raise_for_status()
            parsed = NodeRegisterResponse.model_validate(resp.json())
        except Exception as exc:
            logger.warning("Failed to register %s with Master %s: %s", self._config.node_id, url, exc)
            self._registered = False
            return False

        self._registered = True
        if parsed.heartbeat_interval_sec > 0:
            self._interval_sec = parsed.heartbeat_interval_sec
        self._prune_orphans(parsed.orphan_chunk_ids)
        logger.info("Registered %s with Master (%s)", self._config.node_id, parsed.message)
        return True

    async def send_heartbeat_once(self) -> bool:
        """Send one heartbeat + telemetry snapshot; re-register automatically on 404."""
        if not self._registered:
            return await self.register_once()

        disk_total, disk_used, disk_free = self._storage.get_disk_stats()
        net_bytes_sent, net_bytes_recv, net_tx_kbps, net_rx_kbps = self._sample_network_io()
        payload = HeartbeatRequest(
            node_id=self._config.node_id,
            cpu_percent=float(psutil.cpu_percent(interval=None)),
            memory_percent=float(psutil.virtual_memory().percent),
            disk_total_bytes=disk_total,
            disk_used_bytes=disk_used,
            disk_free_bytes=disk_free,
            chunk_count=self._storage.chunk_count(),
            net_bytes_sent=net_bytes_sent,
            net_bytes_recv=net_bytes_recv,
            net_tx_kbps=net_tx_kbps,
            net_rx_kbps=net_rx_kbps,
            timestamp_ms=int(time.time() * 1000),
        )
        url = f"{self._config.master_url}/internal/heartbeat"
        try:
            resp = await self._client.post(url, json=payload.model_dump())
            if resp.status_code == 404:
                logger.info("Master returned 404 for %s heartbeat; re-registering", self._config.node_id)
                self._registered = False
                return await self.register_once()
            resp.raise_for_status()
            parsed = HeartbeatResponse.model_validate(resp.json())
        except Exception as exc:
            logger.warning("Heartbeat failed for %s: %s", self._config.node_id, exc)
            return False

        self._prune_orphans(parsed.orphan_chunk_ids)
        return True

    def _prune_orphans(self, orphan_chunk_ids: list[str]) -> None:
        for cid in orphan_chunk_ids:
            try:
                if self._storage.delete_chunk(cid):
                    logger.info("Pruned orphan chunk %s on %s", cid, self._config.node_id)
            except Exception as exc:
                logger.warning("Failed pruning orphan %s on %s: %s", cid, self._config.node_id, exc)

    async def _loop(self) -> None:
        while not self._stop_event.is_set():
            await self.send_heartbeat_once()
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._interval_sec)
            except asyncio.TimeoutError:
                continue
