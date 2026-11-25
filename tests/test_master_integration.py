"""End-to-end integration tests for Orang 1's Master Node using simulated HTTP DataNodes."""

from __future__ import annotations

import asyncio
import hashlib
import time

import httpx
from fastapi import FastAPI, HTTPException, Request, Response

from src.common.config import MasterConfig
from src.common.schemas import ReplicateChunkRequest, ReplicateChunkResponse
from src.master.app import create_app
from src.master.metadata_db import MetadataDB
from src.master.node_client import DataNodeClient


class SimulatedDataNode:
    """Minimal HTTP test double implementing the Orang 2 DataNode contract."""

    def __init__(self, node_id: str, host: str, port: int, cluster_transport: "ClusterRoutingTransport") -> None:
        self.node_id = node_id
        self.host = host
        self.port = port
        self.alive = True
        self.fail_writes = False
        self.chunks: dict[str, bytes] = {}
        self.cluster_transport = cluster_transport
        self.app = self._build_app()

    def _build_app(self) -> FastAPI:
        app = FastAPI()

        @app.put("/internal/chunks/{chunk_id}")
        async def store_chunk(chunk_id: str, request: Request) -> dict[str, object]:
            if self.fail_writes:
                raise HTTPException(status_code=500, detail="Simulated disk write error")
            data = await request.body()
            expected = request.headers.get("X-Chunk-Checksum", "")
            actual = hashlib.sha256(data).hexdigest()
            if expected and actual != expected:
                raise HTTPException(status_code=400, detail="Checksum mismatch")
            self.chunks[chunk_id] = data
            return {"ok": True, "bytes_written": len(data)}

        @app.get("/internal/chunks/{chunk_id}")
        async def get_chunk(chunk_id: str) -> Response:
            if chunk_id not in self.chunks:
                raise HTTPException(status_code=404, detail="Chunk not found")
            return Response(content=self.chunks[chunk_id], media_type="application/octet-stream")

        @app.delete("/internal/chunks/{chunk_id}")
        async def delete_chunk(chunk_id: str) -> dict[str, object]:
            existed = chunk_id in self.chunks
            self.chunks.pop(chunk_id, None)
            return {"ok": True, "deleted": existed}

        @app.post("/internal/replicate")
        async def replicate(req: ReplicateChunkRequest) -> ReplicateChunkResponse:
            t0 = time.perf_counter()
            if req.chunk_id not in self.chunks:
                return ReplicateChunkResponse(ok=False, error="Source chunk missing")
            data = self.chunks[req.chunk_id]
            if hashlib.sha256(data).hexdigest() != req.expected_checksum:
                return ReplicateChunkResponse(ok=False, error="Source chunk checksum mismatch")

            async with httpx.AsyncClient(transport=self.cluster_transport) as peer_client:
                resp = await peer_client.put(
                    f"http://{req.target_host}:{req.target_port}/internal/chunks/{req.chunk_id}",
                    content=data,
                    headers={
                        "Content-Type": "application/octet-stream",
                        "X-File-Id": req.file_id,
                        "X-Chunk-Index": str(req.chunk_index),
                        "X-Chunk-Checksum": req.expected_checksum,
                    },
                )
            if resp.status_code >= 300:
                return ReplicateChunkResponse(ok=False, error=f"Target rejected: HTTP {resp.status_code}")

            return ReplicateChunkResponse(
                ok=True,
                bytes_transferred=len(data),
                elapsed_ms=round((time.perf_counter() - t0) * 1000, 2),
            )

        return app


class ClusterRoutingTransport(httpx.AsyncBaseTransport):
    """Routes HTTP requests by target host:port to simulated DataNode ASGI apps."""

    def __init__(self) -> None:
        self.nodes: dict[tuple[str, int], SimulatedDataNode] = {}

    def register(self, node: SimulatedDataNode) -> None:
        self.nodes[(node.host, node.port)] = node

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        key = (request.url.host or "", request.url.port or 80)
        node = self.nodes.get(key)
        if node is None or not node.alive:
            raise httpx.ConnectError(f"Connection refused for {key[0]}:{key[1]}", request=request)
        asgi_transport = httpx.ASGITransport(app=node.app)
        return await asgi_transport.handle_async_request(request)


async def _setup_cluster(
    *,
    chunk_size: int = 128 * 1024,
    replication_factor: int = 2,
    heartbeat_timeout_sec: float = 0.25,
) -> tuple[FastAPI, MetadataDB, ClusterRoutingTransport, dict[str, SimulatedDataNode]]:
    transport = ClusterRoutingTransport()
    nodes: dict[str, SimulatedDataNode] = {}
    for i in range(1, 4):
        nid = f"datanode-{i}"
        dn = SimulatedDataNode(nid, nid, 8000 + i, transport)
        transport.register(dn)
        nodes[nid] = dn

    cfg = MasterConfig(
        data_dir=":memory:",
        chunk_size=chunk_size,
        replication_factor=replication_factor,
        heartbeat_interval_sec=0.1,
        heartbeat_timeout_sec=heartbeat_timeout_sec,
        enable_background_recovery=False,
    )
    db = MetadataDB(":memory:")
    client = DataNodeClient(client=httpx.AsyncClient(transport=transport))
    app = create_app(cfg, db=db, node_client=client)
    return app, db, transport, nodes


async def _register_all(master_client: httpx.AsyncClient, nodes: dict[str, SimulatedDataNode]) -> None:
    for dn in nodes.values():
        resp = await master_client.post(
            "/internal/register",
            json={
                "node_id": dn.node_id,
                "host": dn.host,
                "port": dn.port,
                "disk_total_bytes": 100_000_000,
                "disk_used_bytes": 0,
                "disk_free_bytes": 100_000_000,
                "existing_chunk_ids": list(dn.chunks.keys()),
            },
        )
        assert resp.status_code == 200


def test_upload_download_delete_and_metrics_end_to_end() -> None:
    asyncio.run(_test_upload_download_delete_and_metrics_end_to_end())


async def _test_upload_download_delete_and_metrics_end_to_end() -> None:
    app, db, _, nodes = await _setup_cluster(chunk_size=64 * 1024, replication_factor=2)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://master") as mc:
            await _register_all(mc, nodes)

            payload = b"DFS-X-PAYLOAD-" * 15000  # ~210 KB -> 4 chunks
            upload_resp = await mc.post(
                "/api/files/upload",
                files={"file": ("sample.bin", payload, "application/octet-stream")},
            )
            assert upload_resp.status_code == 200
            uploaded = upload_resp.json()["file"]
            file_id = uploaded["file_id"]
            assert uploaded["chunk_count"] == 4
            assert uploaded["health"] == "HEALTHY"
            assert sum(len(dn.chunks) for dn in nodes.values()) == 8  # 4 chunks * RF=2

            dl_resp = await mc.get(f"/api/files/{file_id}/download")
            assert dl_resp.status_code == 200
            assert dl_resp.content == payload
            assert dl_resp.headers["X-File-Checksum"] == hashlib.sha256(payload).hexdigest()

            metrics_resp = await mc.get("/metrics")
            assert metrics_resp.status_code == 200
            assert "dfsx_nodes_online 3" in metrics_resp.text
            assert "dfsx_under_replicated_chunks 0" in metrics_resp.text

            del_resp = await mc.delete(f"/api/files/{file_id}")
            assert del_resp.status_code == 200
            assert sum(len(dn.chunks) for dn in nodes.values()) == 0
    finally:
        await app.state.master_service.wait_background_tasks()
        await app.state.master_service.node_client.close()
        db.close()


def test_upload_rollback_on_datanode_write_failure() -> None:
    asyncio.run(_test_upload_rollback_on_datanode_write_failure())


async def _test_upload_rollback_on_datanode_write_failure() -> None:
    app, db, _, nodes = await _setup_cluster(chunk_size=64 * 1024, replication_factor=2)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://master") as mc:
            await _register_all(mc, nodes)
            nodes["datanode-2"].fail_writes = True

            payload = b"ROLLBACK-TEST-" * 12000  # 3 chunks -> hits all 3 nodes including datanode-2
            resp = await mc.post(
                "/api/files/upload",
                files={"file": ("fail.bin", payload, "application/octet-stream")},
            )
            assert resp.status_code == 502
            mc_list = (await mc.get("/api/files")).json()
            assert mc_list["total_files"] == 0
            # All partial chunks on datanode-1 and datanode-3 must be cleaned up
            assert sum(len(dn.chunks) for dn in nodes.values()) == 0
    finally:
        await app.state.master_service.wait_background_tasks()
        await app.state.master_service.node_client.close()
        db.close()


def test_fault_tolerance_and_automatic_re_replication() -> None:
    asyncio.run(_test_fault_tolerance_and_automatic_re_replication())


async def _test_fault_tolerance_and_automatic_re_replication() -> None:
    app, db, _, nodes = await _setup_cluster(
        chunk_size=64 * 1024,
        replication_factor=2,
        heartbeat_timeout_sec=0.2,
    )
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://master") as mc:
            await _register_all(mc, nodes)

            payload = b"FAULT-TOLERANCE-" * 10000  # ~160 KB -> 3 chunks
            up = (await mc.post("/api/files/upload", files={"file": ("critical.dat", payload, "application/octet-stream")})).json()
            file_id = up["file"]["file_id"]

            # Simulate datanode-2 dying
            nodes["datanode-2"].alive = False

            # Keep datanode-1 and datanode-3 heartbeats fresh, wait past datanode-2 timeout
            await mc.post("/internal/heartbeat", json={"node_id": "datanode-1", "chunk_count": len(nodes["datanode-1"].chunks)})
            await mc.post("/internal/heartbeat", json={"node_id": "datanode-3", "chunk_count": len(nodes["datanode-3"].chunks)})

            # Even BEFORE recovery completes, download must still succeed 100% via surviving replicas
            dl_before = await mc.get(f"/api/files/{file_id}/download")
            assert dl_before.status_code == 200
            assert dl_before.content == payload

            # Trigger deterministic recovery past timeout
            await asyncio.sleep(0.25)
            await mc.post("/internal/heartbeat", json={"node_id": "datanode-1", "chunk_count": len(nodes["datanode-1"].chunks)})
            await mc.post("/internal/heartbeat", json={"node_id": "datanode-3", "chunk_count": len(nodes["datanode-3"].chunks)})

            rec = (await mc.post("/api/cluster/recover")).json()
            assert rec["marked_offline_nodes"] == ["datanode-2"]
            assert rec["under_replicated_found"] > 0
            assert rec["replicated_success"] == rec["under_replicated_found"]
            assert rec["replicated_failed"] == 0

            # Every chunk must now have 2 HEALTHY ONLINE replicas across datanode-1 and datanode-3
            meta = (await mc.get(f"/api/files/{file_id}")).json()
            assert meta["health"] == "HEALTHY"
            for chunk in meta["chunks"]:
                healthy_online = [
                    r["node_id"]
                    for r in chunk["replicas"]
                    if r["replica_status"] == "HEALTHY" and r["node_status"] == "ONLINE"
                ]
                assert set(healthy_online) == {"datanode-1", "datanode-3"}

            # Verify events recorded NODE_OFFLINE and RECOVERY_COMPLETED
            events = (await mc.get("/api/cluster/events")).json()["events"]
            event_types = {e["event_type"] for e in events}
            assert "NODE_OFFLINE" in event_types
            assert "CHUNK_REPLICATED" in event_types
            assert "RECOVERY_COMPLETED" in event_types
    finally:
        await app.state.master_service.wait_background_tasks()
        await app.state.master_service.node_client.close()
        db.close()


def test_read_repair_fixes_corrupted_chunk_on_download() -> None:
    asyncio.run(_test_read_repair_fixes_corrupted_chunk_on_download())


async def _test_read_repair_fixes_corrupted_chunk_on_download() -> None:
    app, db, _, nodes = await _setup_cluster(chunk_size=64 * 1024, replication_factor=2)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://master") as mc:
            await _register_all(mc, nodes)
            payload = b"CONSISTENCY-CHECK-" * 5000  # ~90 KB -> 2 chunks
            up = (await mc.post("/api/files/upload", files={"file": ("verify.txt", payload, "text/plain")})).json()
            file_id = up["file"]["file_id"]

            # Corrupt chunk_0 on whichever node the scheduler tries FIRST on read
            chunk0_id = f"{file_id}_0"
            online_by_id = {n.node_id: n for n in db.list_nodes(online_only=True)}
            meta = db.get_file_metadata(file_id)
            assert meta is not None
            chunk0_replicas = [online_by_id[r.node_id] for r in meta.chunks[0].replicas]
            read_order = app.state.master_service.scheduler.select_read_order(chunk0_replicas, 0)
            assert len(read_order) == 2

            corrupted_node = nodes[read_order[0].node_id]
            good_bytes = corrupted_node.chunks[chunk0_id]
            corrupted_node.chunks[chunk0_id] = b"CORRUPTED!" + good_bytes[10:]

            # Download hits corrupted_node first -> detects SHA-256 mismatch -> falls back to replica 2
            # and triggers background read-repair onto corrupted_node
            dl = await mc.get(f"/api/files/{file_id}/download")
            assert dl.status_code == 200
            assert dl.content == payload

            await app.state.master_service.wait_background_tasks()
            assert corrupted_node.chunks[chunk0_id] == good_bytes

            events = (await mc.get("/api/cluster/events")).json()["events"]
            event_types = {e["event_type"] for e in events}
            assert "REPLICA_CORRUPT" in event_types
            assert "READ_REPAIR_COMPLETED" in event_types
    finally:
        await app.state.master_service.wait_background_tasks()
        await app.state.master_service.node_client.close()
        db.close()


def test_background_recovery_loop_and_rejoin_orphan_cleanup() -> None:
    asyncio.run(_test_background_recovery_loop_and_rejoin_orphan_cleanup())


async def _test_background_recovery_loop_and_rejoin_orphan_cleanup() -> None:
    transport = ClusterRoutingTransport()
    nodes: dict[str, SimulatedDataNode] = {}
    for i in range(1, 4):
        nid = f"datanode-{i}"
        dn = SimulatedDataNode(nid, nid, 8000 + i, transport)
        transport.register(dn)
        nodes[nid] = dn

    cfg = MasterConfig(
        data_dir=":memory:",
        chunk_size=64 * 1024,
        replication_factor=2,
        heartbeat_interval_sec=0.05,
        heartbeat_timeout_sec=0.15,
        recovery_interval_sec=0.05,
        enable_background_recovery=True,
    )
    db = MetadataDB(":memory:")
    client = DataNodeClient(client=httpx.AsyncClient(transport=transport))
    app = create_app(cfg, db=db, node_client=client)

    try:
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://master") as mc:
                await _register_all(mc, nodes)
                payload = b"AUTO-LOOP-" * 15000  # 3 chunks
                up = (await mc.post("/api/files/upload", files={"file": ("auto.bin", payload, "application/octet-stream")})).json()
                file_id = up["file"]["file_id"]

                # Stop datanode-3 and keep datanode-1 & datanode-2 heartbeats alive so background loop recovers automatically
                nodes["datanode-3"].alive = False
                dn3_old_chunks = list(nodes["datanode-3"].chunks.keys())

                recovered = False
                for _ in range(25):
                    await mc.post("/internal/heartbeat", json={"node_id": "datanode-1", "chunk_count": len(nodes["datanode-1"].chunks)})
                    await mc.post("/internal/heartbeat", json={"node_id": "datanode-2", "chunk_count": len(nodes["datanode-2"].chunks)})
                    status_json = (await mc.get("/api/cluster/status")).json()
                    if status_json["offline_nodes"] == 1 and status_json["under_replicated_chunks"] == 0:
                        recovered = True
                        break
                    await asyncio.sleep(0.05)

                assert recovered is True

                # Delete file while datanode-3 is still offline, then rejoin datanode-3 with stale chunks
                del_resp = await mc.delete(f"/api/files/{file_id}")
                assert del_resp.status_code == 200

                nodes["datanode-3"].alive = True
                rejoin_resp = await mc.post(
                    "/internal/register",
                    json={
                        "node_id": "datanode-3",
                        "host": "datanode-3",
                        "port": 8003,
                        "disk_total_bytes": 100_000_000,
                        "disk_used_bytes": 0,
                        "disk_free_bytes": 100_000_000,
                        "existing_chunk_ids": dn3_old_chunks,
                    },
                )
                assert rejoin_resp.status_code == 200
                orphans = rejoin_resp.json()["orphan_chunk_ids"]
                assert set(orphans) == set(dn3_old_chunks)
    finally:
        db.close()
