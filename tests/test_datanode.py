"""Unit and full-stack integration tests for Orang 2 (DataNode, Heartbeat, and Peer Replication)."""

from __future__ import annotations

import asyncio
import socket
import time
from pathlib import Path

import httpx
import pytest
import uvicorn

from src.common.config import DataNodeConfig, MasterConfig
from src.common.hashing import sha256_bytes
from src.datanode.app import create_app as create_datanode_app
from src.datanode.storage import ChecksumMismatchError, ChunkStorage, InvalidChunkIdError
from src.master.app import create_app as create_master_app
from src.master.metadata_db import MetadataDB
from src.master.node_client import DataNodeClient


# ---------------------------------------------------------------------------
# Unit tests: ChunkStorage and DataNodeConfig
# ---------------------------------------------------------------------------

def test_chunk_storage_atomic_io_checksum_and_cleanup(tmp_path: Path) -> None:
    storage = ChunkStorage(str(tmp_path / "dn1"))

    # Simulate stale temp file left behind before startup
    stale_tmp = Path(storage.chunks_dir) / ".stale.123.tmp"
    stale_tmp.write_bytes(b"incomplete")
    storage2 = ChunkStorage(str(tmp_path / "dn1"))
    assert not stale_tmp.exists()

    payload = b"hello-dfsx-chunk"
    digest = sha256_bytes(payload)
    written = storage2.write_chunk("fileA_0", payload, expected_checksum=digest)
    assert written == len(payload)
    assert storage2.list_chunk_ids() == ["fileA_0"]
    assert storage2.read_chunk("fileA_0") == payload

    with pytest.raises(ChecksumMismatchError):
        storage2.write_chunk("fileA_1", b"corrupt", expected_checksum=digest)
    assert not storage2.has_chunk("fileA_1")

    with pytest.raises(InvalidChunkIdError):
        storage2.write_chunk("../escape", b"bad")

    assert storage2.delete_chunk("fileA_0") is True
    assert storage2.delete_chunk("fileA_0") is False
    total, used, free = storage2.get_disk_stats()
    assert total > 0 and free >= 0 and used >= 0


def test_datanode_config_auto_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFSX_NODE_ID", "auto")
    monkeypatch.setenv("DFSX_ADVERTISE_HOST", "auto")
    monkeypatch.delenv("DFSX_DATA_DIR", raising=False)
    cfg = DataNodeConfig.from_env()
    hostname = socket.gethostname()
    assert cfg.node_id == f"datanode-{hostname}"
    assert cfg.advertise_host == hostname
    assert cfg.data_dir == f"./data/datanode-{hostname}"


# ---------------------------------------------------------------------------
# Integration: Real Master FastAPI + 3 Real DataNode FastAPI apps
# ---------------------------------------------------------------------------

class MultiServiceTransport(httpx.AsyncBaseTransport):
    """Routes HTTP calls by host:port between real Master and real DataNode ASGI apps."""

    def __init__(self) -> None:
        self.routes: dict[tuple[str, int], object] = {}
        self.offline: set[tuple[str, int]] = set()

    def register(self, host: str, port: int, app: object) -> None:
        self.routes[(host, port)] = app

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        key = (request.url.host or "", request.url.port or 80)
        if key in self.offline or key not in self.routes:
            raise httpx.ConnectError(f"Unreachable {key}", request=request)
        transport = httpx.ASGITransport(app=self.routes[key])  # type: ignore[arg-type]
        return await transport.handle_async_request(request)


def test_real_master_and_three_real_datanodes_failover_and_rejoin(tmp_path: Path) -> None:
    asyncio.run(_test_real_master_and_three_real_datanodes_failover_and_rejoin(tmp_path))


async def _test_real_master_and_three_real_datanodes_failover_and_rejoin(tmp_path: Path) -> None:
    transport = MultiServiceTransport()

    master_cfg = MasterConfig(
        data_dir=str(tmp_path / "master"),
        chunk_size=64 * 1024,
        replication_factor=2,
        heartbeat_interval_sec=0.05,
        heartbeat_timeout_sec=0.20,
        recovery_interval_sec=0.05,
        enable_background_recovery=True,
    )
    master_db = MetadataDB(master_cfg.db_path)
    master_app = create_master_app(
        master_cfg,
        db=master_db,
        node_client=DataNodeClient(client=httpx.AsyncClient(transport=transport)),
    )
    transport.register("master", 8000, master_app)

    datanode_apps = {}
    for i in range(1, 4):
        nid = f"datanode-{i}"
        dn_cfg = DataNodeConfig(
            node_id=nid,
            advertise_host=nid,
            http_host="0.0.0.0",
            http_port=8000 + i,
            master_url="http://master:8000",
            data_dir=str(tmp_path / nid),
            heartbeat_interval_sec=0.05,
            request_timeout_sec=5.0,
            enable_heartbeat=True,
        )
        dn_app = create_datanode_app(
            dn_cfg,
            master_client=httpx.AsyncClient(transport=transport),
            peer_client=httpx.AsyncClient(transport=transport),
        )
        # Seed an orphan chunk on datanode-1 disk to test startup orphan cleanup
        if i == 1:
            dn_app.state.storage.write_chunk("orphan_old_chunk", b"stale")
        transport.register(nid, 8000 + i, dn_app)
        datanode_apps[nid] = dn_app

    try:
        async with master_app.router.lifespan_context(master_app):
            async with datanode_apps["datanode-1"].router.lifespan_context(datanode_apps["datanode-1"]):
                async with datanode_apps["datanode-2"].router.lifespan_context(datanode_apps["datanode-2"]):
                    async with datanode_apps["datanode-3"].router.lifespan_context(datanode_apps["datanode-3"]):
                        async with httpx.AsyncClient(transport=transport, base_url="http://master:8000") as mc:
                            # Startup orphan chunk on datanode-1 must have been pruned
                            assert not datanode_apps["datanode-1"].state.storage.has_chunk("orphan_old_chunk")

                            status_json = (await mc.get("/api/cluster/status")).json()
                            assert status_json["online_nodes"] == 3

                            # Upload ~200 KB file -> 4 chunks * RF=2 = 8 chunk files across disks
                            payload = b"ORANG2-REAL-CLUSTER-" * 10240
                            up = await mc.post(
                                "/api/files/upload",
                                files={"file": ("cluster_test.bin", payload, "application/octet-stream")},
                            )
                            assert up.status_code == 200
                            file_id = up.json()["file"]["file_id"]
                            assert up.json()["file"]["chunk_count"] == 4

                            total_disk_chunks = sum(
                                dn.state.storage.chunk_count() for dn in datanode_apps.values()
                            )
                            assert total_disk_chunks == 8

                            # Simulate datanode-2 crashing
                            await datanode_apps["datanode-2"].state.heartbeat_worker.stop()
                            transport.offline.add(("datanode-2", 8002))

                            # Wait for background recovery loop to detect OFFLINE & peer-replicate to RF=2
                            recovered = False
                            for _ in range(30):
                                st = (await mc.get("/api/cluster/status")).json()
                                if st["offline_nodes"] == 1 and st["under_replicated_chunks"] == 0:
                                    recovered = True
                                    break
                                await asyncio.sleep(0.05)

                            assert recovered is True
                            assert datanode_apps["datanode-1"].state.storage.chunk_count() == 4
                            assert datanode_apps["datanode-3"].state.storage.chunk_count() == 4

                            dl = await mc.get(f"/api/files/{file_id}/download")
                            assert dl.status_code == 200
                            assert dl.content == payload

                            # Delete file while datanode-2 is offline, then rejoin datanode-2 -> orphan cleanup!
                            assert (await mc.delete(f"/api/files/{file_id}")).status_code == 200
                            assert datanode_apps["datanode-1"].state.storage.chunk_count() == 0
                            assert datanode_apps["datanode-3"].state.storage.chunk_count() == 0

                            assert datanode_apps["datanode-2"].state.storage.chunk_count() > 0
                            transport.offline.discard(("datanode-2", 8002))
                            ok_rejoin = await datanode_apps["datanode-2"].state.heartbeat_worker.register_once()
                            assert ok_rejoin is True
                            assert datanode_apps["datanode-2"].state.storage.chunk_count() == 0
    finally:
        for dn in datanode_apps.values():
            await dn.state.heartbeat_worker.close_client()
            await dn.state.peer_client.aclose()
        master_db.close()


# ---------------------------------------------------------------------------
# Real TCP Socket Smoke Test (Uvicorn on localhost ports)
# ---------------------------------------------------------------------------

def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_real_tcp_sockets_master_and_two_datanodes(tmp_path: Path) -> None:
    asyncio.run(_test_real_tcp_sockets_master_and_two_datanodes(tmp_path))


async def _test_real_tcp_sockets_master_and_two_datanodes(tmp_path: Path) -> None:
    master_port = _free_port()
    dn1_port = _free_port()
    dn2_port = _free_port()

    master_cfg = MasterConfig(
        http_host="127.0.0.1",
        http_port=master_port,
        data_dir=str(tmp_path / "tcp_master"),
        chunk_size=32 * 1024,
        replication_factor=2,
        heartbeat_interval_sec=0.2,
        heartbeat_timeout_sec=2.0,
        recovery_interval_sec=0.2,
    )
    master_app = create_master_app(master_cfg)

    dn1_app = create_datanode_app(
        DataNodeConfig(
            node_id="tcp-dn-1",
            advertise_host="127.0.0.1",
            http_host="127.0.0.1",
            http_port=dn1_port,
            master_url=f"http://127.0.0.1:{master_port}",
            data_dir=str(tmp_path / "tcp_dn1"),
            heartbeat_interval_sec=0.2,
            request_timeout_sec=5.0,
            enable_heartbeat=True,
        )
    )
    dn2_app = create_datanode_app(
        DataNodeConfig(
            node_id="tcp-dn-2",
            advertise_host="127.0.0.1",
            http_host="127.0.0.1",
            http_port=dn2_port,
            master_url=f"http://127.0.0.1:{master_port}",
            data_dir=str(tmp_path / "tcp_dn2"),
            heartbeat_interval_sec=0.2,
            request_timeout_sec=5.0,
            enable_heartbeat=True,
        )
    )

    servers = [
        uvicorn.Server(uvicorn.Config(master_app, host="127.0.0.1", port=master_port, log_level="warning")),
        uvicorn.Server(uvicorn.Config(dn1_app, host="127.0.0.1", port=dn1_port, log_level="warning")),
        uvicorn.Server(uvicorn.Config(dn2_app, host="127.0.0.1", port=dn2_port, log_level="warning")),
    ]
    tasks = [asyncio.create_task(srv.serve()) for srv in servers]

    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{master_port}", timeout=5.0, trust_env=False) as client:
            deadline = time.monotonic() + 8.0
            ready = False
            while time.monotonic() < deadline:
                try:
                    st = (await client.get("/api/cluster/status")).json()
                    if st["online_nodes"] == 2:
                        ready = True
                        break
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.1)

            assert ready is True
            payload = b"LIVE-TCP-SOCKET-TEST-" * 4000
            up = await client.post(
                "/api/files/upload",
                files={"file": ("tcp.bin", payload, "application/octet-stream")},
            )
            assert up.status_code == 200
            file_id = up.json()["file"]["file_id"]

            dl = await client.get(f"/api/files/{file_id}/download")
            assert dl.status_code == 200
            assert dl.content == payload
    finally:
        for srv in servers:
            srv.should_exit = True
        await asyncio.gather(*tasks, return_exceptions=True)


def test_active_consistency_verify_heals_corrupted_and_missing_chunks(tmp_path: Path) -> None:
    asyncio.run(_test_active_consistency_verify_heals_corrupted_and_missing_chunks(tmp_path))


async def _test_active_consistency_verify_heals_corrupted_and_missing_chunks(tmp_path: Path) -> None:
    master_port = _free_port()
    dn1_port = _free_port()
    dn2_port = _free_port()
    dn3_port = _free_port()

    master_cfg = MasterConfig(
        http_host="127.0.0.1",
        http_port=master_port,
        data_dir=str(tmp_path / "verify_master"),
        chunk_size=32 * 1024,
        replication_factor=2,
        heartbeat_interval_sec=0.2,
        heartbeat_timeout_sec=3.0,
        recovery_interval_sec=5.0,
    )
    master_app = create_master_app(master_cfg)

    def _make_dn(node_id: str, port: int) -> Any:
        return create_datanode_app(
            DataNodeConfig(
                node_id=node_id,
                advertise_host="127.0.0.1",
                http_host="127.0.0.1",
                http_port=port,
                master_url=f"http://127.0.0.1:{master_port}",
                data_dir=str(tmp_path / f"verify_{node_id}"),
                heartbeat_interval_sec=0.2,
                request_timeout_sec=5.0,
                enable_heartbeat=True,
            )
        )

    dn1_app = _make_dn("verify-dn-1", dn1_port)
    dn2_app = _make_dn("verify-dn-2", dn2_port)
    dn3_app = _make_dn("verify-dn-3", dn3_port)

    servers = [
        uvicorn.Server(uvicorn.Config(master_app, host="127.0.0.1", port=master_port, log_level="warning")),
        uvicorn.Server(uvicorn.Config(dn1_app, host="127.0.0.1", port=dn1_port, log_level="warning")),
        uvicorn.Server(uvicorn.Config(dn2_app, host="127.0.0.1", port=dn2_port, log_level="warning")),
        uvicorn.Server(uvicorn.Config(dn3_app, host="127.0.0.1", port=dn3_port, log_level="warning")),
    ]
    tasks = [asyncio.create_task(srv.serve()) for srv in servers]

    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{master_port}", timeout=10.0, trust_env=False) as client:
            deadline = time.monotonic() + 8.0
            ready = False
            while time.monotonic() < deadline:
                try:
                    st = (await client.get("/api/cluster/status")).json()
                    if st["online_nodes"] == 3:
                        ready = True
                        break
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.1)

            assert ready is True
            payload = b"VERIFY-CONSISTENCY-CHECK-" * 6000
            up = await client.post(
                "/api/files/upload",
                files={"file": ("verify_test.bin", payload, "application/octet-stream")},
            )
            assert up.status_code == 200
            file_id = up.json()["file"]["file_id"]

            all_bins = [
                p
                for dn in (dn1_app, dn2_app, dn3_app)
                for p in sorted(Path(dn.state.storage.chunks_dir).glob("*.bin"))
            ]
            total_replicas = len(all_bins)
            assert total_replicas >= 4

            target_corrupt = all_bins[0]
            target_missing = next(p for p in all_bins[1:] if p.stem != target_corrupt.stem)
            target_corrupt.write_bytes(b"SILENT-BIT-ROT-CORRUPTION" * 16)
            target_missing.unlink()

            verify_resp = await client.post("/api/cluster/verify")
            assert verify_resp.status_code == 200
            verify_res = verify_resp.json()
            assert verify_res["nodes_checked"] == 3
            assert verify_res["chunks_verified"] == total_replicas
            assert verify_res["corrupted_found"] == 1
            assert verify_res["missing_found"] == 1
            assert verify_res["recovered_replicas"] == 2

            verify_resp2 = await client.post("/api/cluster/verify")
            assert verify_resp2.status_code == 200
            verify_res2 = verify_resp2.json()
            assert verify_res2["corrupted_found"] == 0
            assert verify_res2["missing_found"] == 0
            assert verify_res2["recovered_replicas"] == 0
            assert verify_res2["chunks_verified"] == total_replicas

            dl = await client.get(f"/api/files/{file_id}/download")
            assert dl.status_code == 200
            assert dl.content == payload
    finally:
        for srv in servers:
            srv.should_exit = True
        await asyncio.gather(*tasks, return_exceptions=True)


def test_heartbeat_network_telemetry_and_legacy_db_migration(tmp_path: Path) -> None:
    import sqlite3

    from src.common.schemas import HeartbeatRequest, NodeRegisterRequest
    from src.datanode.heartbeat import HeartbeatWorker
    from src.master.recovery import FaultRecoveryManager
    from src.master.scheduler import PlacementScheduler
    from src.master.service import MasterService

    db_path = tmp_path / "legacy_master.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE nodes (
            node_id TEXT PRIMARY KEY,
            host TEXT NOT NULL,
            port INTEGER NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('ONLINE', 'OFFLINE')),
            last_heartbeat REAL NOT NULL,
            registered_at REAL NOT NULL,
            cpu_percent REAL NOT NULL DEFAULT 0.0,
            memory_percent REAL NOT NULL DEFAULT 0.0,
            disk_total_bytes INTEGER NOT NULL DEFAULT 0,
            disk_used_bytes INTEGER NOT NULL DEFAULT 0,
            disk_free_bytes INTEGER NOT NULL DEFAULT 0,
            chunk_count INTEGER NOT NULL DEFAULT 0
        );
        """
    )
    conn.commit()
    conn.close()

    db = MetadataDB(str(db_path))
    client = DataNodeClient(client=httpx.AsyncClient())
    cfg = MasterConfig(data_dir=str(tmp_path), enable_background_recovery=False)
    scheduler = PlacementScheduler()
    recovery = FaultRecoveryManager(config=cfg, db=db, scheduler=scheduler, node_client=client)
    service = MasterService(cfg, db, scheduler, client, recovery)

    try:
        db.upsert_node_registration(
            NodeRegisterRequest(node_id="net-dn-1", host="127.0.0.1", port=8001)
        )
        ok, _ = db.record_heartbeat(
            HeartbeatRequest(
                node_id="net-dn-1",
                cpu_percent=18.5,
                memory_percent=42.0,
                chunk_count=3,
                net_bytes_sent=120_000,
                net_bytes_recv=340_000,
                net_tx_kbps=25.5,
                net_rx_kbps=64.25,
            )
        )
        assert ok is True

        st = service.get_cluster_status()
        assert len(st.nodes) == 1
        node = st.nodes[0]
        assert node.net_bytes_sent == 120_000
        assert node.net_bytes_recv == 340_000
        assert node.net_tx_kbps == 25.5
        assert node.net_rx_kbps == 64.25

        metrics_txt = service.render_prometheus_metrics()
        assert 'dfsx_node_net_tx_kbps{node_id="net-dn-1"} 25.5' in metrics_txt
        assert 'dfsx_node_net_rx_kbps{node_id="net-dn-1"} 64.25' in metrics_txt

        worker = HeartbeatWorker(
            DataNodeConfig(
                node_id="sample-dn",
                advertise_host="127.0.0.1",
                http_host="127.0.0.1",
                http_port=8099,
                master_url="http://127.0.0.1:8000",
                data_dir=str(tmp_path / "sample_dn"),
                heartbeat_interval_sec=1.0,
                request_timeout_sec=5.0,
                enable_heartbeat=False,
            ),
            ChunkStorage(str(tmp_path / "sample_dn")),
            client=httpx.AsyncClient(trust_env=False),
        )
        tx_b, rx_b, tx_r, rx_r = worker._sample_network_io()
        assert tx_b >= 0 and rx_b >= 0 and tx_r >= 0.0 and rx_r >= 0.0
    finally:
        db.close()
