"""Unit tests for Orang 1 components: hashing, MetadataDB, and PlacementScheduler."""

from __future__ import annotations

import pytest

from src.common.hashing import sha256_bytes, split_bytes_into_chunks
from src.common.schemas import HeartbeatRequest, NodeRegisterRequest
from src.master.metadata_db import ChunkPlacementSpec, MetadataDB
from src.master.scheduler import PlacementScheduler


def test_split_bytes_into_chunks_handles_empty_and_multichunk() -> None:
    empty_chunks = split_bytes_into_chunks(b"", 1024)
    assert len(empty_chunks) == 1
    assert empty_chunks[0].size_bytes == 0
    assert empty_chunks[0].checksum == sha256_bytes(b"")

    payload = b"A" * 1000 + b"B" * 500 + b"C" * 200
    chunks = split_bytes_into_chunks(payload, 1000)
    assert len(chunks) == 2
    assert chunks[0].chunk_index == 0
    assert chunks[0].size_bytes == 1000
    assert chunks[1].chunk_index == 1
    assert chunks[1].size_bytes == 700
    assert b"".join(c.data for c in chunks) == payload

    with pytest.raises(ValueError):
        split_bytes_into_chunks(b"abc", 0)


def test_metadata_db_lifecycle_and_orphan_reconciliation() -> None:
    db = MetadataDB(":memory:")
    try:
        for i in range(1, 4):
            is_rejoin, orphans = db.upsert_node_registration(
                NodeRegisterRequest(
                    node_id=f"datanode-{i}",
                    host=f"datanode-{i}",
                    port=8000 + i,
                    disk_total_bytes=10_000_000,
                    disk_used_bytes=0,
                    disk_free_bytes=10_000_000,
                    existing_chunk_ids=[],
                ),
                now=100.0,
            )
            assert is_rejoin is False
            assert orphans == []

        specs = [
            ChunkPlacementSpec(
                chunk_id="file1_0",
                chunk_index=0,
                size_bytes=512,
                checksum=sha256_bytes(b"0" * 512),
                target_node_ids=["datanode-1", "datanode-2"],
            ),
            ChunkPlacementSpec(
                chunk_id="file1_1",
                chunk_index=1,
                size_bytes=256,
                checksum=sha256_bytes(b"1" * 256),
                target_node_ids=["datanode-2", "datanode-3"],
            ),
        ]
        db.create_file_uploading(
            file_id="file1",
            filename="report.pdf",
            content_type="application/pdf",
            total_size=768,
            file_checksum="abc123",
            chunk_size=512,
            replication_factor=2,
            chunks=specs,
            now=101.0,
        )
        # Before commit, file must not appear in committed listings
        assert db.list_files() == []
        assert db.get_file_metadata("file1") is None

        db.commit_file("file1", elapsed_ms=12.5)
        meta = db.get_file_metadata("file1")
        assert meta is not None
        assert meta.health == "HEALTHY"
        assert len(meta.chunks) == 2

        # Mark datanode-2 offline due to heartbeat timeout
        marked = db.mark_stale_nodes_offline(timeout_sec=6.0, now=108.0)
        assert set(marked) == {"datanode-1", "datanode-2", "datanode-3"}

        # Heartbeat restores datanode-1 and datanode-3; datanode-2 remains offline
        found1, _ = db.record_heartbeat(HeartbeatRequest(node_id="datanode-1", chunk_count=1), now=109.0)
        found3, _ = db.record_heartbeat(HeartbeatRequest(node_id="datanode-3", chunk_count=1), now=109.0)
        assert found1 and found3

        under_rep = db.get_under_replicated_chunks()
        assert len(under_rep) == 2

        # Delete file while datanode-2 is offline -> queues orphans for datanode-2
        deleted, cleanup = db.delete_file("file1")
        assert deleted is True
        assert len(cleanup) == 2

        # When datanode-2 rejoins with old chunks on disk, Master returns them as orphans
        is_rejoin, orphans = db.upsert_node_registration(
            NodeRegisterRequest(
                node_id="datanode-2",
                host="datanode-2",
                port=8002,
                disk_total_bytes=10_000_000,
                disk_used_bytes=0,
                disk_free_bytes=10_000_000,
                existing_chunk_ids=["file1_0", "file1_1"],
            ),
            now=110.0,
        )
        assert is_rejoin is True
        assert orphans == ["file1_0", "file1_1"]
    finally:
        db.close()


def test_scheduler_balances_across_3_and_16_nodes() -> None:
    db = MetadataDB(":memory:")
    scheduler = PlacementScheduler()
    try:
        for i in range(1, 4):
            db.upsert_node_registration(
                NodeRegisterRequest(
                    node_id=f"datanode-{i}",
                    host=f"datanode-{i}",
                    port=8000 + i,
                    disk_total_bytes=100_000_000,
                    disk_free_bytes=100_000_000,
                )
            )

        nodes3 = db.list_nodes(online_only=True)
        pending: dict[str, int] = {}
        counts3 = {n.node_id: 0 for n in nodes3}
        for idx in range(6):
            chosen = scheduler.select_target_nodes(nodes3, replication_factor=2, chunk_index=idx, pending_counts=pending)
            assert len(chosen) == 2
            assert chosen[0].node_id != chosen[1].node_id
            for n in chosen:
                counts3[n.node_id] += 1
        assert counts3 == {"datanode-1": 4, "datanode-2": 4, "datanode-3": 4}

        # Scalability: register up to 16 nodes dynamically
        for i in range(4, 17):
            db.upsert_node_registration(
                NodeRegisterRequest(
                    node_id=f"datanode-{i}",
                    host=f"datanode-{i}",
                    port=8000 + i,
                    disk_total_bytes=100_000_000,
                    disk_free_bytes=100_000_000,
                )
            )
        nodes16 = db.list_nodes(online_only=True)
        assert len(nodes16) == 16
        pending16: dict[str, int] = {}
        hit_nodes: set[str] = set()
        for idx in range(16):
            chosen = scheduler.select_target_nodes(nodes16, replication_factor=2, chunk_index=idx, pending_counts=pending16)
            assert len(chosen) == 2
            hit_nodes.update(n.node_id for n in chosen)
        assert len(hit_nodes) == 16
    finally:
        db.close()
