"""Thread-safe SQLite WAL metadata store for Master Node."""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from dataclasses import dataclass
from typing import Literal

from src.common.schemas import (
    ChunkInfo,
    ChunkReplicaInfo,
    ClusterEventResponse,
    FileMetadataResponse,
    FileSummaryResponse,
    HeartbeatRequest,
    NodeInfo,
    NodeRegisterRequest,
)


@dataclass(frozen=True)
class NodeRecord:
    node_id: str
    host: str
    port: int
    status: Literal["ONLINE", "OFFLINE"]
    last_heartbeat: float
    cpu_percent: float
    memory_percent: float
    disk_total_bytes: int
    disk_used_bytes: int
    disk_free_bytes: int
    chunk_count: int
    net_bytes_sent: int = 0
    net_bytes_recv: int = 0
    net_tx_kbps: float = 0.0
    net_rx_kbps: float = 0.0


@dataclass(frozen=True)
class UnderReplicatedChunk:
    chunk_id: str
    file_id: str
    chunk_index: int
    checksum: str
    replication_factor: int
    healthy_online_node_ids: list[str]


@dataclass(frozen=True)
class ChunkPlacementSpec:
    chunk_id: str
    chunk_index: int
    size_bytes: int
    checksum: str
    target_node_ids: list[str]


class MetadataDB:
    """Atomic metadata persistence using SQLite with Write-Ahead Logging (WAL)."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        if db_path != ":memory:":
            parent = os.path.dirname(os.path.abspath(db_path))
            os.makedirs(parent, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_pragmas_and_schema()

    def _init_pragmas_and_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS nodes (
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
                    chunk_count INTEGER NOT NULL DEFAULT 0,
                    net_bytes_sent INTEGER NOT NULL DEFAULT 0,
                    net_bytes_recv INTEGER NOT NULL DEFAULT 0,
                    net_tx_kbps REAL NOT NULL DEFAULT 0.0,
                    net_rx_kbps REAL NOT NULL DEFAULT 0.0
                );

                CREATE TABLE IF NOT EXISTS files (
                    file_id TEXT PRIMARY KEY,
                    filename TEXT NOT NULL,
                    content_type TEXT NOT NULL,
                    total_size INTEGER NOT NULL,
                    file_checksum TEXT NOT NULL,
                    chunk_size INTEGER NOT NULL,
                    replication_factor INTEGER NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('UPLOADING', 'COMMITTED', 'DELETED')),
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS chunks (
                    chunk_id TEXT PRIMARY KEY,
                    file_id TEXT NOT NULL,
                    chunk_index INTEGER NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    checksum TEXT NOT NULL,
                    FOREIGN KEY (file_id) REFERENCES files(file_id) ON DELETE CASCADE,
                    UNIQUE (file_id, chunk_index)
                );

                CREATE TABLE IF NOT EXISTS chunk_replicas (
                    chunk_id TEXT NOT NULL,
                    node_id TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('HEALTHY', 'CORRUPT')),
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (chunk_id, node_id),
                    FOREIGN KEY (chunk_id) REFERENCES chunks(chunk_id) ON DELETE CASCADE,
                    FOREIGN KEY (node_id) REFERENCES nodes(node_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS pending_orphan_deletes (
                    node_id TEXT NOT NULL,
                    chunk_id TEXT NOT NULL,
                    PRIMARY KEY (node_id, chunk_id),
                    FOREIGN KEY (node_id) REFERENCES nodes(node_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS cluster_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp_ms INTEGER NOT NULL,
                    event_type TEXT NOT NULL,
                    node_id TEXT,
                    file_id TEXT,
                    chunk_id TEXT,
                    detail TEXT NOT NULL,
                    duration_ms REAL
                );

                CREATE INDEX IF NOT EXISTS idx_chunks_file ON chunks(file_id, chunk_index);
                CREATE INDEX IF NOT EXISTS idx_replicas_node ON chunk_replicas(node_id);
                CREATE INDEX IF NOT EXISTS idx_events_ts ON cluster_events(timestamp_ms DESC);
                """
            )
            existing_cols = {
                row["name"]
                for row in self._conn.execute("PRAGMA table_info(nodes)").fetchall()
            }
            for col_name, col_def in (
                ("net_bytes_sent", "INTEGER NOT NULL DEFAULT 0"),
                ("net_bytes_recv", "INTEGER NOT NULL DEFAULT 0"),
                ("net_tx_kbps", "REAL NOT NULL DEFAULT 0.0"),
                ("net_rx_kbps", "REAL NOT NULL DEFAULT 0.0"),
            ):
                if col_name not in existing_cols:
                    self._conn.execute(
                        f"ALTER TABLE nodes ADD COLUMN {col_name} {col_def}"
                    )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------
    # Node registration, heartbeats, and failure detection
    # ------------------------------------------------------------------

    def upsert_node_registration(
        self, req: NodeRegisterRequest, now: float | None = None
    ) -> tuple[bool, list[str]]:
        """Register or rejoin a DataNode and reconcile its reported local chunks.

        Returns (is_rejoin, orphan_chunk_ids).
        """
        ts = time.time() if now is None else now
        with self._lock, self._conn:
            existing = self._conn.execute(
                "SELECT status FROM nodes WHERE node_id = ?", (req.node_id,)
            ).fetchone()
            is_rejoin = existing is not None

            self._conn.execute(
                """
                INSERT INTO nodes (
                    node_id, host, port, status, last_heartbeat, registered_at,
                    disk_total_bytes, disk_used_bytes, disk_free_bytes, chunk_count
                ) VALUES (?, ?, ?, 'ONLINE', ?, ?, ?, ?, ?, ?)
                ON CONFLICT(node_id) DO UPDATE SET
                    host = excluded.host,
                    port = excluded.port,
                    status = 'ONLINE',
                    last_heartbeat = excluded.last_heartbeat,
                    disk_total_bytes = excluded.disk_total_bytes,
                    disk_used_bytes = excluded.disk_used_bytes,
                    disk_free_bytes = excluded.disk_free_bytes,
                    chunk_count = excluded.chunk_count
                """,
                (
                    req.node_id,
                    req.host,
                    req.port,
                    ts,
                    ts,
                    req.disk_total_bytes,
                    req.disk_used_bytes,
                    req.disk_free_bytes,
                    len(req.existing_chunk_ids),
                ),
            )

            reported_set = set(req.existing_chunk_ids)

            # Remove stale replica records for chunks no longer present on this node's disk
            current_rows = self._conn.execute(
                "SELECT chunk_id FROM chunk_replicas WHERE node_id = ?",
                (req.node_id,),
            ).fetchall()
            assigned_set = {row["chunk_id"] for row in current_rows}
            lost_chunks = assigned_set - reported_set
            for cid in lost_chunks:
                self._conn.execute(
                    "DELETE FROM chunk_replicas WHERE chunk_id = ? AND node_id = ?",
                    (cid, req.node_id),
                )

            # Identify orphan chunks on the DataNode (e.g., deleted while node was offline)
            valid_rows = self._conn.execute(
                """
                SELECT cr.chunk_id
                FROM chunk_replicas cr
                JOIN chunks c ON c.chunk_id = cr.chunk_id
                JOIN files f ON f.file_id = c.file_id
                WHERE cr.node_id = ? AND f.status = 'COMMITTED'
                """,
                (req.node_id,),
            ).fetchall()
            valid_set = {row["chunk_id"] for row in valid_rows}

            queued_rows = self._conn.execute(
                "SELECT chunk_id FROM pending_orphan_deletes WHERE node_id = ?",
                (req.node_id,),
            ).fetchall()
            queued_orphans = {row["chunk_id"] for row in queued_rows}
            self._conn.execute(
                "DELETE FROM pending_orphan_deletes WHERE node_id = ?",
                (req.node_id,),
            )

            orphan_chunk_ids = sorted((reported_set - valid_set) | queued_orphans)

            event_type = "NODE_REJOINED" if is_rejoin else "NODE_REGISTERED"
            detail = (
                f"Node {req.node_id} ({req.host}:{req.port}) {event_type.lower()}; "
                f"lost={len(lost_chunks)}, orphans={len(orphan_chunk_ids)}"
            )
            self._insert_event_unlocked(
                event_type=event_type,
                detail=detail,
                node_id=req.node_id,
                timestamp_ms=int(ts * 1000),
            )
            return is_rejoin, orphan_chunk_ids

    def record_heartbeat(
        self, req: HeartbeatRequest, now: float | None = None
    ) -> tuple[bool, list[str]]:
        """Update node telemetry and heartbeat timestamp.

        Returns (found, orphan_chunk_ids).
        """
        ts = time.time() if now is None else now
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT status FROM nodes WHERE node_id = ?", (req.node_id,)
            ).fetchone()
            if row is None:
                return False, []

            prev_status = row["status"]
            self._conn.execute(
                """
                UPDATE nodes SET
                    status = 'ONLINE',
                    last_heartbeat = ?,
                    cpu_percent = ?,
                    memory_percent = ?,
                    disk_total_bytes = ?,
                    disk_used_bytes = ?,
                    disk_free_bytes = ?,
                    chunk_count = ?,
                    net_bytes_sent = ?,
                    net_bytes_recv = ?,
                    net_tx_kbps = ?,
                    net_rx_kbps = ?
                WHERE node_id = ?
                """,
                (
                    ts,
                    req.cpu_percent,
                    req.memory_percent,
                    req.disk_total_bytes,
                    req.disk_used_bytes,
                    req.disk_free_bytes,
                    req.chunk_count,
                    req.net_bytes_sent,
                    req.net_bytes_recv,
                    req.net_tx_kbps,
                    req.net_rx_kbps,
                    req.node_id,
                ),
            )

            queued_rows = self._conn.execute(
                "SELECT chunk_id FROM pending_orphan_deletes WHERE node_id = ?",
                (req.node_id,),
            ).fetchall()
            orphan_ids = sorted(r["chunk_id"] for r in queued_rows)
            if orphan_ids:
                self._conn.execute(
                    "DELETE FROM pending_orphan_deletes WHERE node_id = ?",
                    (req.node_id,),
                )

            if prev_status == "OFFLINE":
                self._insert_event_unlocked(
                    event_type="NODE_ONLINE",
                    detail=f"Node {req.node_id} recovered heartbeat and is back ONLINE",
                    node_id=req.node_id,
                    timestamp_ms=int(ts * 1000),
                )

            return True, orphan_ids

    def mark_stale_nodes_offline(
        self, timeout_sec: float, now: float | None = None
    ) -> list[str]:
        """Mark ONLINE nodes whose heartbeat expired as OFFLINE."""
        ts = time.time() if now is None else now
        cutoff = ts - timeout_sec
        with self._lock, self._conn:
            rows = self._conn.execute(
                "SELECT node_id, last_heartbeat FROM nodes WHERE status = 'ONLINE' AND last_heartbeat < ?",
                (cutoff,),
            ).fetchall()
            marked: list[str] = []
            for row in rows:
                node_id = row["node_id"]
                elapsed = ts - float(row["last_heartbeat"])
                self._conn.execute(
                    "UPDATE nodes SET status = 'OFFLINE' WHERE node_id = ?",
                    (node_id,),
                )
                self._insert_event_unlocked(
                    event_type="NODE_OFFLINE",
                    detail=f"Heartbeat timeout ({elapsed:.2f}s > {timeout_sec:.2f}s); node marked OFFLINE",
                    node_id=node_id,
                    timestamp_ms=int(ts * 1000),
                    duration_ms=round(elapsed * 1000, 2),
                )
                marked.append(node_id)
            return marked

    def list_nodes(self, online_only: bool = False) -> list[NodeRecord]:
        with self._lock:
            query = "SELECT * FROM nodes"
            if online_only:
                query += " WHERE status = 'ONLINE'"
            query += " ORDER BY node_id ASC"
            rows = self._conn.execute(query).fetchall()
            return [self._row_to_node(r) for r in rows]

    def get_node(self, node_id: str) -> NodeRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM nodes WHERE node_id = ?", (node_id,)
            ).fetchone()
            return self._row_to_node(row) if row else None

    # ------------------------------------------------------------------
    # File & Chunk Metadata (Atomic Upload / Commit / Rollback / Delete)
    # ------------------------------------------------------------------

    def create_file_uploading(
        self,
        *,
        file_id: str,
        filename: str,
        content_type: str,
        total_size: int,
        file_checksum: str,
        chunk_size: int,
        replication_factor: int,
        chunks: list[ChunkPlacementSpec],
        now: float | None = None,
    ) -> None:
        ts = time.time() if now is None else now
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO files (
                    file_id, filename, content_type, total_size, file_checksum,
                    chunk_size, replication_factor, status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'UPLOADING', ?, ?)
                """,
                (
                    file_id,
                    filename,
                    content_type,
                    total_size,
                    file_checksum,
                    chunk_size,
                    replication_factor,
                    ts,
                    ts,
                ),
            )
            for chunk in chunks:
                self._conn.execute(
                    """
                    INSERT INTO chunks (chunk_id, file_id, chunk_index, size_bytes, checksum)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (chunk.chunk_id, file_id, chunk.chunk_index, chunk.size_bytes, chunk.checksum),
                )
                for node_id in chunk.target_node_ids:
                    self._conn.execute(
                        """
                        INSERT INTO chunk_replicas (chunk_id, node_id, status, updated_at)
                        VALUES (?, ?, 'HEALTHY', ?)
                        """,
                        (chunk.chunk_id, node_id, ts),
                    )

    def commit_file(self, file_id: str, elapsed_ms: float | None = None) -> None:
        ts = time.time()
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT filename, total_size FROM files WHERE file_id = ?", (file_id,)
            ).fetchone()
            self._conn.execute(
                "UPDATE files SET status = 'COMMITTED', updated_at = ? WHERE file_id = ?",
                (ts, file_id),
            )
            if row:
                self._insert_event_unlocked(
                    event_type="FILE_UPLOADED",
                    detail=f"Uploaded '{row['filename']}' ({row['total_size']} bytes) and committed replicas",
                    file_id=file_id,
                    timestamp_ms=int(ts * 1000),
                    duration_ms=elapsed_ms,
                )

    def rollback_file(self, file_id: str, reason: str) -> None:
        ts = time.time()
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM files WHERE file_id = ?", (file_id,))
            self._insert_event_unlocked(
                event_type="FILE_UPLOAD_FAILED",
                detail=f"Upload rolled back: {reason}",
                file_id=file_id,
                timestamp_ms=int(ts * 1000),
            )

    def delete_file(self, file_id: str) -> tuple[bool, list[tuple[str, list[tuple[str, str, int]]]]]:
        """Delete a file record and return ONLINE replica locations for immediate cleanup.

        Offline replicas are queued in `pending_orphan_deletes` so they get cleaned
        automatically when the node resumes heartbeat or rejoins.
        """
        ts = time.time()
        with self._lock, self._conn:
            file_row = self._conn.execute(
                "SELECT filename FROM files WHERE file_id = ? AND status != 'DELETED'",
                (file_id,),
            ).fetchone()
            if file_row is None:
                return False, []

            chunk_rows = self._conn.execute(
                "SELECT chunk_id FROM chunks WHERE file_id = ? ORDER BY chunk_index ASC",
                (file_id,),
            ).fetchall()

            cleanup_plan: list[tuple[str, list[tuple[str, str, int]]]] = []
            for crow in chunk_rows:
                cid = crow["chunk_id"]
                rep_rows = self._conn.execute(
                    """
                    SELECT n.node_id, n.host, n.port, n.status
                    FROM chunk_replicas cr
                    JOIN nodes n ON n.node_id = cr.node_id
                    WHERE cr.chunk_id = ?
                    """,
                    (cid,),
                ).fetchall()
                online_targets: list[tuple[str, str, int]] = []
                for r in rep_rows:
                    if r["status"] == "ONLINE":
                        online_targets.append((r["node_id"], r["host"], int(r["port"])))
                    else:
                        self._conn.execute(
                            """
                            INSERT OR IGNORE INTO pending_orphan_deletes (node_id, chunk_id)
                            VALUES (?, ?)
                            """,
                            (r["node_id"], cid),
                        )
                cleanup_plan.append((cid, online_targets))

            self._conn.execute("DELETE FROM files WHERE file_id = ?", (file_id,))
            self._insert_event_unlocked(
                event_type="FILE_DELETED",
                detail=f"Deleted '{file_row['filename']}' ({len(cleanup_plan)} chunks scheduled for cleanup)",
                file_id=file_id,
                timestamp_ms=int(ts * 1000),
            )
            return True, cleanup_plan

    def get_file_metadata(self, file_id: str) -> FileMetadataResponse | None:
        with self._lock:
            frow = self._conn.execute(
                "SELECT * FROM files WHERE file_id = ? AND status = 'COMMITTED'",
                (file_id,),
            ).fetchone()
            if frow is None:
                return None

            chunk_rows = self._conn.execute(
                "SELECT * FROM chunks WHERE file_id = ? ORDER BY chunk_index ASC",
                (file_id,),
            ).fetchall()

            chunks: list[ChunkInfo] = []
            for crow in chunk_rows:
                rep_rows = self._conn.execute(
                    """
                    SELECT cr.node_id, cr.status AS replica_status, n.status AS node_status
                    FROM chunk_replicas cr
                    JOIN nodes n ON n.node_id = cr.node_id
                    WHERE cr.chunk_id = ?
                    ORDER BY cr.node_id ASC
                    """,
                    (crow["chunk_id"],),
                ).fetchall()
                replicas = [
                    ChunkReplicaInfo(
                        node_id=r["node_id"],
                        replica_status=r["replica_status"],
                        node_status=r["node_status"],
                    )
                    for r in rep_rows
                ]
                chunks.append(
                    ChunkInfo(
                        chunk_id=crow["chunk_id"],
                        chunk_index=int(crow["chunk_index"]),
                        size_bytes=int(crow["size_bytes"]),
                        checksum=crow["checksum"],
                        replicas=replicas,
                    )
                )

            health = self._compute_file_health(chunks, int(frow["replication_factor"]))
            return FileMetadataResponse(
                file_id=frow["file_id"],
                filename=frow["filename"],
                content_type=frow["content_type"],
                total_size=int(frow["total_size"]),
                file_checksum=frow["file_checksum"],
                chunk_size=int(frow["chunk_size"]),
                replication_factor=int(frow["replication_factor"]),
                chunk_count=len(chunks),
                status=frow["status"],
                health=health,
                created_at=float(frow["created_at"]),
                updated_at=float(frow["updated_at"]),
                chunks=chunks,
            )

    def list_files(self) -> list[FileSummaryResponse]:
        with self._lock:
            file_rows = self._conn.execute(
                "SELECT * FROM files WHERE status = 'COMMITTED' ORDER BY created_at DESC"
            ).fetchall()
            if not file_rows:
                return []

            health_rows = self._conn.execute(
                """
                SELECT c.file_id, c.chunk_id,
                       COALESCE(SUM(CASE WHEN cr.status = 'HEALTHY' AND n.status = 'ONLINE' THEN 1 ELSE 0 END), 0) AS healthy_cnt
                FROM chunks c
                JOIN files f ON f.file_id = c.file_id
                LEFT JOIN chunk_replicas cr ON cr.chunk_id = c.chunk_id
                LEFT JOIN nodes n ON n.node_id = cr.node_id
                WHERE f.status = 'COMMITTED'
                GROUP BY c.chunk_id
                """
            ).fetchall()

            chunks_by_file: dict[str, list[int]] = {}
            for hr in health_rows:
                chunks_by_file.setdefault(hr["file_id"], []).append(int(hr["healthy_cnt"]))

            summaries: list[FileSummaryResponse] = []
            for frow in file_rows:
                fid = frow["file_id"]
                rf = int(frow["replication_factor"])
                counts = chunks_by_file.get(fid, [])
                if any(cnt == 0 for cnt in counts):
                    health: Literal["HEALTHY", "DEGRADED", "UNAVAILABLE"] = "UNAVAILABLE"
                elif any(cnt < rf for cnt in counts):
                    health = "DEGRADED"
                else:
                    health = "HEALTHY"

                summaries.append(
                    FileSummaryResponse(
                        file_id=fid,
                        filename=frow["filename"],
                        content_type=frow["content_type"],
                        total_size=int(frow["total_size"]),
                        file_checksum=frow["file_checksum"],
                        chunk_count=len(counts),
                        replication_factor=rf,
                        status=frow["status"],
                        health=health,
                        created_at=float(frow["created_at"]),
                    )
                )
            return summaries

    # ------------------------------------------------------------------
    # Replication, Consistency, and Recovery Queries
    # ------------------------------------------------------------------

    def get_under_replicated_chunks(self) -> list[UnderReplicatedChunk]:
        """Return committed chunks whose healthy ONLINE replica count < effective RF."""
        with self._lock:
            online_count_row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM nodes WHERE status = 'ONLINE'"
            ).fetchone()
            online_count = int(online_count_row["cnt"]) if online_count_row else 0
            if online_count == 0:
                return []

            rows = self._conn.execute(
                """
                SELECT c.chunk_id, c.file_id, c.chunk_index, c.checksum, f.replication_factor
                FROM chunks c
                JOIN files f ON f.file_id = c.file_id
                WHERE f.status = 'COMMITTED'
                ORDER BY f.created_at ASC, c.chunk_index ASC
                """
            ).fetchall()

            results: list[UnderReplicatedChunk] = []
            for row in rows:
                rep_rows = self._conn.execute(
                    """
                    SELECT cr.node_id
                    FROM chunk_replicas cr
                    JOIN nodes n ON n.node_id = cr.node_id
                    WHERE cr.chunk_id = ? AND cr.status = 'HEALTHY' AND n.status = 'ONLINE'
                    ORDER BY n.node_id ASC
                    """,
                    (row["chunk_id"],),
                ).fetchall()
                healthy_online = [r["node_id"] for r in rep_rows]
                effective_rf = min(int(row["replication_factor"]), online_count)
                if 0 < len(healthy_online) < effective_rf:
                    results.append(
                        UnderReplicatedChunk(
                            chunk_id=row["chunk_id"],
                            file_id=row["file_id"],
                            chunk_index=int(row["chunk_index"]),
                            checksum=row["checksum"],
                            replication_factor=int(row["replication_factor"]),
                            healthy_online_node_ids=healthy_online,
                        )
                    )
            return results

    def count_under_replicated_chunks(self) -> int:
        """Count chunks whose healthy ONLINE replicas are strictly below target RF."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT c.chunk_id, f.replication_factor,
                       COALESCE(SUM(CASE WHEN cr.status = 'HEALTHY' AND n.status = 'ONLINE' THEN 1 ELSE 0 END), 0) AS healthy_cnt
                FROM chunks c
                JOIN files f ON f.file_id = c.file_id
                LEFT JOIN chunk_replicas cr ON cr.chunk_id = c.chunk_id
                LEFT JOIN nodes n ON n.node_id = cr.node_id
                WHERE f.status = 'COMMITTED'
                GROUP BY c.chunk_id
                """
            ).fetchall()
            return sum(1 for r in rows if int(r["healthy_cnt"]) < int(r["replication_factor"]))

    def upsert_healthy_replica(self, chunk_id: str, node_id: str) -> None:
        ts = time.time()
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO chunk_replicas (chunk_id, node_id, status, updated_at)
                VALUES (?, ?, 'HEALTHY', ?)
                ON CONFLICT(chunk_id, node_id) DO UPDATE SET
                    status = 'HEALTHY',
                    updated_at = excluded.updated_at
                """,
                (chunk_id, node_id, ts),
            )

    def mark_replica_corrupt(self, chunk_id: str, node_id: str) -> None:
        ts = time.time()
        with self._lock, self._conn:
            self._conn.execute(
                """
                UPDATE chunk_replicas SET status = 'CORRUPT', updated_at = ?
                WHERE chunk_id = ? AND node_id = ?
                """,
                (ts, chunk_id, node_id),
            )
            self._insert_event_unlocked(
                event_type="REPLICA_CORRUPT",
                detail=f"Checksum mismatch on chunk {chunk_id} at {node_id}; marked CORRUPT",
                node_id=node_id,
                chunk_id=chunk_id,
                timestamp_ms=int(ts * 1000),
            )

    def remove_missing_replica(self, chunk_id: str, node_id: str) -> None:
        ts = time.time()
        with self._lock, self._conn:
            self._conn.execute(
                "DELETE FROM chunk_replicas WHERE chunk_id = ? AND node_id = ?",
                (chunk_id, node_id),
            )
            self._insert_event_unlocked(
                event_type="REPLICA_MISSING",
                detail=f"Chunk {chunk_id} missing from {node_id} disk during audit; removed replica record",
                node_id=node_id,
                chunk_id=chunk_id,
                timestamp_ms=int(ts * 1000),
            )

    def get_expected_chunks_by_online_node(self) -> dict[str, list[tuple[str, str]]]:
        """Return expected (chunk_id, sha256) pairs per ONLINE node for active consistency audits."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT cr.node_id, c.chunk_id, c.checksum
                FROM chunk_replicas cr
                JOIN chunks c ON c.chunk_id = cr.chunk_id
                JOIN files f ON f.file_id = c.file_id
                JOIN nodes n ON n.node_id = cr.node_id
                WHERE f.status = 'COMMITTED' AND n.status = 'ONLINE'
                ORDER BY cr.node_id ASC, c.chunk_id ASC
                """
            ).fetchall()
            grouped: dict[str, list[tuple[str, str]]] = {}
            for r in rows:
                grouped.setdefault(r["node_id"], []).append((r["chunk_id"], r["checksum"]))
            return grouped

    def get_chunk_counts_by_node(self) -> dict[str, int]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT cr.node_id, COUNT(*) AS cnt
                FROM chunk_replicas cr
                JOIN chunks c ON c.chunk_id = cr.chunk_id
                JOIN files f ON f.file_id = c.file_id
                WHERE f.status = 'COMMITTED' AND cr.status = 'HEALTHY'
                GROUP BY cr.node_id
                """
            ).fetchall()
            return {r["node_id"]: int(r["cnt"]) for r in rows}

    # ------------------------------------------------------------------
    # Events and Cluster Summary
    # ------------------------------------------------------------------

    def record_event(
        self,
        *,
        event_type: str,
        detail: str,
        node_id: str | None = None,
        file_id: str | None = None,
        chunk_id: str | None = None,
        duration_ms: float | None = None,
        timestamp_ms: int | None = None,
    ) -> None:
        with self._lock, self._conn:
            self._insert_event_unlocked(
                event_type=event_type,
                detail=detail,
                node_id=node_id,
                file_id=file_id,
                chunk_id=chunk_id,
                duration_ms=duration_ms,
                timestamp_ms=timestamp_ms,
            )

    def list_events(self, limit: int = 100) -> list[ClusterEventResponse]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT id, timestamp_ms, event_type, node_id, file_id, chunk_id, detail, duration_ms
                FROM cluster_events
                ORDER BY id DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [
                ClusterEventResponse(
                    id=int(r["id"]),
                    timestamp_ms=int(r["timestamp_ms"]),
                    event_type=r["event_type"],
                    node_id=r["node_id"],
                    file_id=r["file_id"],
                    chunk_id=r["chunk_id"],
                    detail=r["detail"],
                    duration_ms=r["duration_ms"],
                )
                for r in rows
            ]

    def get_cluster_stats(self, now: float | None = None) -> dict[str, object]:
        ts = time.time() if now is None else now
        with self._lock:
            nodes = self.list_nodes(online_only=False)
            chunk_counts = self.get_chunk_counts_by_node()
            node_infos = [
                NodeInfo(
                    node_id=n.node_id,
                    host=n.host,
                    port=n.port,
                    status=n.status,
                    last_heartbeat=n.last_heartbeat,
                    seconds_since_heartbeat=round(max(0.0, ts - n.last_heartbeat), 2),
                    cpu_percent=n.cpu_percent,
                    memory_percent=n.memory_percent,
                    disk_total_bytes=n.disk_total_bytes,
                    disk_used_bytes=n.disk_used_bytes,
                    disk_free_bytes=n.disk_free_bytes,
                    chunk_count=chunk_counts.get(n.node_id, n.chunk_count),
                    net_bytes_sent=n.net_bytes_sent,
                    net_bytes_recv=n.net_bytes_recv,
                    net_tx_kbps=n.net_tx_kbps,
                    net_rx_kbps=n.net_rx_kbps,
                )
                for n in nodes
            ]
            total_files = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS cnt FROM files WHERE status = 'COMMITTED'"
                ).fetchone()["cnt"]
            )
            total_chunks = int(
                self._conn.execute(
                    """
                    SELECT COUNT(*) AS cnt
                    FROM chunks c JOIN files f ON f.file_id = c.file_id
                    WHERE f.status = 'COMMITTED'
                    """
                ).fetchone()["cnt"]
            )
            online_nodes = [n for n in node_infos if n.status == "ONLINE"]
            return {
                "total_nodes": len(node_infos),
                "online_nodes": len(online_nodes),
                "offline_nodes": len(node_infos) - len(online_nodes),
                "total_files": total_files,
                "total_chunks": total_chunks,
                "under_replicated_chunks": self.count_under_replicated_chunks(),
                "total_storage_bytes": sum(n.disk_total_bytes for n in online_nodes),
                "free_storage_bytes": sum(n.disk_free_bytes for n in online_nodes),
                "nodes": node_infos,
            }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _insert_event_unlocked(
        self,
        *,
        event_type: str,
        detail: str,
        node_id: str | None = None,
        file_id: str | None = None,
        chunk_id: str | None = None,
        duration_ms: float | None = None,
        timestamp_ms: int | None = None,
    ) -> None:
        ts_ms = int(time.time() * 1000) if timestamp_ms is None else timestamp_ms
        self._conn.execute(
            """
            INSERT INTO cluster_events (timestamp_ms, event_type, node_id, file_id, chunk_id, detail, duration_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (ts_ms, event_type, node_id, file_id, chunk_id, detail, duration_ms),
        )

    @staticmethod
    def _row_to_node(row: sqlite3.Row) -> NodeRecord:
        return NodeRecord(
            node_id=row["node_id"],
            host=row["host"],
            port=int(row["port"]),
            status=row["status"],
            last_heartbeat=float(row["last_heartbeat"]),
            cpu_percent=float(row["cpu_percent"]),
            memory_percent=float(row["memory_percent"]),
            disk_total_bytes=int(row["disk_total_bytes"]),
            disk_used_bytes=int(row["disk_used_bytes"]),
            disk_free_bytes=int(row["disk_free_bytes"]),
            chunk_count=int(row["chunk_count"]),
            net_bytes_sent=int(row["net_bytes_sent"]),
            net_bytes_recv=int(row["net_bytes_recv"]),
            net_tx_kbps=float(row["net_tx_kbps"]),
            net_rx_kbps=float(row["net_rx_kbps"]),
        )

    @staticmethod
    def _compute_file_health(
        chunks: list[ChunkInfo], replication_factor: int
    ) -> Literal["HEALTHY", "DEGRADED", "UNAVAILABLE"]:
        if not chunks:
            return "HEALTHY"
        degraded = False
        for chunk in chunks:
            healthy_online = sum(
                1
                for r in chunk.replicas
                if r.replica_status == "HEALTHY" and r.node_status == "ONLINE"
            )
            if healthy_online == 0:
                return "UNAVAILABLE"
            if healthy_online < replication_factor:
                degraded = True
        return "DEGRADED" if degraded else "HEALTHY"
