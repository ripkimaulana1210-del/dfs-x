"""Shared Pydantic schemas defining the API contract between Master, DataNodes, and Web UI."""

from __future__ import annotations

from typing import Literal
from pydantic import BaseModel, Field


# ---------------------------------------------------------------------------
# Master <-> DataNode Contract (for Orang 2)
# ---------------------------------------------------------------------------

class NodeRegisterRequest(BaseModel):
    node_id: str = Field(..., min_length=1, examples=["datanode-1"])
    host: str = Field(..., min_length=1, examples=["datanode-1"])
    port: int = Field(..., ge=1, le=65535, examples=[8001])
    disk_total_bytes: int = Field(0, ge=0)
    disk_used_bytes: int = Field(0, ge=0)
    disk_free_bytes: int = Field(0, ge=0)
    existing_chunk_ids: list[str] = Field(default_factory=list)


class NodeRegisterResponse(BaseModel):
    ok: bool = True
    message: str
    heartbeat_interval_sec: float
    orphan_chunk_ids: list[str] = Field(default_factory=list)


class HeartbeatRequest(BaseModel):
    node_id: str = Field(..., min_length=1)
    cpu_percent: float = Field(0.0, ge=0.0)
    memory_percent: float = Field(0.0, ge=0.0)
    disk_total_bytes: int = Field(0, ge=0)
    disk_used_bytes: int = Field(0, ge=0)
    disk_free_bytes: int = Field(0, ge=0)
    chunk_count: int = Field(0, ge=0)
    net_bytes_sent: int = Field(0, ge=0)
    net_bytes_recv: int = Field(0, ge=0)
    net_tx_kbps: float = Field(0.0, ge=0.0)
    net_rx_kbps: float = Field(0.0, ge=0.0)
    timestamp_ms: int | None = None


class HeartbeatResponse(BaseModel):
    ok: bool = True
    server_time_ms: int
    orphan_chunk_ids: list[str] = Field(default_factory=list)


class ReplicateChunkRequest(BaseModel):
    chunk_id: str
    file_id: str
    chunk_index: int
    expected_checksum: str
    target_node_id: str
    target_host: str
    target_port: int


class ReplicateChunkResponse(BaseModel):
    ok: bool
    error: str | None = None
    bytes_transferred: int = 0
    elapsed_ms: float = 0.0


class ChunkChecksumSpec(BaseModel):
    chunk_id: str
    checksum: str


class VerifyChunksRequest(BaseModel):
    expected: list[ChunkChecksumSpec] = Field(default_factory=list)


class VerifyChunksResponse(BaseModel):
    healthy_chunks: list[str] = Field(default_factory=list)
    corrupted_chunks: list[str] = Field(default_factory=list)
    missing_chunks: list[str] = Field(default_factory=list)


class ClusterVerifyResponse(BaseModel):
    nodes_checked: int
    chunks_verified: int
    corrupted_found: int
    missing_found: int
    recovered_replicas: int
    elapsed_ms: float


# ---------------------------------------------------------------------------
# Master <-> Web UI / Benchmark Client Contract (for Orang 3)
# ---------------------------------------------------------------------------

class ChunkReplicaInfo(BaseModel):
    node_id: str
    replica_status: Literal["HEALTHY", "CORRUPT"]
    node_status: Literal["ONLINE", "OFFLINE"]


class ChunkInfo(BaseModel):
    chunk_id: str
    chunk_index: int
    size_bytes: int
    checksum: str
    replicas: list[ChunkReplicaInfo]


class FileMetadataResponse(BaseModel):
    file_id: str
    filename: str
    content_type: str
    total_size: int
    file_checksum: str
    chunk_size: int
    replication_factor: int
    chunk_count: int
    status: Literal["UPLOADING", "COMMITTED", "DELETED"]
    health: Literal["HEALTHY", "DEGRADED", "UNAVAILABLE"]
    created_at: float
    updated_at: float
    chunks: list[ChunkInfo] = Field(default_factory=list)


class FileSummaryResponse(BaseModel):
    file_id: str
    filename: str
    content_type: str
    total_size: int
    file_checksum: str
    chunk_count: int
    replication_factor: int
    status: Literal["UPLOADING", "COMMITTED", "DELETED"]
    health: Literal["HEALTHY", "DEGRADED", "UNAVAILABLE"]
    created_at: float


class FileListResponse(BaseModel):
    files: list[FileSummaryResponse]
    total_files: int


class UploadResponse(BaseModel):
    file: FileMetadataResponse
    elapsed_ms: float


class DeleteFileResponse(BaseModel):
    ok: bool
    file_id: str
    deleted_chunks: int


class NodeInfo(BaseModel):
    node_id: str
    host: str
    port: int
    status: Literal["ONLINE", "OFFLINE"]
    last_heartbeat: float
    seconds_since_heartbeat: float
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


class ClusterStatusResponse(BaseModel):
    master_status: Literal["HEALTHY"]
    replication_factor: int
    chunk_size: int
    total_nodes: int
    online_nodes: int
    offline_nodes: int
    total_files: int
    total_chunks: int
    under_replicated_chunks: int
    total_storage_bytes: int
    free_storage_bytes: int
    nodes: list[NodeInfo]


class ClusterEventResponse(BaseModel):
    id: int
    timestamp_ms: int
    event_type: str
    node_id: str | None = None
    file_id: str | None = None
    chunk_id: str | None = None
    detail: str
    duration_ms: float | None = None


class ClusterEventsResponse(BaseModel):
    events: list[ClusterEventResponse]


class RecoveryRunResponse(BaseModel):
    marked_offline_nodes: list[str]
    under_replicated_found: int
    replicated_success: int
    replicated_failed: int
    elapsed_ms: float
