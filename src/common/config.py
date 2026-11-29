"""Centralized configuration for Master and Data Nodes loaded from environment variables."""

from __future__ import annotations

import os
import socket
from dataclasses import dataclass


@dataclass(frozen=True)
class MasterConfig:
    http_host: str = os.getenv("DFSX_HTTP_HOST", "0.0.0.0")
    http_port: int = int(os.getenv("DFSX_HTTP_PORT", "8000"))
    data_dir: str = os.getenv("DFSX_MASTER_DATA_DIR", "./data/master")
    chunk_size: int = int(os.getenv("DFSX_CHUNK_SIZE", str(256 * 1024)))
    replication_factor: int = int(os.getenv("DFSX_REPLICATION_FACTOR", "2"))
    heartbeat_interval_sec: float = float(os.getenv("DFSX_HEARTBEAT_INTERVAL", "2.0"))
    heartbeat_timeout_sec: float = float(os.getenv("DFSX_HEARTBEAT_TIMEOUT", "6.0"))
    recovery_interval_sec: float = float(os.getenv("DFSX_RECOVERY_INTERVAL", "2.0"))
    max_recovery_concurrency: int = int(os.getenv("DFSX_MAX_RECOVERY_CONCURRENCY", "8"))
    request_timeout_sec: float = float(os.getenv("DFSX_REQUEST_TIMEOUT", "15.0"))
    enable_background_recovery: bool = os.getenv("DFSX_ENABLE_BACKGROUND_RECOVERY", "true").lower() == "true"

    @property
    def db_path(self) -> str:
        return os.path.join(self.data_dir, "metadata.db")


def _resolve_node_identity() -> tuple[str, str]:
    """Resolve DataNode ID and advertise host, supporting `--scale datanode=N`."""
    hostname = socket.gethostname()
    raw_id = os.getenv("DFSX_NODE_ID", "").strip()
    raw_host = os.getenv("DFSX_ADVERTISE_HOST", "").strip()

    node_id = f"datanode-{hostname}" if raw_id in ("", "auto") else raw_id
    advertise_host = hostname if raw_host in ("", "auto") else raw_host
    return node_id, advertise_host


@dataclass(frozen=True)
class DataNodeConfig:
    node_id: str
    advertise_host: str
    http_host: str
    http_port: int
    master_url: str
    data_dir: str
    heartbeat_interval_sec: float
    request_timeout_sec: float
    enable_heartbeat: bool

    @classmethod
    def from_env(cls) -> "DataNodeConfig":
        node_id, advertise_host = _resolve_node_identity()
        return cls(
            node_id=node_id,
            advertise_host=advertise_host,
            http_host=os.getenv("DFSX_DATANODE_HOST", "0.0.0.0"),
            http_port=int(os.getenv("DFSX_DATANODE_PORT", "8001")),
            master_url=os.getenv("DFSX_MASTER_URL", "http://127.0.0.1:8000").rstrip("/"),
            data_dir=os.getenv("DFSX_DATA_DIR", "").strip() or f"./data/{node_id}",
            heartbeat_interval_sec=float(os.getenv("DFSX_HEARTBEAT_INTERVAL", "2.0")),
            request_timeout_sec=float(os.getenv("DFSX_REQUEST_TIMEOUT", "15.0")),
            enable_heartbeat=os.getenv("DFSX_ENABLE_HEARTBEAT", "true").lower() == "true",
        )
