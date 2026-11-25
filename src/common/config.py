"""Centralized configuration for Master Node loaded from environment variables."""

from __future__ import annotations

import os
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
