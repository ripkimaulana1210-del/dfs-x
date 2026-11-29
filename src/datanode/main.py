"""CLI/Server entrypoint for a DFS-X Data Node."""

from __future__ import annotations

import uvicorn

from src.common.config import DataNodeConfig
from src.datanode.app import create_app

cfg = DataNodeConfig.from_env()
app = create_app(cfg)

if __name__ == "__main__":
    uvicorn.run("src.datanode.main:app", host=cfg.http_host, port=cfg.http_port, reload=False)
