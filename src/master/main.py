"""CLI/Server entrypoint for the DFS-X Master Coordinator Node."""

from __future__ import annotations

import uvicorn

from src.common.config import MasterConfig
from src.master.app import create_app

app = create_app()

if __name__ == "__main__":
    cfg = MasterConfig()
    uvicorn.run("src.master.main:app", host=cfg.http_host, port=cfg.http_port, reload=False)
