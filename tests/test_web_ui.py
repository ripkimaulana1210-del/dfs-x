"""Tests verifying Web UI serving and static assets on the Master Node."""

from __future__ import annotations

import asyncio

import httpx

from src.common.config import MasterConfig
from src.master.app import create_app
from src.master.metadata_db import MetadataDB
from src.master.node_client import DataNodeClient


def test_web_ui_landing_and_static_assets() -> None:
    asyncio.run(_test_web_ui_landing_and_static_assets())


async def _test_web_ui_landing_and_static_assets() -> None:
    cfg = MasterConfig(data_dir=":memory:", enable_background_recovery=False)
    db = MetadataDB(":memory:")
    client = DataNodeClient(client=httpx.AsyncClient())
    app = create_app(cfg, db=db, node_client=client)

    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://master") as mc:
            index_resp = await mc.get("/")
            assert index_resp.status_code == 200
            assert "DFS-X Cloud Storage" in index_resp.text
            assert "Get Started" in index_resp.text
            assert "/static/assets/hero-bg.jpg" in index_resp.text
            assert "/static/scrollbars.js" in index_resp.text
            assert "/static/notifications.js" in index_resp.text
            assert 'id="dialog-root"' in index_resp.text
            assert "id=\"app-sidebar\"" in index_resp.text
            assert "id=\"btn-theme-toggle\"" in index_resp.text
            assert "dfsx.theme" in index_resp.text

            css_resp = await mc.get("/static/styles.css")
            assert css_resp.status_code == 200
            assert ".landing-screen" in css_resp.text
            assert "scrollbar-width: none" in css_resp.text
            assert ".overlay-scrollbar-layer" in css_resp.text
            assert ':root[data-theme="dark"]' in css_resp.text
            assert ".sidebar-collapsed" in css_resp.text
            assert ".dialog-panel" in css_resp.text
            assert ".toast-progress" in css_resp.text

            scrollbar_js_resp = await mc.get("/static/scrollbars.js")
            assert scrollbar_js_resp.status_code == 200
            assert "setPointerCapture" in scrollbar_js_resp.text

            js_resp = await mc.get("/static/app.js")
            assert js_resp.status_code == 200
            assert "enterWorkspace" in js_resp.text
            assert "setTheme" in js_resp.text
            assert "setSidebarCollapsed" in js_resp.text
            assert "notifications.confirm" in js_resp.text
            assert "window.confirm(" not in js_resp.text

            notifications_resp = await mc.get("/static/notifications.js")
            assert notifications_resp.status_code == 200
            assert 'aria-modal", "true' in notifications_resp.text
            assert "window.DFSXNotifications" in notifications_resp.text

            bg_resp = await mc.get("/static/assets/hero-bg.jpg")
            assert bg_resp.status_code == 200
            assert len(bg_resp.content) > 10_000

            bench_resp = await mc.get("/api/benchmarks/latest")
            assert bench_resp.status_code == 200
            assert "exp1_100_files_50mb" in bench_resp.json()

            chart_resp = await mc.get("/benchmarks-img/fig_throughput_access_time.png")
            assert chart_resp.status_code == 200
            assert chart_resp.content.startswith(b"\x89PNG")

            metrics_resp = await mc.get("/metrics")
            assert metrics_resp.status_code == 200
            assert "dfsx_nodes_total" in metrics_resp.text
            assert "dfsx_under_replicated_chunks" in metrics_resp.text

            recover_resp = await mc.post("/api/cluster/recover")
            assert recover_resp.status_code == 200
            assert recover_resp.json()["replicated_failed"] == 0
    finally:
        await client.close()
        db.close()
