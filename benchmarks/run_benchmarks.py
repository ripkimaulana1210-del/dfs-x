"""End-to-end performance benchmark suite for DFS-X (Bagian F & Tema 5 UAS KPT).

Runs real HTTP/TCP workloads against live Master + DataNode processes:
1. 100 files totaling 50 MB (Sequential vs Parallel upload & download)
   -> Speedup, Efficiency, Throughput (files/s & MB/s), Mean/P95 Latency.
2. Fault Tolerance test: kills 1 DataNode mid-workload and measures
   heartbeat detection time, recovery/re-replication time, and 100% SHA-256 integrity.
3. Scalability test: evaluates 2, 4, 8, and 16 DataNodes on fixed workload.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import hashlib
import json
import os
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import httpx
RESULTS_DIR = Path("benchmarks/results")
BYTES_PER_MB = 1_000_000


def _mean(values: list[float]) -> float:
    return statistics.fmean(values) if values else 0.0


def _percentile(values: list[float], percentile: float) -> float:
    """Return a linearly interpolated percentile without third-party packages."""
    if not values:
        return 0.0
    ordered = sorted(values)
    position = (len(ordered) - 1) * percentile / 100
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class LocalBenchmarkCluster:
    """Manages a temporary real TCP 1 Master + N DataNodes subprocess cluster."""

    def __init__(
        self,
        num_nodes: int,
        *,
        chunk_size: int = 256 * 1024,
        replication_factor: int = 2,
        heartbeat_interval: float = 1.0,
        heartbeat_timeout: float = 3.0,
        recovery_interval: float = 0.5,
    ) -> None:
        self.num_nodes = num_nodes
        self.chunk_size = chunk_size
        self.replication_factor = replication_factor
        self.heartbeat_interval = heartbeat_interval
        self.heartbeat_timeout = heartbeat_timeout
        self.recovery_interval = recovery_interval
        self.tmp_dir = tempfile.mkdtemp(prefix=f"dfsx_bench_{num_nodes}n_")
        self.master_port = _free_port()
        self.base_url = f"http://127.0.0.1:{self.master_port}"
        self.master_proc: subprocess.Popen[bytes] | None = None
        self.node_procs: dict[str, subprocess.Popen[bytes]] = {}

    def start(self) -> None:
        env = os.environ.copy()
        m_env = env.copy()
        m_env["DFSX_HTTP_HOST"] = "127.0.0.1"
        m_env["DFSX_HTTP_PORT"] = str(self.master_port)
        m_env["DFSX_MASTER_DATA_DIR"] = os.path.join(self.tmp_dir, "master")
        m_env["DFSX_CHUNK_SIZE"] = str(self.chunk_size)
        m_env["DFSX_REPLICATION_FACTOR"] = str(self.replication_factor)
        m_env["DFSX_HEARTBEAT_INTERVAL"] = str(self.heartbeat_interval)
        m_env["DFSX_HEARTBEAT_TIMEOUT"] = str(self.heartbeat_timeout)
        m_env["DFSX_RECOVERY_INTERVAL"] = str(self.recovery_interval)
        m_env["DFSX_MAX_RECOVERY_CONCURRENCY"] = "16"

        self.master_proc = subprocess.Popen(
            [sys.executable, "-m", "src.master.main"],
            env=m_env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        deadline = time.monotonic() + 20.0
        with httpx.Client(trust_env=False) as probe:
            while time.monotonic() < deadline:
                try:
                    if probe.get(f"{self.base_url}/health", timeout=1.0).status_code == 200:
                        break
                except Exception:
                    time.sleep(0.1)
            else:
                raise RuntimeError("Master failed to start during benchmark setup")

            for i in range(1, self.num_nodes + 1):
                port = _free_port()
                nid = f"datanode-{i}"
                d_env = env.copy()
                d_env["DFSX_NODE_ID"] = nid
                d_env["DFSX_ADVERTISE_HOST"] = "127.0.0.1"
                d_env["DFSX_DATANODE_HOST"] = "127.0.0.1"
                d_env["DFSX_DATANODE_PORT"] = str(port)
                d_env["DFSX_MASTER_URL"] = self.base_url
                d_env["DFSX_DATA_DIR"] = os.path.join(self.tmp_dir, nid)
                d_env["DFSX_HEARTBEAT_INTERVAL"] = str(self.heartbeat_interval)
                self.node_procs[nid] = subprocess.Popen(
                    [sys.executable, "-m", "src.datanode.main"],
                    env=d_env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )

            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                try:
                    st = probe.get(f"{self.base_url}/api/cluster/status", timeout=2.0).json()
                    if st["online_nodes"] == self.num_nodes:
                        return
                except Exception:
                    pass
                time.sleep(0.15)
        raise RuntimeError(f"Only partial DataNodes registered for N={self.num_nodes}")

    def kill_node(self, node_id: str) -> None:
        proc = self.node_procs.get(node_id)
        if proc and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    def stop(self) -> None:
        for proc in list(self.node_procs.values()):
            if proc.poll() is None:
                proc.terminate()
        if self.master_proc and self.master_proc.poll() is None:
            self.master_proc.terminate()
        for proc in list(self.node_procs.values()) + ([self.master_proc] if self.master_proc else []):
            try:
                proc.wait(timeout=4)
            except subprocess.TimeoutExpired:
                proc.kill()
        shutil.rmtree(self.tmp_dir, ignore_errors=True)


def _generate_dataset(num_files: int, file_size_bytes: int) -> list[tuple[str, bytes, str]]:
    """Generate deterministic payload dataset with exact total byte count."""
    items: list[tuple[str, bytes, str]] = []
    block = (b"DFSX-BENCHMARK-DATA-PATTERN-0123456789ABCDEF" * ((file_size_bytes // 44) + 2))
    for i in range(num_files):
        prefix = f"file-{i:03d}-".encode("ascii")
        payload = (prefix + block)[:file_size_bytes]
        items.append((f"bench_{i:03d}.bin", payload, hashlib.sha256(payload).hexdigest()))
    return items


async def _run_upload_download_batch(
    base_url: str,
    dataset: list[tuple[str, bytes, str]],
    concurrency: int,
) -> dict[str, Any]:
    total_mb = sum(len(p) for _, p, _ in dataset) / BYTES_PER_MB
    limits = httpx.Limits(max_connections=max(32, concurrency * 4), max_keepalive_connections=32)

    async with httpx.AsyncClient(
        base_url=base_url,
        timeout=60.0,
        limits=limits,
        trust_env=False,
    ) as client:
        sem = asyncio.Semaphore(concurrency)
        upload_latencies: list[float] = []
        uploaded_ids: list[tuple[str, str]] = []

        async def _upload_one(name: str, payload: bytes, expected_sha: str) -> None:
            async with sem:
                t0 = time.perf_counter()
                resp = await client.post(
                    "/api/files/upload",
                    files={"file": (name, payload, "application/octet-stream")},
                )
                resp.raise_for_status()
                upload_latencies.append((time.perf_counter() - t0) * 1000.0)
                uploaded_ids.append((resp.json()["file"]["file_id"], expected_sha))

        t_up0 = time.perf_counter()
        await asyncio.gather(*(_upload_one(n, p, s) for n, p, s in dataset))
        up_elapsed = time.perf_counter() - t_up0

        download_latencies: list[float] = []

        async def _download_one(file_id: str, expected_sha: str) -> None:
            async with sem:
                t0 = time.perf_counter()
                resp = await client.get(f"/api/files/{file_id}/download")
                resp.raise_for_status()
                download_latencies.append((time.perf_counter() - t0) * 1000.0)
                assert hashlib.sha256(resp.content).hexdigest() == expected_sha

        t_dl0 = time.perf_counter()
        await asyncio.gather(*(_download_one(fid, sha) for fid, sha in uploaded_ids))
        dl_elapsed = time.perf_counter() - t_dl0

        # Cleanup files between runs so next run measures a fresh cluster
        await asyncio.gather(*(client.delete(f"/api/files/{fid}") for fid, _ in uploaded_ids))

    return {
        "files_count": len(dataset),
        "total_mb": round(total_mb, 2),
        "concurrency": concurrency,
        "upload": {
            "total_time_sec": round(up_elapsed, 4),
            "throughput_mb_s": round(total_mb / up_elapsed, 3),
            "throughput_files_s": round(len(dataset) / up_elapsed, 3),
            "mean_latency_ms": round(_mean(upload_latencies), 2),
            "p95_latency_ms": round(_percentile(upload_latencies, 95), 2),
        },
        "download": {
            "total_time_sec": round(dl_elapsed, 4),
            "throughput_mb_s": round(total_mb / dl_elapsed, 3),
            "throughput_files_s": round(len(dataset) / dl_elapsed, 3),
            "mean_latency_ms": round(_mean(download_latencies), 2),
            "p95_latency_ms": round(_percentile(download_latencies, 95), 2),
        },
    }


async def _measure_heartbeat_ping_latency(base_url: str) -> float:
    latencies: list[float] = []
    async with httpx.AsyncClient(base_url=base_url, timeout=10.0, trust_env=False) as client:
        for _ in range(20):
            t0 = time.perf_counter()
            r = await client.get("/api/cluster/status")
            r.raise_for_status()
            latencies.append((time.perf_counter() - t0) * 1000.0)
    return round(_mean(latencies), 2)


async def _run_fault_tolerance_experiment(cluster: LocalBenchmarkCluster) -> dict[str, Any]:
    dataset = _generate_dataset(20, 500_000)  # 20 files = 10 decimal MB
    uploaded: list[tuple[str, str]] = []
    async with httpx.AsyncClient(base_url=cluster.base_url, timeout=30.0, trust_env=False) as client:
        for name, payload, sha in dataset:
            r = await client.post("/api/files/upload", files={"file": (name, payload, "application/octet-stream")})
            r.raise_for_status()
            uploaded.append((r.json()["file"]["file_id"], sha))

        pre_events = (await client.get("/api/cluster/events?limit=200")).json()["events"]
        max_event_id = max((e["id"] for e in pre_events), default=0)

        # Inject node failure on datanode-2
        t_kill_ms = int(time.time() * 1000)
        cluster.kill_node("datanode-2")

        # Verify continuous downloads remain 100% intact during and after failover
        verified_downloads = 0
        for fid, expected_sha in uploaded:
            dl = await client.get(f"/api/files/{fid}/download")
            dl.raise_for_status()
            if hashlib.sha256(dl.content).hexdigest() == expected_sha:
                verified_downloads += 1

        detection_time_sec: float | None = None
        recovery_time_sec: float | None = None
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            st = (await client.get("/api/cluster/status")).json()
            current_events = (await client.get("/api/cluster/events?limit=1000")).json()["events"]
            new_events = [e for e in current_events if e["id"] > max_event_id]
            offline_event = next((e for e in new_events if e["event_type"] == "NODE_OFFLINE"), None)
            completed_event = next((e for e in new_events if e["event_type"] == "RECOVERY_COMPLETED"), None)
            if detection_time_sec is None and offline_event is not None:
                detection_time_sec = max(0.0, (offline_event["timestamp_ms"] - t_kill_ms) / 1000)
            if completed_event is not None and st["offline_nodes"] >= 1 and st["under_replicated_chunks"] == 0:
                recovery_time_sec = max(0.0, (completed_event["timestamp_ms"] - t_kill_ms) / 1000)
                break
            await asyncio.sleep(0.1)

        events = (await client.get("/api/cluster/events?limit=1000")).json()["events"]
        new_events = [e for e in events if e["id"] > max_event_id]
        replicated_events = [e for e in new_events if e["event_type"] == "CHUNK_REPLICATED"]
        rec_completed = next((e for e in new_events if e["event_type"] == "RECOVERY_COMPLETED"), None)

        # Verify all files still pass SHA-256 after recovery
        post_verified = 0
        for fid, expected_sha in uploaded:
            dl = await client.get(f"/api/files/{fid}/download")
            dl.raise_for_status()
            if hashlib.sha256(dl.content).hexdigest() == expected_sha:
                post_verified += 1

    return {
        "files_tested": len(dataset),
        "total_mb": round(sum(len(payload) for _, payload, _ in dataset) / BYTES_PER_MB, 3),
        "killed_node": "datanode-2",
        "detection_time_sec": round(detection_time_sec, 3) if detection_time_sec is not None else None,
        "total_failover_recovery_sec": round(recovery_time_sec, 3) if recovery_time_sec is not None else None,
        "re_replication_exec_ms": rec_completed["duration_ms"] if rec_completed else None,
        "chunks_re_replicated": len(replicated_events),
        "integrity_during_failover_pct": round((verified_downloads / len(uploaded)) * 100.0, 2),
        "integrity_after_recovery_pct": round((post_verified / len(uploaded)) * 100.0, 2),
    }


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run DFS-X UAS KPT performance benchmarks.")
    parser.add_argument("--nodes-scale", nargs="+", type=int, default=[2, 4, 8, 16])
    parser.add_argument(
        "--target-url",
        type=str,
        default=None,
        help="Optional external Master URL (e.g. http://127.0.0.1:8000 for live Docker Compose cluster).",
    )
    parser.add_argument("--files", type=int, default=100, help="Number of files in --target-url mode (default: 100).")
    parser.add_argument("--size-kb", type=int, default=512, help="Per-file size in KB for --target-url mode.")
    parser.add_argument(
        "--concurrency",
        type=int,
        default=6,
        help="Parallel worker count for --target-url mode (default: 6).",
    )
    args = parser.parse_args()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    results: dict[str, Any] = {"timestamp": time.strftime("%Y-%m-%dT%H:%M:%S")}

    if args.target_url:
        target = args.target_url.rstrip("/")
        print(f"[Live Target] Benchmarking external DFS-X Master at {target} ...")
        with httpx.Client(trust_env=False) as probe:
            status = probe.get(f"{target}/api/cluster/status", timeout=10.0)
        status.raise_for_status()
        status_json = status.json()
        online_nodes = max(1, int(status_json.get("online_nodes", 1)))

        dataset = _generate_dataset(args.files, args.size_kb * 1000)
        rpc_latency_ms = asyncio.run(_measure_heartbeat_ping_latency(target))
        seq_res = asyncio.run(_run_upload_download_batch(target, dataset, concurrency=1))
        par_res = asyncio.run(_run_upload_download_batch(target, dataset, concurrency=args.concurrency))

        up_speedup = seq_res["upload"]["total_time_sec"] / par_res["upload"]["total_time_sec"]
        dl_speedup = seq_res["download"]["total_time_sec"] / par_res["download"]["total_time_sec"]

        live_report = {
            "source_mode": "live_external_cluster",
            "size_unit": "decimal_MB",
            "timestamp": results["timestamp"],
            "dataset_size_bytes": sum(len(payload) for _, payload, _ in dataset),
            "target_url": target,
            "cluster_status": status_json,
            "master_api_latency_ms": rpc_latency_ms,
            "sequential": seq_res,
            "parallel": par_res,
            "upload_speedup": round(up_speedup, 3),
            "upload_efficiency": round(up_speedup / online_nodes, 3),
            "download_speedup": round(dl_speedup, 3),
            "download_efficiency": round(dl_speedup / online_nodes, 3),
        }
        live_json = RESULTS_DIR / "docker_live.json"
        live_json.write_text(json.dumps(live_report, indent=2), encoding="utf-8")
        print(f"Live benchmark finished cleanly! Saved to: {live_json}")
        return

    # ------------------------------------------------------------------
    # Experiment 1 & 2: 1 Master + 3 DataNodes (100 files = 50 MB + Fault Tolerance)
    # ------------------------------------------------------------------
    print("[1/3] Starting 1 Master + 3 DataNodes cluster for 100 files (50 MB) benchmark...")
    cluster3 = LocalBenchmarkCluster(num_nodes=3, chunk_size=256 * 1024, replication_factor=2)
    try:
        cluster3.start()
        dataset_50mb = _generate_dataset(100, 500_000)  # 100 * 500,000 bytes = 50 decimal MB
        rpc_latency_ms = asyncio.run(_measure_heartbeat_ping_latency(cluster3.base_url))

        print("  -> Running Sequential baseline (100 files, 50 MB, concurrency=1)...")
        seq_res = asyncio.run(_run_upload_download_batch(cluster3.base_url, dataset_50mb, concurrency=1))

        print("  -> Running Parallel workload (100 files, 50 MB, concurrency=6)...")
        par_res = asyncio.run(_run_upload_download_batch(cluster3.base_url, dataset_50mb, concurrency=6))

        up_speedup = seq_res["upload"]["total_time_sec"] / par_res["upload"]["total_time_sec"]
        dl_speedup = seq_res["download"]["total_time_sec"] / par_res["download"]["total_time_sec"]
        up_eff = up_speedup / 3.0
        dl_eff = dl_speedup / 3.0

        results["exp1_100_files_50mb"] = {
            "nodes": 3,
            "dataset_size_bytes": sum(len(payload) for _, payload, _ in dataset_50mb),
            "size_unit": "decimal_MB",
            "source_mode": "local_multiprocess_tcp_not_docker",
            "replication_factor": 2,
            "chunk_size_kb": 256,
            "master_api_latency_ms": rpc_latency_ms,
            "sequential": seq_res,
            "parallel": par_res,
            "upload_speedup": round(up_speedup, 3),
            "upload_efficiency": round(up_eff, 3),
            "download_speedup": round(dl_speedup, 3),
            "download_efficiency": round(dl_eff, 3),
        }

        print("[2/3] Running Fault Tolerance test (killing datanode-2)...")
        fault_res = asyncio.run(_run_fault_tolerance_experiment(cluster3))
        results["exp2_fault_tolerance"] = fault_res
    finally:
        cluster3.stop()

    # ------------------------------------------------------------------
    # Experiment 3: Scalability (P = 2, 4, 8, 16 DataNodes)
    # ------------------------------------------------------------------
    print("[3/3] Running Scalability test across", args.nodes_scale, "DataNodes...")
    scale_dataset = _generate_dataset(48, 500_000)  # 48 files = 24 decimal MB fixed workload

    # Sequential single-worker baseline for strong-scaling speedup reference
    cluster_base = LocalBenchmarkCluster(num_nodes=2, chunk_size=256 * 1024, replication_factor=2)
    try:
        cluster_base.start()
        base_seq = asyncio.run(_run_upload_download_batch(cluster_base.base_url, scale_dataset, concurrency=1))
        t_seq_up_scale = base_seq["upload"]["total_time_sec"]
        t_seq_dl_scale = base_seq["download"]["total_time_sec"]
    finally:
        cluster_base.stop()

    scale_rows: list[dict[str, Any]] = []
    for p_nodes in args.nodes_scale:
        print(f"  -> Benchmarking P = {p_nodes} DataNodes...")
        c_scale = LocalBenchmarkCluster(
            num_nodes=p_nodes,
            chunk_size=256 * 1024,
            replication_factor=2,
            heartbeat_interval=1.5,
            heartbeat_timeout=6.0,
        )
        try:
            c_scale.start()
            # Scale client concurrency proportionally up to 16 concurrent workers
            conc = min(16, max(2, p_nodes))
            par = asyncio.run(_run_upload_download_batch(c_scale.base_url, scale_dataset, concurrency=conc))
            up_s = t_seq_up_scale / par["upload"]["total_time_sec"]
            dl_s = t_seq_dl_scale / par["download"]["total_time_sec"]
            scale_rows.append(
                {
                    "nodes": p_nodes,
                    "concurrency": conc,
                    "workload_mb": par["total_mb"],
                    "upload_time_sec": par["upload"]["total_time_sec"],
                    "upload_throughput_mb_s": par["upload"]["throughput_mb_s"],
                    "upload_speedup": round(up_s, 3),
                    "upload_efficiency": round(up_s / p_nodes, 3),
                    "download_time_sec": par["download"]["total_time_sec"],
                    "download_throughput_mb_s": par["download"]["throughput_mb_s"],
                    "download_speedup": round(dl_s, 3),
                    "download_efficiency": round(dl_s / p_nodes, 3),
                }
            )
        finally:
            c_scale.stop()

    results["source_mode"] = "local_multiprocess_tcp_not_docker"
    results["size_unit"] = "decimal_MB"
    results["exp3_scalability"] = {
        "workload_files": len(scale_dataset),
        "workload_mb": round(sum(len(p) for _, p, _ in scale_dataset) / BYTES_PER_MB, 2),
        "seq_baseline_upload_sec": t_seq_up_scale,
        "seq_baseline_download_sec": t_seq_dl_scale,
        "runs": scale_rows,
    }

    latest_json = RESULTS_DIR / "latest.json"
    latest_json.write_text(json.dumps(results, indent=2), encoding="utf-8")

    # Export flat CSV tables for easy inspection
    exp1 = results["exp1_100_files_50mb"]
    _write_csv(
        RESULTS_DIR / "exp1_100files_50mb.csv",
        [
            {
                "mode": "Sequential (1 worker)",
                "timestamp": results["timestamp"],
                "source_mode": results["source_mode"],
                "size_unit": results["size_unit"],
                "dataset_bytes": exp1["dataset_size_bytes"],
                "nodes": exp1["nodes"],
                "workers": exp1["sequential"]["concurrency"],
                "upload_time_s": exp1["sequential"]["upload"]["total_time_sec"],
                "upload_mb_s": exp1["sequential"]["upload"]["throughput_mb_s"],
                "upload_files_s": exp1["sequential"]["upload"]["throughput_files_s"],
                "upload_lat_ms": exp1["sequential"]["upload"]["mean_latency_ms"],
                "upload_p95_ms": exp1["sequential"]["upload"]["p95_latency_ms"],
                "download_time_s": exp1["sequential"]["download"]["total_time_sec"],
                "download_mb_s": exp1["sequential"]["download"]["throughput_mb_s"],
                "download_files_s": exp1["sequential"]["download"]["throughput_files_s"],
                "download_lat_ms": exp1["sequential"]["download"]["mean_latency_ms"],
                "download_p95_ms": exp1["sequential"]["download"]["p95_latency_ms"],
                "upload_speedup": 1.0,
                "download_speedup": 1.0,
                "upload_efficiency": round(1.0 / exp1["nodes"], 3),
                "download_efficiency": round(1.0 / exp1["nodes"], 3),
            },
            {
                "mode": "Parallel (3 DataNodes)",
                "timestamp": results["timestamp"],
                "source_mode": results["source_mode"],
                "size_unit": results["size_unit"],
                "dataset_bytes": exp1["dataset_size_bytes"],
                "nodes": exp1["nodes"],
                "workers": exp1["parallel"]["concurrency"],
                "upload_time_s": exp1["parallel"]["upload"]["total_time_sec"],
                "upload_mb_s": exp1["parallel"]["upload"]["throughput_mb_s"],
                "upload_files_s": exp1["parallel"]["upload"]["throughput_files_s"],
                "upload_lat_ms": exp1["parallel"]["upload"]["mean_latency_ms"],
                "upload_p95_ms": exp1["parallel"]["upload"]["p95_latency_ms"],
                "download_time_s": exp1["parallel"]["download"]["total_time_sec"],
                "download_mb_s": exp1["parallel"]["download"]["throughput_mb_s"],
                "download_files_s": exp1["parallel"]["download"]["throughput_files_s"],
                "download_lat_ms": exp1["parallel"]["download"]["mean_latency_ms"],
                "download_p95_ms": exp1["parallel"]["download"]["p95_latency_ms"],
                "upload_speedup": exp1["upload_speedup"],
                "download_speedup": exp1["download_speedup"],
                "upload_efficiency": exp1["upload_efficiency"],
                "download_efficiency": exp1["download_efficiency"],
            },
        ],
    )
    fault_csv_row = {
        "timestamp": results["timestamp"],
        "source_mode": results["source_mode"],
        "size_unit": results["size_unit"],
        **results["exp2_fault_tolerance"],
    }
    scale_csv_rows = [
        {"timestamp": results["timestamp"], "source_mode": results["source_mode"], "size_unit": results["size_unit"], **row}
        for row in scale_rows
    ]
    _write_csv(RESULTS_DIR / "exp2_fault_tolerance.csv", [fault_csv_row])
    _write_csv(RESULTS_DIR / "exp3_scalability.csv", scale_csv_rows)

    print("Benchmark finished cleanly! Saved to:", latest_json)


if __name__ == "__main__":
    main()
