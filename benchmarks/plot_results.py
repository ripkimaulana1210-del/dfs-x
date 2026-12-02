"""Generate publication-quality Matplotlib charts and architecture diagram from benchmark results."""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as patches

RESULTS_DIR = Path("benchmarks/results")


def plot_architecture_diagram(out_path: Path) -> None:
    fig, ax = plt.subplots(figsize=(8.2, 4.6), dpi=300)
    ax.set_xlim(0, 10)
    ax.set_ylim(0, 6)
    ax.axis("off")

    def _box(x: float, y: float, w: float, h: float, title: str, sub: str, fc: str, ec: str) -> None:
        rect = patches.FancyBboxPatch(
            (x, y), w, h, boxstyle="round,pad=0.12,rounding_size=0.15", facecolor=fc, edgecolor=ec, linewidth=1.5
        )
        ax.add_patch(rect)
        ax.text(x + w / 2, y + h * 0.62, title, ha="center", va="center", fontsize=9.5, fontweight="bold", color="#0f172a")
        ax.text(x + w / 2, y + h * 0.30, sub, ha="center", va="center", fontsize=7.6, color="#334155")

    _box(0.5, 4.4, 2.6, 1.0, "Web UI & Benchmark Client", "Browser / HTTP REST\n(:8000 /api/*)", "#eff6ff", "#2563eb")
    _box(3.7, 4.2, 2.8, 1.3, "Master / Coordinator Node", "FastAPI + SQLite WAL\nScheduler + Recovery Loop", "#eef2ff", "#1d4ed8")
    _box(7.1, 4.4, 2.4, 1.0, "Monitoring Stack", "GET /metrics\nPrometheus + Grafana", "#f0fdf4", "#16a34a")

    _box(0.6, 1.0, 2.5, 1.25, "DataNode 1", "Atomic Storage (:8001)\nVolume: datanode1_data", "#f8fafc", "#334155")
    _box(3.75, 1.0, 2.5, 1.25, "DataNode 2", "Atomic Storage (:8002)\nVolume: datanode2_data", "#f8fafc", "#334155")
    _box(6.9, 1.0, 2.5, 1.25, "DataNode 3", "Atomic Storage (:8003)\nVolume: datanode3_data", "#f8fafc", "#334155")

    ax.text(5.0, 0.32, "Docker Bridge Network (dfsx-net)  |  Chunk 256 KB  |  RF = 2  |  SHA-256 Verified", ha="center", fontsize=8, color="#475569")

    # Arrows
    ax.annotate("", xy=(3.65, 4.88), xytext=(3.15, 4.88), arrowprops=dict(arrowstyle="<->", color="#2563eb", lw=1.6))
    ax.annotate("", xy=(7.05, 4.88), xytext=(6.55, 4.88), arrowprops=dict(arrowstyle="<-", color="#16a34a", lw=1.5, ls="--"))

    for cx in (1.85, 5.0, 8.15):
        ax.annotate("", xy=(cx, 2.35), xytext=(5.1, 4.15), arrowprops=dict(arrowstyle="<->", color="#0f172a", lw=1.4))

    ax.annotate("", xy=(3.7, 1.6), xytext=(3.15, 1.6), arrowprops=dict(arrowstyle="<->", color="#d97706", lw=1.3, ls="--"))
    ax.annotate("", xy=(6.85, 1.6), xytext=(6.3, 1.6), arrowprops=dict(arrowstyle="<->", color="#d97706", lw=1.3, ls="--"))
    ax.text(5.0, 2.95, "Chunk Transfer & Heartbeat (2s)", ha="center", fontsize=7.8, color="#0f172a", bbox=dict(boxstyle="round,pad=0.2", fc="white", ec="#cbd5e1"))
    ax.text(5.0, 0.72, "Peer-to-Peer Re-Replication (POST /internal/replicate)", ha="center", fontsize=7.5, color="#b45309")

    plt.tight_layout()
    plt.savefig(out_path, dpi=300)
    plt.close(fig)


def plot_all(data: dict) -> None:
    plt.rcParams.update({"font.size": 9, "axes.grid": True, "grid.alpha": 0.3})
    exp1 = data["exp1_100_files_50mb"]
    exp2 = data["exp2_fault_tolerance"]
    exp3 = data["exp3_scalability"]

    # Figure 1: Architecture Diagram
    plot_architecture_diagram(RESULTS_DIR / "fig_architecture_dfsx.png")

    # Figure 2: 100 Files (50 MB) Throughput & Access Time
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(8.4, 3.6), dpi=300)
    labels = ["Upload\n(100 files)", "Download\n(100 files)"]
    x = [0, 1]
    w = 0.34

    seq_tp = [exp1["sequential"]["upload"]["throughput_mb_s"], exp1["sequential"]["download"]["throughput_mb_s"]]
    par_tp = [exp1["parallel"]["upload"]["throughput_mb_s"], exp1["parallel"]["download"]["throughput_mb_s"]]
    b1 = ax1.bar([i - w / 2 for i in x], seq_tp, width=w, label="Sekuensial (1 Worker)", color="#64748b")
    b2 = ax1.bar([i + w / 2 for i in x], par_tp, width=w, label="Paralel (3 DataNodes)", color="#2563eb")
    ax1.set_xticks(x, labels)
    ax1.set_ylabel("Throughput (MB/s)")
    ax1.set_title("Throughput 100 Berkas (50 MB)")
    ax1.legend(fontsize=8)
    ax1.bar_label(b1, fmt="%.1f", padding=2, fontsize=8)
    ax1.bar_label(b2, fmt="%.1f", padding=2, fontsize=8)
    ax1.set_ylim(0, max(seq_tp + par_tp) * 1.25)

    seq_t = [exp1["sequential"]["upload"]["total_time_sec"], exp1["sequential"]["download"]["total_time_sec"]]
    par_t = [exp1["parallel"]["upload"]["total_time_sec"], exp1["parallel"]["download"]["total_time_sec"]]
    b3 = ax2.bar([i - w / 2 for i in x], seq_t, width=w, label="Sekuensial (1 Worker)", color="#64748b")
    b4 = ax2.bar([i + w / 2 for i in x], par_t, width=w, label="Paralel (3 DataNodes)", color="#059669")
    ax2.set_xticks(x, labels)
    ax2.set_ylabel("Waktu Akses Total (detik)")
    ax2.set_title(f"Waktu Akses (Speedup Up={exp1['upload_speedup']:.2f}x, Down={exp1['download_speedup']:.2f}x)")
    ax2.legend(fontsize=8)
    ax2.bar_label(b3, fmt="%.2fs", padding=2, fontsize=8)
    ax2.bar_label(b4, fmt="%.2fs", padding=2, fontsize=8)
    ax2.set_ylim(0, max(seq_t + par_t) * 1.25)

    plt.tight_layout()
    plt.savefig(RESULTS_DIR / "fig_throughput_access_time.png", dpi=300)
    plt.close(fig)

    # Figure 3: Scalability (2, 4, 8, 16 DataNodes)
    runs = exp3["runs"]
    nodes = [str(r["nodes"]) for r in runs]
    up_tp = [r["upload_throughput_mb_s"] for r in runs]
    dl_tp = [r["download_throughput_mb_s"] for r in runs]
    up_sp = [r["upload_speedup"] for r in runs]
    dl_sp = [r["download_speedup"] for r in runs]
    up_ef = [r["upload_efficiency"] * 100.0 for r in runs]
    dl_ef = [r["download_efficiency"] * 100.0 for r in runs]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(8.4, 3.6), dpi=300)
    ax1.plot(nodes, up_tp, marker="o", lw=2, color="#2563eb", label="Upload Throughput")
    ax1.plot(nodes, dl_tp, marker="s", lw=2, color="#059669", label="Download Throughput")
    ax1.set_xlabel("Jumlah Data Node (P)")
    ax1.set_ylabel("Throughput (MB/s)")
    ax1.set_title("Skalabilitas Throughput (2, 4, 8, 16 Node)")
    ax1.legend(fontsize=8)
    for i, v in enumerate(up_tp):
        ax1.annotate(f"{v:.1f}", (nodes[i], v), textcoords="offset points", xytext=(0, 6), ha="center", fontsize=7.5)
    for i, v in enumerate(dl_tp):
        ax1.annotate(f"{v:.1f}", (nodes[i], v), textcoords="offset points", xytext=(0, -12), ha="center", fontsize=7.5)

    ax2.plot(nodes, up_sp, marker="o", lw=2, color="#7c3aed", label="Speedup Upload (x)")
    ax2.plot(nodes, dl_sp, marker="s", lw=2, color="#d97706", label="Speedup Download (x)")
    ax2_t = ax2.twinx()
    ax2_t.plot(nodes, up_ef, marker="^", lw=1.4, ls="--", color="#64748b", label="Efficiency Upload (%)")
    ax2_t.grid(False)
    ax2.set_xlabel("Jumlah Data Node (P)")
    ax2.set_ylabel("Speedup Ratio (S)")
    ax2_t.set_ylabel("Efficiency (%)")
    ax2.set_title("Speedup & Efficiency vs Jumlah Node")
    ax2.set_ylim(0, max(up_sp + dl_sp) * 1.28)
    lines1, labels1 = ax2.get_legend_handles_labels()
    lines2, labels2 = ax2_t.get_legend_handles_labels()
    ax2.legend(lines1 + lines2, labels1 + labels2, fontsize=7.2, loc="upper right")

    plt.tight_layout()
    plt.savefig(RESULTS_DIR / "fig_scalability_2_4_8_16.png", dpi=300)
    plt.close(fig)

    # Figure 4: Fault Tolerance Recovery Breakdown
    fig, ax = plt.subplots(figsize=(6.4, 3.2), dpi=300)
    total_s = exp2["total_failover_recovery_sec"]
    re_rep_s = round((exp2.get("re_replication_exec_ms") or 0.0) / 1000.0, 3)
    detect_s = max(0.0, round(total_s - re_rep_s, 3))
    cats = ["Heartbeat Failure\nDetection", f"Peer Re-Replication\n({exp2['chunks_re_replicated']} Chunks)", "Total Failover\nRecovery"]
    vals = [detect_s, re_rep_s, total_s]
    colors = ["#f59e0b", "#2563eb", "#059669"]
    bars = ax.bar(cats, vals, color=colors, width=0.5)
    ax.set_ylabel("Waktu (detik)")
    ax.set_title(
        f"Fault Tolerance (Kill datanode-2, {exp2['chunks_re_replicated']} Chunks Pulih, "
        f"Integritas {exp2['integrity_after_recovery_pct']:.0f}%)"
    )
    ax.bar_label(bars, fmt="%.2fs", padding=3, fontsize=8.5)
    ax.set_ylim(0, max(vals) * 1.28)
    plt.tight_layout()
    plt.savefig(RESULTS_DIR / "fig_fault_recovery.png", dpi=300)
    plt.close(fig)


def main() -> None:
    latest_path = RESULTS_DIR / "latest.json"
    data = json.loads(latest_path.read_text(encoding="utf-8"))
    plot_all(data)
    print("Plots generated in:", RESULTS_DIR)


if __name__ == "__main__":
    main()
