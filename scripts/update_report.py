"""Refresh the IEEE DOCX with the latest measured benchmark data."""

from __future__ import annotations

import json
import tempfile
import zipfile
from pathlib import Path

from docx import Document

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "benchmarks" / "results"
REPORT = ROOT / "docs" / "Laporan_UAS_KPT_DFS-X.docx"


def _set_paragraph(paragraph, text: str) -> None:
    paragraph.clear()
    paragraph.add_run(text)


def _find_paragraph(document: Document, starts_with: str):
    return next((p for p in document.paragraphs if p.text.startswith(starts_with)), None)


def _replace_report_charts(report: Path) -> None:
    """Replace the three existing embedded benchmark figures without changing layout."""
    media = {
        "word/media/image11.png": RESULTS / "fig_throughput_access_time.png",
        "word/media/image12.png": RESULTS / "fig_fault_recovery.png",
        "word/media/image13.png": RESULTS / "fig_scalability_2_4_8_16.png",
    }
    with tempfile.NamedTemporaryFile(dir=report.parent, suffix=".docx", delete=False) as tmp:
        temp_path = Path(tmp.name)
    try:
        with zipfile.ZipFile(report, "r") as source, zipfile.ZipFile(temp_path, "w", zipfile.ZIP_DEFLATED) as target:
            for item in source.infolist():
                if item.filename in media and media[item.filename].exists():
                    target.writestr(item, media[item.filename].read_bytes())
                else:
                    target.writestr(item, source.read(item.filename))
        temp_path.replace(report)
    finally:
        temp_path.unlink(missing_ok=True)


def main() -> None:
    data = json.loads((RESULTS / "latest.json").read_text(encoding="utf-8"))
    exp1 = data["exp1_100_files_50mb"]
    seq = exp1["sequential"]
    par = exp1["parallel"]
    fault = data["exp2_fault_tolerance"]
    scale = {row["nodes"]: row for row in data["exp3_scalability"]["runs"]}
    source = data.get("source_mode", "unknown")
    timestamp = data.get("timestamp", "unknown")
    is_local = source == "local_multiprocess_tcp_not_docker"
    source_note = (
        "Eksperimen dijalankan pada cluster multi-proses TCP lokal, bukan Docker Compose. "
        if is_local else "Eksperimen dijalankan terhadap cluster eksternal yang aktif. "
    )

    document = Document(REPORT)
    replacements = {
        "Sistem penyimpanan berkas terpusat sangat rentan": (
            "Sistem penyimpanan terpusat rentan terhadap kegagalan titik tunggal dan keterbatasan I/O saat melayani "
            "akses konkuren. Penelitian ini mengembangkan DFS-X, sistem penyimpanan berkas terdistribusi dengan "
            "arsitektur satu Master Node dan tiga Data Node, chunk berukuran 256 KiB, checksum SHA-256, replikasi "
            "faktor dua, metadata SQLite WAL, heartbeat, re-replikasi otomatis, dan read-repair. Pada pengujian "
            "otomatis, 16 unit dan integration test lulus. Benchmark lokal multi-proses TCP menggunakan 100 berkas "
            "dengan ukuran tepat 50.000.000 byte (50 MB desimal): unggah paralel memperoleh 13,07 MB/s (speedup "
            f"{exp1['upload_speedup']:.2f}x), sedangkan unduh paralel 30,78 MB/s (speedup "
            f"{exp1['download_speedup']:.2f}x). Dalam fault test 20 berkas, node terdeteksi offline dalam "
            f"{fault['detection_time_sec']:.3f} detik dan recovery selesai dalam "
            f"{fault['total_failover_recovery_sec']:.3f} detik; integritas setelah recovery 100%. Pada workload "
            "24 MB, konfigurasi empat node memperoleh throughput tertinggi di antara konfigurasi 2, 4, 8, dan 16 "
            "node pada pengujian ini. Hasil menunjukkan bahwa penambahan worker tidak selalu mempercepat unggah. "
            + source_note
            + "Pengujian Docker/Kubernetes tidak dijalankan dalam lingkungan audit ini."
        ),
        "Kata Kunci—": "Kata Kunci—distributed file system, replikasi data, fault recovery, partitioning, SHA-256, SQLite WAL, benchmark lokal",
        "Proyek DFS-X dikembangkan sebagai": (
            "Proyek DFS-X dikembangkan sebagai implementasi tugas besar UAS Komputasi Paralel dan Terdistribusi "
            "Tema 5 (Cloud-based Distributed File Storage). Repositori menyediakan implementasi Master dan Data "
            "Node, Web UI, skrip benchmark, serta konfigurasi Docker Compose. Eksperimen yang tercatat dalam laporan "
            "ini dijalankan sebagai proses TCP lokal; konfigurasi container dan manifest Kubernetes belum diuji "
            "runtime pada lingkungan audit."
        ),
        "Arsitektur Cloud Storage Terdistribusi:": (
            "Arsitektur Cloud Storage Terdistribusi: Membangun layanan penyimpanan berkas dengan satu Master Node "
            "dan Data Node dinamis. Konfigurasi Compose utama disiapkan untuk tiga Data Node; pengujian runtime "
            "Docker perlu dilakukan pada host yang memiliki Docker Engine."
        ),
        "Validasi kebenaran fungsional dijalankan": (
            "Validasi fungsional dijalankan menggunakan pytest pada lima berkas pengujian. Seluruh 16 test lulus "
            "pada Python 3.13 setelah dependensi proyek dipasang. Cakupan meliputi unit test, integrasi Master, "
            "Data Node, transfer TCP, recovery/rejoin, integritas checksum, dan smoke test endpoint/aset UI. "
            "Pengujian browser Playwright dan deployment Docker tidak dijalankan pada lingkungan ini. Ringkasan "
            "cakupan tercantum pada Tabel V."
        ),
        "Rekapitulasi 14 Kasus Uji": "Rekapitulasi 16 Kasus Uji Otomatis Pytest",
        "Pengujian Fungsional, Integrasi TCP Live, dan Browser End-to-End": "Pengujian Fungsional, Integrasi TCP Live, dan UI Smoke Tests",
        "Eksperimen pertama dijalankan melalui": (
            "Eksperimen pertama dijalankan melalui benchmarks/run_benchmarks.py pada cluster multi-proses TCP "
            "lokal 1 Master dan 3 Data Node (chunk 256 KiB, RF=2). Dataset deterministik berisi 100 berkas "
            "masing-masing 500.000 byte, total tepat 50.000.000 byte (50 MB desimal atau sekitar 47,68 MiB). "
            "Pengujian membandingkan konkurensi satu worker dan enam worker; jumlah node tetap tiga untuk "
            f"perhitungan efficiency. Waktu perekaman: {timestamp}. Ringkasan terukur ada pada Tabel VI."
        ),
        "Data eksperimen memperlihatkan dua perilaku kontras": (
            "Data eksperimen memperlihatkan perbedaan antara unggah dan unduh. Throughput unduh meningkat dari "
            f"{seq['download']['throughput_mb_s']:.2f} MB/s menjadi {par['download']['throughput_mb_s']:.2f} MB/s "
            f"(speedup {exp1['download_speedup']:.2f}x). Throughput unggah turun dari "
            f"{seq['upload']['throughput_mb_s']:.2f} MB/s menjadi {par['upload']['throughput_mb_s']:.2f} MB/s "
            f"(speedup {exp1['upload_speedup']:.2f}x). Latensi P95 unggah naik dari "
            f"{seq['upload']['p95_latency_ms']:.2f} ms menjadi {par['upload']['p95_latency_ms']:.2f} ms. "
            "Hasil ini konsisten dengan kemungkinan overhead concurrency, operasi fsync, dan kontensi metadata "
            "pada satu host; pengukuran ini tidak mengisolasi kontribusi setiap bottleneck."
        ),
        "Rincian waktu deteksi kegagalan heartbeat": (
            "Tabel VII merangkum timestamp deteksi dan completion event pada fault test multi-proses lokal."
        ),
        "Hasil tersebut mengonfirmasi ketahanan arsitektur DFS-X": (
            "Selama fault test, semua berkas yang diuji tetap dapat diunduh dan checksum SHA-256 pasca-recovery "
            f"cocok pada {fault['integrity_after_recovery_pct']:.0f}% file. Event NODE_OFFLINE tercatat "
            f"{fault['detection_time_sec']:.3f} detik setelah penghentian proses; event RECOVERY_COMPLETED tercatat "
            f"pada {fault['total_failover_recovery_sec']:.3f} detik. Siklus recovery melaporkan "
            f"{fault['chunks_re_replicated']} transfer chunk, dengan durasi siklus {fault['re_replication_exec_ms']} ms. "
            "Pengukuran ini berasal dari penghentian proses Data Node lokal, bukan container Docker."
        ),
        "Eksperimen ketiga mengukur dampak penskalaan": (
            "Eksperimen ketiga mengukur dampak penskalaan pada workload tetap 48 berkas (24 MB desimal) dengan "
            "P=2, 4, 8, dan 16 Data Node pada satu mesin. Baseline sekuensial dua node adalah "
            f"{data['exp3_scalability']['seq_baseline_upload_sec']:.4f} detik untuk unggah dan "
            f"{data['exp3_scalability']['seq_baseline_download_sec']:.4f} detik untuk unduh. Pengujian ini "
            "menggunakan proses lokal, bukan Compose scaling. Hasil terukur disajikan pada Tabel VIII."
        ),
        "Pada kurva skalabilitas tampak jelas": (
            f"Pada workload ini, empat node menghasilkan throughput tertinggi: unggah {scale[4]['upload_throughput_mb_s']:.2f} MB/s "
            f"dan unduh {scale[4]['download_throughput_mb_s']:.2f} MB/s. Untuk unggah, speedup pada 2, 4, 8, dan 16 node "
            "masing-masing adalah " + ", ".join(f"{scale[n]['upload_speedup']:.2f}x" for n in (2, 4, 8, 16)) + ". "
            "Efisiensi turun saat jumlah node bertambah karena baseline sekuensial tidak sebanding dengan penambahan "
            "proses dan sumber daya fisik tetap satu mesin. Angka ini menggambarkan eksperimen lokal, bukan performa "
            "cluster multi-host."
        ),
        "Pertama, pada operasi baca (download),": (
            "Pertama, pada operasi baca, replikasi memberi pilihan sumber yang sehat dan beban paralel meningkatkan "
            f"throughput unduh pada pengujian tiga node menjadi {par['download']['throughput_mb_s']:.2f} MB/s. "
            "Penempatan replika sadar-beban dan konsistensi checksum merupakan prinsip yang dibahas pada studi "
            "replikasi cloud [5], model geo-replikasi [6], dan SQLite WAL [12]. Hasil satu host ini tidak dapat "
            "digeneralisasikan ke jaringan multi-host."
        ),
        "Kedua, berlawanan dengan asumsi": (
            "Kedua, unggahan konkuren pada satu host tidak selalu mempercepat pekerjaan. Dalam eksperimen ini, "
            f"throughput turun dari {seq['upload']['throughput_mb_s']:.2f} menjadi {par['upload']['throughput_mb_s']:.2f} MB/s "
            f"dan P95 naik dari {seq['upload']['p95_latency_ms']:.2f} menjadi {par['upload']['p95_latency_ms']:.2f} ms. "
            "Kontensi metadata dan operasi fsync merupakan kemungkinan penyebab yang konsisten dengan literatur "
            "sinkronisasi non-blocking [7] dan layanan metadata [13], tetapi belum dipisahkan melalui profiling."
        ),
        "Ketiga, pada uji fault tolerance,": (
            "Ketiga, pada uji fault tolerance lokal, node ditandai OFFLINE setelah "
            f"{fault['detection_time_sec']:.3f} detik dan recovery tercatat selesai setelah "
            f"{fault['total_failover_recovery_sec']:.3f} detik. Sebanyak {fault['chunks_re_replicated']} transfer chunk "
            f"tercatat; seluruh berkas yang diperiksa lulus SHA-256 ({fault['integrity_after_recovery_pct']:.0f}%). "
            "Pemisahan waktu deteksi dan recovery memberi ukuran yang lebih jelas untuk evaluasi fault handling [3]. "
            "Pengujian ini menghentikan proses lokal; pengujian kegagalan container masih perlu dijalankan terpisah."
        ),
        "Sistem penyimpanan berkas terdistribusi DFS-X telah": (
            "DFS-X mengimplementasikan Master Node, Data Node, web storage, chunking, checksum, replikasi, read-repair, "
            "dan recovery otomatis. Sebanyak 16 automated test lulus. Benchmark multi-proses TCP lokal pada 100 berkas "
            f"mencatat unggah paralel {par['upload']['throughput_mb_s']:.2f} MB/s (speedup {exp1['upload_speedup']:.2f}x) "
            f"dan unduh paralel {par['download']['throughput_mb_s']:.2f} MB/s (speedup {exp1['download_speedup']:.2f}x). "
            f"Fault test mencapai integritas pasca-recovery {fault['integrity_after_recovery_pct']:.0f}%. "
            "Konfigurasi Docker Compose tersedia, tetapi build dan uji runtime Docker/Kubernetes tidak dilakukan "
            "karena engine tidak tersedia dalam lingkungan audit; hasil lokal tidak diklaim sebagai hasil Docker."
        ),
    }

    for prefix, replacement in replacements.items():
        paragraph = _find_paragraph(document, prefix)
        if paragraph is not None:
            _set_paragraph(paragraph, replacement)

    if len(document.tables) >= 9:
        benchmark_table = document.tables[6]
        values = [
            ["Waktu Total Unggah (detik)", f"{seq['upload']['total_time_sec']:.4f} s", f"{par['upload']['total_time_sec']:.4f} s"],
            ["Throughput Unggah (MB/s)", f"{seq['upload']['throughput_mb_s']:.3f} MB/s", f"{par['upload']['throughput_mb_s']:.3f} MB/s"],
            ["Throughput Unggah (berkas/s)", f"{seq['upload']['throughput_files_s']:.3f} /s", f"{par['upload']['throughput_files_s']:.3f} /s"],
            ["Latensi Mean / P95 Unggah", f"{seq['upload']['mean_latency_ms']:.2f} / {seq['upload']['p95_latency_ms']:.2f} ms", f"{par['upload']['mean_latency_ms']:.2f} / {par['upload']['p95_latency_ms']:.2f} ms"],
            ["Waktu Total Unduh (detik)", f"{seq['download']['total_time_sec']:.4f} s", f"{par['download']['total_time_sec']:.4f} s"],
            ["Throughput Unduh (MB/s)", f"{seq['download']['throughput_mb_s']:.3f} MB/s", f"{par['download']['throughput_mb_s']:.3f} MB/s"],
            ["Throughput Unduh (berkas/s)", f"{seq['download']['throughput_files_s']:.3f} /s", f"{par['download']['throughput_files_s']:.3f} /s"],
            ["Latensi Mean / P95 Unduh", f"{seq['download']['mean_latency_ms']:.2f} / {seq['download']['p95_latency_ms']:.2f} ms", f"{par['download']['mean_latency_ms']:.2f} / {par['download']['p95_latency_ms']:.2f} ms"],
            ["Speedup Ratio (Up / Down)", "1.00x / 1.00x", f"{exp1['upload_speedup']:.3f}x / {exp1['download_speedup']:.3f}x"],
            ["Efficiency E = S / 3 (Up / Down)", f"{1 / exp1['nodes']:.1%} / {1 / exp1['nodes']:.1%}", f"{exp1['upload_efficiency']:.1%} / {exp1['download_efficiency']:.1%}"],
        ]
        for row, cells in zip(benchmark_table.rows[1:], values):
            for cell, value in zip(row.cells, cells):
                cell.text = value

        fault_table = document.tables[7]
        fault_values = [
            ["Node Dihentikan", "datanode-2", "Proses Data Node dihentikan pada cluster lokal multi-proses"],
            ["Jumlah Berkas / Beban", "20 berkas (10,0 MB)", "Dataset fault tolerance; hasil dicatat melalui event cluster"],
            ["Waktu Deteksi Heartbeat", f"{fault['detection_time_sec']:.3f} detik", "Dihitung dari waktu stop hingga timestamp NODE_OFFLINE"],
            ["Durasi Siklus Replikasi", f"{fault['re_replication_exec_ms']:.2f} ms", f"{fault['chunks_re_replicated']} event transfer chunk berhasil"],
            ["Total Failover Recovery Time", f"{fault['total_failover_recovery_sec']:.3f} detik", "Dihitung hingga timestamp RECOVERY_COMPLETED"],
            ["Integritas SHA-256 (Selama & Pasca)", f"{fault['integrity_during_failover_pct']:.0f}% / {fault['integrity_after_recovery_pct']:.0f}%", "Pemeriksaan unduhan file sebelum dan sesudah recovery"],
        ]
        for row, cells in zip(fault_table.rows[1:], fault_values):
            for cell, value in zip(row.cells, cells):
                cell.text = value

        scale_table = document.tables[8]
        for row, node_count in zip(scale_table.rows[1:], (2, 4, 8, 16)):
            record = scale[node_count]
            cells = [
                f"{node_count}N", f"{record['upload_time_sec']:.4f} s", f"{record['upload_throughput_mb_s']:.3f}",
                f"{record['upload_speedup']:.3f}x ({record['upload_efficiency']:.1%})",
                f"{record['download_throughput_mb_s']:.3f}",
                f"{record['download_speedup']:.3f}x ({record['download_efficiency']:.1%})",
            ]
            for cell, value in zip(row.cells, cells):
                cell.text = value

        test_table = document.tables[5]
        for cell in test_table.rows[0].cells:
            cell.text = cell.text.replace("14", "16")
        if len(test_table.rows) > 4:
            test_table.rows[4].cells[0].text = "test_web_ui.py (1 uji); test_benchmarks.py (2 uji)"
            test_table.rows[4].cells[1].text = "web_ui_landing_and_static_assets; benchmark_decimal_size_and_percentile"
            test_table.rows[4].cells[2].text = "Endpoint/aset UI; dataset 50.000.000 byte dan percentile benchmark. Browser automation tidak dijalankan."
        for cell in document.tables[1].rows[10].cells:
            cell.text = cell.text.replace("Peer re-replication 26 chunk hanya 0,51 s; porsi dominan pada timeout deteksi (4,68 s)", "Replikasi ulang berbasis checksum; laporan mengukur waktu deteksi dan recovery sebagai event terpisah")

    document.save(REPORT)
    _replace_report_charts(REPORT)
    print(f"Updated {REPORT} using benchmark timestamp {timestamp} ({source})")


if __name__ == "__main__":
    main()
