"""Build a concise DFS-X slide deck from the latest benchmark artifacts."""

from __future__ import annotations

import json
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.util import Inches, Pt

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "benchmarks" / "results"
OUTPUT = ROOT / "docs" / "Presentasi_UAS_DFS-X.pptx"
NAVY = RGBColor(15, 23, 42)
BLUE = RGBColor(37, 99, 235)
TEAL = RGBColor(13, 148, 136)
PALE = RGBColor(241, 245, 249)
WHITE = RGBColor(255, 255, 255)
MUTED = RGBColor(100, 116, 139)


def add_text(slide, text: str, x: float, y: float, w: float, h: float, *, size: int = 22,
             color: RGBColor = NAVY, bold: bool = False, align=PP_ALIGN.LEFT) -> None:
    box = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    frame = box.text_frame
    frame.clear()
    frame.word_wrap = True
    frame.vertical_anchor = MSO_ANCHOR.MIDDLE
    for index, line in enumerate(text.split("\n")):
        paragraph = frame.paragraphs[0] if index == 0 else frame.add_paragraph()
        paragraph.text = line
        paragraph.alignment = align
        paragraph.font.name = "Aptos"
        paragraph.font.size = Pt(size)
        paragraph.font.bold = bold
        paragraph.font.color.rgb = color


def add_base(prs: Presentation, title: str, section: str) -> object:
    slide = prs.slides.add_slide(prs.slide_layouts[6])
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = WHITE
    band = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, prs.slide_width, Inches(0.16))
    band.fill.solid()
    band.fill.fore_color.rgb = BLUE
    band.line.fill.background()
    add_text(slide, section.upper(), 0.65, 0.35, 4, 0.3, size=10, color=TEAL, bold=True)
    add_text(slide, title, 0.65, 0.7, 12.0, 0.72, size=28, bold=True)
    add_text(slide, "DFS-X  •  Komputasi Paralel dan Terdistribusi", 0.65, 7.13, 11.5, 0.2, size=9, color=MUTED)
    return slide


def add_bullets(slide, lines: list[str], x: float = 0.9, y: float = 1.8, w: float = 11.4,
                size: int = 21) -> None:
    for index, line in enumerate(lines):
        top = y + index * 0.86
        dot = slide.shapes.add_shape(MSO_SHAPE.OVAL, Inches(x), Inches(top + 0.24), Inches(0.13), Inches(0.13))
        dot.fill.solid()
        dot.fill.fore_color.rgb = TEAL if index % 2 else BLUE
        dot.line.fill.background()
        add_text(slide, line, x + 0.28, top, w - 0.28, 0.65, size=size)


def add_metric(slide, label: str, value: str, x: float, y: float, *, color: RGBColor = BLUE) -> None:
    shape = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(3.5), Inches(1.35))
    shape.fill.solid()
    shape.fill.fore_color.rgb = PALE
    shape.line.color.rgb = RGBColor(226, 232, 240)
    add_text(slide, label, x + 0.18, y + 0.12, 3.15, 0.32, size=12, color=MUTED, bold=True)
    add_text(slide, value, x + 0.18, y + 0.48, 3.15, 0.68, size=25, color=color, bold=True)


def add_image(slide, path: Path, x: float, y: float, w: float, h: float) -> None:
    if path.exists():
        slide.shapes.add_picture(str(path), Inches(x), Inches(y), width=Inches(w), height=Inches(h))
    else:
        add_text(slide, f"Grafik belum tersedia: {path.name}", x, y, w, h, size=15, color=MUTED)


def main() -> None:
    data_path = RESULTS / "latest.json"
    data = json.loads(data_path.read_text(encoding="utf-8")) if data_path.exists() else {}
    exp1 = data.get("exp1_100_files_50mb", {})
    seq = exp1.get("sequential", {})
    par = exp1.get("parallel", {})
    fault = data.get("exp2_fault_tolerance", {})
    scale = data.get("exp3_scalability", {}).get("runs", [])
    source = data.get("source_mode", "Sumber data benchmark belum ditandai")

    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)

    slide = prs.slides.add_slide(prs.slide_layouts[6])
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = NAVY
    add_text(slide, "UAS • TEMA 5", 0.85, 0.9, 4, 0.4, size=15, color=TEAL, bold=True)
    add_text(slide, "DFS-X", 0.85, 1.75, 11.5, 1.1, size=54, color=WHITE, bold=True)
    add_text(slide, "Distributed File Storage System\ndengan Replication dan Fault Recovery", 0.9, 3.0, 10.9, 1.45, size=30, color=WHITE)
    add_text(slide, "Komputasi Paralel dan Terdistribusi  •  Informatika", 0.9, 5.65, 11, 0.55, size=18, color=RGBColor(203, 213, 225))
    add_text(slide, "Muhammad Omar Zizhar Ramadhan  •  247006111164\nFarrel Fernaldy Putra Zaeni  •  247006111138\nRipki Maulana  •  247006111139", 0.9, 6.25, 11.5, 0.8, size=12, color=RGBColor(203, 213, 225))

    slide = add_base(prs, "Latar Belakang", "01 • Masalah")
    add_bullets(slide, ["Penyimpanan terpusat rentan menjadi titik kegagalan tunggal.",
                       "Berkas besar perlu dibagi dan ditempatkan pada beberapa node.",
                       "Replikasi dan checksum membantu menjaga ketersediaan serta integritas data."])

    slide = add_base(prs, "Tujuan Project", "02 • Sasaran")
    add_bullets(slide, ["Membangun layanan file storage berbasis Master dan Data Node.",
                       "Menguji chunking, replikasi, checksum, dan pemulihan node.",
                       "Mengukur throughput, waktu akses, speedup, efficiency, dan skalabilitas."])

    slide = add_base(prs, "Konsep Distributed File System", "03 • Konsep")
    add_bullets(slide, ["Metadata file dan chunk dikelola oleh Master.",
                       "Isi file disimpan sebagai chunk pada Data Node.",
                       "Lokasi replika dicatat agar download dapat memilih sumber yang sehat."])

    slide = add_base(prs, "Arsitektur DFS-X", "04 • Arsitektur")
    add_image(slide, RESULTS / "fig_architecture_dfsx.png", 1.25, 1.55, 10.8, 4.9)

    slide = add_base(prs, "Teknologi", "05 • Implementasi")
    add_bullets(slide, ["Python 3, FastAPI, HTTP/REST, dan Pydantic.",
                       "SQLite WAL untuk metadata; penyimpanan chunk pada disk Data Node.",
                       "Docker Compose, Web UI, pytest, dan skrip benchmark."])

    slide = add_base(prs, "Chunking, Checksum, dan Replikasi", "06 • Data Path")
    add_bullets(slide, ["Chunk default 256 KiB; tiap chunk dan file memiliki SHA-256.",
                       "Write menggunakan temporary file, flush/fsync, lalu os.replace.",
                       "Replication factor default 2; sumber replika diverifikasi sebelum transfer."])

    slide = add_base(prs, "Deteksi Gangguan dan Recovery", "07 • Fault Tolerance")
    add_bullets(slide, ["Heartbeat berkala memperbarui status dan telemetri Data Node.",
                       "Node melewati timeout ditandai OFFLINE; Master menyusun tugas re-replikasi.",
                       "Download memakai replika sehat dan dapat melakukan read-repair checksum."])

    slide = add_base(prs, "Web Cloud Storage", "08 • Antarmuka")
    add_image(slide, ROOT / "docs" / "screenshots" / "ui_1_landing.png", 1.05, 1.55, 7.5, 4.75)
    add_text(slide, "File manager\nInspector distribusi\nCluster monitoring\nBenchmark analytics", 9.0, 2.0, 3.2, 3.5, size=20, color=NAVY)

    slide = add_base(prs, "Benchmark 100 File / 50 MB", "09 • Hasil Eksperimen")
    if seq and par:
        add_metric(slide, "Sequential upload", f"{seq['upload']['throughput_mb_s']:.2f} MB/s", 0.9, 1.8, color=BLUE)
        add_metric(slide, "Parallel upload", f"{par['upload']['throughput_mb_s']:.2f} MB/s", 4.9, 1.8, color=TEAL)
        add_metric(slide, "Upload speedup", f"{exp1.get('upload_speedup', 0):.2f}×", 8.9, 1.8)
        add_image(slide, RESULTS / "fig_throughput_access_time.png", 2.5, 3.45, 8.4, 2.75)
    else:
        add_text(slide, "Belum ada hasil eksperimen utama.", 1.0, 2.2, 10, 1, size=24, color=MUTED)

    slide = add_base(prs, "Hasil Fault Tolerance", "10 • Hasil Eksperimen")
    if fault:
        add_metric(slide, "Waktu deteksi", f"{fault.get('detection_time_sec')} s", 0.9, 1.8, color=BLUE)
        add_metric(slide, "Waktu recovery", f"{fault.get('total_failover_recovery_sec')} s", 4.9, 1.8, color=TEAL)
        add_metric(slide, "Integritas pasca-recovery", f"{fault.get('integrity_after_recovery_pct')}%", 8.9, 1.8)
        add_image(slide, RESULTS / "fig_fault_recovery.png", 2.5, 3.55, 8.3, 2.75)
    else:
        add_text(slide, "Belum ada hasil fault tolerance.", 1.0, 2.2, 10, 1, size=24, color=MUTED)

    slide = add_base(prs, "Skalabilitas 2 / 4 / 8 / 16 Node", "11 • Hasil Eksperimen")
    add_image(slide, RESULTS / "fig_scalability_2_4_8_16.png", 2.0, 1.55, 9.5, 4.9)

    slide = add_base(prs, "Analisis Performa", "12 • Pembahasan")
    add_bullets(slide, ["Throughput dapat turun jika overhead concurrency melebihi paralelisme I/O.",
                       "Speedup dan efficiency dihitung dari waktu sekuensial dan paralel.",
                       f"Sumber data saat ini: {source}.",
                       "Hasil satu host tidak mewakili performa cluster multi-host."], size=19)

    slide = add_base(prs, "Kesimpulan dan Saran", "13 • Penutup")
    add_bullets(slide, ["DFS-X mengintegrasikan metadata, chunk storage, checksum, dan replika.",
                       "Recovery harus dibuktikan dengan penghentian node dan verifikasi unduhan.",
                       "Pengembangan berikutnya: uji Docker multi-host dan pengukuran berulang."], size=20)

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    prs.save(OUTPUT)
    print(f"Saved {OUTPUT}")


if __name__ == "__main__":
    main()
