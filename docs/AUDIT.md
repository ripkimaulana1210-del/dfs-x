# Audit Implementasi DFS-X

Audit awal dilakukan terhadap commit `9255375` (`main`, bersih pada awal pemeriksaan), file sumber, Docker/Compose, dokumentasi, artefak eksperimen, dan test suite. PDF soal resmi menetapkan 1 Master + 3 Data Node, chunking, replikasi, fault recovery, 100 file/50 MB, throughput/waktu akses, serta evaluasi skalabilitas 2/4/8/16 node. Isi PDF dipakai sebagai spesifikasi akademik; instruksi pengerjaan berasal dari permintaan pengguna.

Metadata judul pada 14 referensi yang memiliki DOI dicocokkan dengan rekaman Crossref. Referensi klasik tanpa DOI tetap dicantumkan sebagai landasan historis dan tidak dihitung sebagai publikasi lima tahun terakhir.

Status berikut membedakan pemeriksaan kode, hasil automated test, dan uji runtime. Lulus unit/integration test tidak membuktikan bahwa Docker atau eksperimen eksternal telah dijalankan.

| Kebutuhan | Status audit | Bukti / batasan |
| --- | --- | --- |
| Master mengelola metadata dan API berkas | Terverifikasi pada automated tests | `src/master/`; unit dan integration tests |
| Chunking, checksum SHA-256, atomic write Data Node | Terverifikasi pada automated tests | `src/common/hashing.py`, `src/datanode/storage.py`; Data Node tests |
| Replikasi antar Data Node dan fallback download | Terverifikasi pada automated tests | `src/master/service.py`, `src/datanode/app.py`; test fake transport dan TCP |
| Heartbeat, deteksi node offline, recovery, read-repair | Terverifikasi pada automated tests | Recovery, rejoin, checksum audit/heal tests |
| UI memanggil API Master | Tersedia; cakupan test terbatas | Implementasi di `src/web/`; test UI memeriksa endpoint dan aset statis |
| Topologi Compose 1 Master + 3 Data Node | Didefinisikan; runtime belum diverifikasi | Compose memiliki tiga identitas dan volume terpisah; Docker CLI/daemon tidak tersedia di sesi audit |
| Compose scaling 2/4/8/16 dengan identitas dinamis | Didefinisikan; runtime belum diverifikasi | Service memakai hostname unik dan volume anonim per replika; perlu dijalankan dengan Compose pada host Docker |
| Dataset 100 file / tepat 50 MB desimal | Teruji pada benchmark baru | 100 × 500.000 byte; 50 MB = 47,68 MiB; SHA-256 seluruh unduhan dicocokkan |
| Fault benchmark memisahkan detection dan recovery | Teruji pada benchmark multi-proses lokal | Menggunakan timestamp `NODE_OFFLINE` dan `RECOVERY_COMPLETED`; 100% integritas selama dan sesudah recovery |
| Hasil grafik dari data benchmark | Terverifikasi pada benchmark baru | `benchmarks/plot_results.py` membaca `latest.json`; grafik diekspor ulang |
| Benchmark tersimpan sebelum audit | Ada tetapi provenance historis belum dicatat memadai | Jangan menganggap CSV lama sebagai hasil Docker; file lama dipertahankan |
| Automated tests | Lulus | `python -m pytest -q`: 16 passed pada Python 3.13, dependencies sesuai `requirements.txt` |
| Build/health/persistensi/failure Docker | Tidak dapat diverifikasi | Docker CLI/daemon tidak terpasang/tersedia di environment ini |
| Laporan IEEE DOCX/PDF | Diselaraskan dan PDF dirender ulang dari DOCX | Angka diperbarui ke hasil benchmark terbaru; keterbatasan Docker disebut jelas |
| PPT dan skenario demo | Tersedia | 14 slide dan panduan demonstrasi maksimum 10 menit |

## Hasil benchmark lokal terbaru

Run pada `2026-12-03T06:34:22` memiliki `source_mode=local_multiprocess_tcp_not_docker`. Pada 100 file / 50 MB, throughput sequential vs parallel adalah 15,447 vs 13,065 MB/s untuk upload dan 13,963 vs 30,783 MB/s untuk download. Speedup masing-masing 0,846× dan 2,205×. Fault test mengukur deteksi 2,883 detik, recovery 3,166 detik, 24 transfer chunk, dan integritas SHA-256 100%. Pada konfigurasi 2/4/8/16 node untuk workload 24 MB, throughput tertinggi pada run ini muncul di 4 node (19,191 MB/s upload; 34,145 MB/s download). Variasi run satu host dan batas baseline dicatat pada JSON; angka ini bukan hasil Docker.

## Environment dan validasi

Baseline test run dengan Python host gagal saat koleksi karena `httpx` dan `pydantic` tidak terpasang. Setelah menginstal `requirements.txt` ke `.venv` lokal yang diabaikan Git, seluruh 14 test lulus. Docker, Docker Compose, LibreOffice, dan Microsoft Word tidak tersedia saat audit, sehingga image build, deployment container, demo kegagalan container, dan ekspor PDF DOCX tidak dapat divalidasi di mesin ini.
