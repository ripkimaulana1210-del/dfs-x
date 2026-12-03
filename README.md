# DFS-X — Distributed File Storage System

DFS-X adalah implementasi sistem penyimpanan berkas terdistribusi untuk Tema 5 UAS Komputasi Paralel dan Terdistribusi. Master mengelola metadata dan penempatan, sedangkan Data Node menyimpan chunk dan melakukan replikasi peer-to-peer. Konfigurasi utama menjalankan satu Master dan tiga Data Node dengan Docker Compose.

## Arsitektur

```mermaid
flowchart TB
    Browser[Web UI / Benchmark Client] -->|REST :8000| Master[Master + SQLite WAL]
    Master <-->|heartbeat, metadata, chunk I/O| N1[Data Node 1 :8001]
    Master <-->|heartbeat, metadata, chunk I/O| N2[Data Node 2 :8001]
    Master <-->|heartbeat, metadata, chunk I/O| N3[Data Node 3 :8001]
    N1 <-->|peer replication| N2
    N2 <-->|peer replication| N3
    N1 <-->|peer replication| N3
```

Master memecah berkas menjadi chunk 256 KiB, menyimpan checksum SHA-256 pada metadata, dan menulis replika sesuai replication factor (default 2). Data Node menyimpan chunk melalui temporary file, `fsync`, dan `os.replace`. Master memeriksa heartbeat, memilih replika sehat saat download, melakukan read-repair ketika checksum tidak cocok, dan menjalankan re-replikasi otomatis untuk chunk yang kekurangan replika.

## Isi Repositori

- `src/master/`: API, metadata SQLite, scheduler, recovery, serta koordinasi upload dan download.
- `src/datanode/`: API internal, penyimpanan chunk, heartbeat, telemetri, dan replikasi.
- `src/common/`: konfigurasi, hashing, dan skema API.
- `src/web/`: file manager, pemeriksa distribusi chunk, monitoring, dan analitik benchmark.
- `monitoring/`: konfigurasi scrape Prometheus (`prometheus.yml`) dan dashboard Grafana otomatis (`grafana/provisioning/`).
- `benchmarks/`: runner eksperimen dan generator grafik. Data lama tetap tersedia; setiap hasil baru mencatat mode dan satuan ukuran.
- `scripts/`: launcher cluster multi-proses lokal.
- `tests/`: unit, integrasi, Data Node, dan UI.
- `docker-compose.yml`: stack utama 1 Master + 3 Data Node.
- `docker-compose.scale.yml`: stack untuk konfigurasi 2, 4, 8, dan 16 Data Node.

## Persyaratan dan Menjalankan

Untuk cluster container diperlukan Docker Engine dengan Docker Compose v2. Untuk pengembangan dan pengujian lokal diperlukan Python 3.11 atau lebih baru.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Untuk grafik dan dokumen presentasi/laporan, pasang paket opsional:

```powershell
python -m pip install matplotlib python-pptx python-docx
```

Jalankan cluster utama dan buka `http://localhost:8000/`:

```powershell
docker compose up -d --build
docker compose --profile monitoring up -d --build  # Opsional: aktifkan Prometheus (:9090) & Grafana (:3000)
docker compose ps
```

Dashboard, Swagger, status cluster, event, dan metrik Prometheus tersedia di `/`, `/docs`, `/api/cluster/status`, `/api/cluster/events`, dan `/metrics` (CPU, RAM, disk, chunk, serta throughput jaringan TX/RX per node). Hentikan Data Node untuk demonstrasi kegagalan dengan `docker compose stop datanode-2`; hidupkan kembali dengan `docker compose start datanode-2`.

Mode lokal menjalankan proses TCP terpisah, bukan Docker:

```powershell
python scripts/run_local_cluster.py --nodes 3 --clean
```

## API Utama

Dokumentasi OpenAPI interaktif tersedia di `http://localhost:8000/docs` saat Master berjalan, dan model request/response JSON lengkap didefinisikan pada `src/common/schemas.py`.

| Method | Endpoint | Fungsi |
| --- | --- | --- |
| `POST` | `/api/files/upload` | Unggah multipart pada field `file` |
| `GET` | `/api/files` | Daftar berkas dan status kesehatan |
| `GET` | `/api/files/{file_id}` | Metadata, checksum, chunk, dan replika |
| `GET` | `/api/files/{file_id}/download` | Unduh dan verifikasi berkas utuh |
| `DELETE` | `/api/files/{file_id}` | Hapus metadata dan seluruh replika |
| `GET` | `/api/cluster/status` | Status Master dan Data Node |
| `GET` | `/api/cluster/events` | Riwayat event cluster |
| `POST` | `/api/cluster/recover` | Jalankan satu siklus recovery |
| `POST` | `/api/cluster/verify` | Audit checksum dan perbaikan replika |

Endpoint internal Data Node meliputi `PUT/GET/DELETE /internal/chunks/{chunk_id}`, `POST /internal/replicate`, dan `POST /internal/verify`. Data Node membaca `DFSX_NODE_ID`, `DFSX_ADVERTISE_HOST`, `DFSX_DATANODE_PORT`, `DFSX_MASTER_URL`, `DFSX_DATA_DIR`, dan `DFSX_HEARTBEAT_INTERVAL` dari environment.

## Pengujian dan Benchmark

```powershell
python -m pytest -q
python -u benchmarks/run_benchmarks.py
python benchmarks/plot_results.py
```

Runner lokal membuat cluster multi-proses TCP dan mencatat `source_mode=local_multiprocess_tcp_not_docker`. Hasil tersebut tidak boleh disebut sebagai pengujian Docker. Untuk mengukur cluster Docker yang sedang berjalan, gunakan `python benchmarks/run_benchmarks.py --target-url http://127.0.0.1:8000`. Dataset utama berisi 100 berkas × 500.000 byte = tepat 50.000.000 byte = 50 MB desimal (≈47,68 MiB). Kecepatan dilaporkan dalam MB/s desimal. Dataset skala menggunakan 48 berkas = 24 MB.

Mode default menguji unggah dan unduh berurutan serta konkuren, fault tolerance, dan node 2/4/8/16. Hasil disimpan pada `benchmarks/results/latest.json` dan CSV; grafik dibangun dari JSON tersebut, bukan angka hard-coded. Speedup dihitung sebagai waktu sekuensial dibagi waktu paralel. Efficiency membagi speedup dengan jumlah Data Node aktif; jumlah worker klien dilaporkan terpisah.

Untuk uji skala Docker (volume sementara terpisah per replika Data Node):

```powershell
docker compose -f docker-compose.scale.yml up -d --build --scale datanode=4
python benchmarks/run_benchmarks.py --target-url http://127.0.0.1:8000
docker compose -f docker-compose.scale.yml down
```

Ulangi dengan `--scale datanode=2`, `8`, dan `16`. Perintah benchmark `--target-url` mengukur beban 100 berkas; hasilnya disimpan sebagai `docker_live.json`. Jalankan tiap konfigurasi pada host dan beban yang sama, dan arsipkan hasil setiap run sebelum menimpa file keluaran.


## Alur Kontribusi

Pengembangan DFS-X dilakukan melalui repository Git. Sebelum mengubah kode atau dokumentasi, ambil pembaruan terbaru dari branch utama:

```powershell
git pull origin main
```

Setelah perubahan selesai, periksa file yang berubah dan jalankan pengujian yang relevan:

```powershell
git status
python -m pytest -q
```

Jika perubahan sudah siap, simpan dalam commit dengan pesan yang menjelaskan pekerjaan, lalu kirim ke repository:

```powershell
git add .
git commit -m "Perjelas dokumentasi penggunaan DFS-X"
git push origin main
```

Untuk perubahan yang lebih besar atau berisiko memengaruhi implementasi anggota lain, gunakan branch terpisah dan ajukan Pull Request agar perubahan dapat ditinjau sebelum digabungkan. Pastikan identitas Git lokal (`user.name` dan `user.email`) menggunakan akun yang terhubung ke GitHub agar kontribusi tercatat pada profil yang benar.

## Hasil Benchmark & Catatan Verifikasi

- CSV, JSON, dan gambar benchmark berada di `benchmarks/results/`.
- Angka hasil eksperimen merujuk pada file keluaran beserta `source_mode`, waktu pengambilan, satuan, dan konfigurasi node. Pengujian Docker, Kubernetes, atau failure recovery container hanya dinyatakan terverifikasi penuh setelah dijalankan langsung di daemon Docker/cluster terkait.
