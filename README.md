# DFS-X: Distributed File Storage System dengan Replication & Fault Recovery

Proyek Tugas Besar / Ujian Akhir Semester (UAS) mata kuliah **Komputasi Paralel dan Terdistribusi** (*Tema 5: Cloud-based Distributed File Storage*).

Sistem ini dirancang sebagai *distributed file system* berbasis web dengan arsitektur **1 Master Node + 3 Data Nodes** menggunakan **Docker Compose** (dengan dukungan *dynamic node registration* untuk uji skalabilitas 2, 4, 8, dan 16 node), *file partitioning* (chunking 256 KB), replikasi otomatis (`RF = 2`), kontrol konsistensi berbasis SHA-256 (*read-repair* & *active cluster verification*), dan *fault recovery* otomatis saat node mengalami kegagalan.

---

## Status Pengembangan Tim (3 Orang)

Seluruh peran pada repositori ini telah selesai diimplementasikan dan terverifikasi:

| Peran | Cakupan | Status |
| :--- | :--- | :--- |
| **Orang 1** — *Master & Fault Recovery Lead* | Core utilities (`src/common/`), Master Node (`src/master/`), kontrak API, & test suite Master | **Selesai & Terverifikasi** |
| **Orang 2** — *Data Node & Infra/DevOps Lead* | Data Node (`src/datanode/`), `Dockerfile.*`, `docker-compose.yml`, scaling compose, monitoring bonus, & manifest `k8s/` | **Selesai & Terverifikasi** |
| **Orang 3** — *Web UI, Benchmark & Reporting Lead* | Antarmuka web Cloud Storage (`src/web/`), benchmark suite (`benchmarks/`), grafik performa, & laporan IEEE (`docs/`) | **Selesai & Terverifikasi** |

Panduan kontrak integrasi tersedia di [docs/API_CONTRACT_ORANG2_DAN_3.md](docs/API_CONTRACT_ORANG2_DAN_3.md).

---

## Topologi & Arsitektur Sistem

```mermaid
flowchart TB
    Client["Web UI (/) / Client / Benchmark"] -->|"HTTP REST (:8000)"| Master

    subgraph Cluster["Cluster DFS-X (Docker Bridge Network: dfsx-net)"]
        Master["Master / Coordinator Node<br/>FastAPI + SQLite WAL Metadata DB<br/>Placement Scheduler + Heartbeat Monitor + Auto Recovery + SHA-256 Audit"]

        Master <-->|"HTTP Internal (/internal/*)"| DN1["Data Node 1 (:8001)"]
        Master <-->|"HTTP Internal (/internal/*)"| DN2["Data Node 2 (:8001)"]
        Master <-->|"HTTP Internal (/internal/*)"| DN3["Data Node 3 (:8001)"]

        DN1 <-->|"Peer Replication (POST /internal/replicate)"| DN2
        DN2 <-->|"Peer Replication"| DN3
        DN1 <-->|"Peer Replication"| DN3

        Prom["Prometheus (:9090)<br/>(Profil monitoring opsional)"] -.->|"Scrape /metrics"| Master
        Graf["Grafana (:3000)"] -.-> Prom
    end

    Master --- VolM[("master_data")]
    DN1 --- Vol1[("datanode1_data")]
    DN2 --- Vol2[("datanode2_data")]
    DN3 --- Vol3[("datanode3_data")]
```

### Komponen Arsitektur
1. **Master / Coordinator Node (`src/master/`)**
   - **Metadata Store (`metadata_db.py`)**: SQLite mode `WAL` menyimpan 6 tabel (`nodes`, `files`, `chunks`, `chunk_replicas`, `pending_orphan_deletes`, dan `cluster_events`).
   - **Partitioning (`src/common/hashing.py`)**: Memecah berkas menjadi *chunk* `256 KB` disertai checksum `SHA-256` per *chunk* dan per berkas.
   - **Placement Scheduler (`scheduler.py`)**: Memilih Data Node `ONLINE` secara seimbang (*load-aware*) berdasarkan jumlah chunk, CPU%, dan sisa disk untuk klaster dinamis (`2..16` node).
   - **Replication & Consistency (`service.py`, `node_client.py`)**: Default `REPLICATION_FACTOR = 2`. Upload paralel dengan *atomic rollback*; download paralel dengan verifikasi `SHA-256`, *fallback*, dan *read-repair*; serta `POST /api/cluster/verify` untuk audit integritas SHA-256 aktif di seluruh node.
   - **Fault Detection & Recovery (`recovery.py`)**: Mendeteksi *heartbeat timeout* (`OFFLINE`) dan memicu replikasi ulang peer-to-peer secara paralel hingga `RF = 2` terpenuhi kembali.
2. **Data Nodes (`src/datanode/`)**
   - **Atomic Non-Blocking Storage (`storage.py`, `app.py`)**: Menulis biner *chunk* via *temp file* + `fsync` + `os.replace` di dalam thread pool (`asyncio.to_thread`), memvalidasi `X-Chunk-Checksum`, dan membersihkan file `.tmp` sisa saat startup.
   - **Heartbeat Worker (`heartbeat.py`)**: Registrasi otomatis (`/internal/register`), telemetri CPU/RAM/disk via `psutil` (`/internal/heartbeat`), serta penghapusan otomatis `orphan_chunk_ids`.
   - **Worker API & Verification (`app.py`)**: Melayani `PUT/GET/DELETE /internal/chunks/{chunk_id}`, `POST /internal/replicate` langsung antar-DataNode, dan `POST /internal/verify` untuk audit checksum biner lokal.
   - **Proxy-Safe RPC (`trust_env=False`)**: Komunikasi internal antar-kontainer dan `127.0.0.1` mengabaikan proxy HTTP lingkungan agar tahan terhadap host yang menyetel `http_proxy`.
3. **Web Cloud Storage Dashboard (`src/web/`)**
   - Halaman landing modern (*full-screen* Data Center hero dengan tombol `Get Started ->` dan status klaster live).
   - Workspace 3 tab: **My Cloud Storage** (*drag-and-drop upload*, pencarian/filter status, *slide-over File & Chunk Replication Inspector*), **Cluster & Fault Recovery** (telemetri node, event timeline, tombol `Jalankan Pengecekan Recovery` & `Audit Konsistensi (SHA-256)`), dan **Benchmark Analytics** (KPI & grafik hasil `latest.json`).
4. **Benchmark Suite, Laporan IEEE, & Infrastruktur (`benchmarks/`, `docs/`, `k8s/`)**
   - `benchmarks/run_benchmarks.py` & `benchmarks/plot_results.py`: Mengukur throughput, speedup, efficiency, latensi P95, fault tolerance, dan skalabilitas `2, 4, 8, 16` node (serta mendukung `--target-url` untuk mengukur klaster Docker Compose yang sedang berjalan).
   - `docs/Laporan_UAS_KPT_DFS-X.pdf` / `.docx` & `docs/SINTESIS_JURNAL_5_TAHUN_TERAKHIR.md`: Laporan format resmi IEEE A4 dengan sintesis 7 jurnal (2022–2026) dan tangkapan layar terverifikasi di `docs/screenshots/`.

---

## Struktur Direktori

```text
UAS KPT/
├── benchmarks/
│   ├── plot_results.py                # Generator grafik PNG (Matplotlib/Seaborn)
│   ├── run_benchmarks.py              # Suite 3 eksperimen (100 file, fault tolerance, scalability) + --target-url
│   └── results/                       # Output latest.json, CSV, & 4 grafik PNG
├── docs/
│   ├── screenshots/                   # Tangkapan layar Playwright Chromium (landing, inspector, cluster, benchmarks)
│   ├── API_CONTRACT_ORANG2_DAN_3.md
│   ├── Laporan_UAS_KPT_DFS-X.docx     # Laporan resmi IEEE A4 (DOCX)
│   ├── Laporan_UAS_KPT_DFS-X.pdf      # Laporan resmi IEEE A4 (PDF, 4 halaman)
│   └── SINTESIS_JURNAL_5_TAHUN_TERAKHIR.md
├── k8s/
│   ├── datanode-statefulset.yaml
│   ├── master-deployment.yaml
│   └── services.yaml
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/provisioning/datasources/prometheus.yml
├── scripts/
│   └── run_local_cluster.py           # Launcher multi-proses lokal tanpa Docker
├── src/
│   ├── __init__.py
│   ├── common/
│   │   ├── config.py                  # MasterConfig & DataNodeConfig
│   │   ├── hashing.py                 # SHA-256 & split_bytes_into_chunks
│   │   └── schemas.py                 # Kontrak Pydantic v2
│   ├── datanode/
│   │   ├── app.py                     # FastAPI DataNode (/internal/chunks, /internal/replicate, /internal/verify)
│   │   ├── heartbeat.py               # Registrasi, heartbeat psutil, & orphan cleanup
│   │   ├── main.py
│   │   └── storage.py                 # Atomic chunk disk storage & audit lokal
│   ├── master/
│   │   ├── app.py                     # FastAPI Master (/internal/*, /api/*, /metrics, & Web UI /)
│   │   ├── main.py
│   │   ├── metadata_db.py             # SQLite WAL MetadataDB
│   │   ├── node_client.py             # Async pooled client + trust_env=False
│   │   ├── recovery.py                # FaultRecoveryManager
│   │   ├── scheduler.py               # PlacementScheduler
│   │   └── service.py                 # MasterService (upload, download, read-repair, consistency verify)
│   └── web/
│       ├── assets/hero-bg.jpg
│       ├── app.js
│       ├── index.html
│       └── styles.css
├── tests/
│   ├── test_datanode.py               # Unit test + real TCP cluster + active SHA-256 audit & healing test
│   ├── test_master_integration.py     # Integration test logika Master
│   ├── test_master_unit.py            # Unit test chunking, MetadataDB, & Scheduler
│   └── test_web_ui.py                 # Smoke test endpoint & asset statis Web UI
├── .dockerignore
├── .gitignore
├── Dockerfile.master
├── Dockerfile.datanode
├── docker-compose.yml
├── docker-compose.scale.yml
├── README.md
└── requirements.txt
```

---

## Prasyarat & Instalasi

- **Docker & Docker Compose v2** *(untuk menjalankan klaster container)*
- **Python 3.11+** *(untuk Web UI lokal, pengujian, benchmark, dan visualisasi grafik)*

Instalasi dependensi Python lokal:

```bash
pip install -r requirements.txt
```

---

## Cara Menjalankan

### Opsi 1: Menggunakan Docker Compose (1 Master + 3 Data Nodes)

```bash
docker compose up -d --build
```

Untuk mengaktifkan stack monitoring (**Prometheus** `:9090` + **Grafana** `:3000`):

```bash
docker compose --profile monitoring up -d --build
```

Simulasi kegagalan 1 Data Node & verifikasi pemulihan:

```bash
docker compose stop datanode-2
# Pantau status, recovery log, & jalankan audit integritas SHA-256:
curl http://localhost:8000/api/cluster/status
curl http://localhost:8000/api/cluster/events
curl -X POST http://localhost:8000/api/cluster/verify
# Hidupkan kembali:
docker compose start datanode-2
```

Uji *Scalability* (`2, 4, 8, 16` Data Nodes):

```bash
docker compose -f docker-compose.scale.yml up -d --build --scale datanode=8
```

### Opsi 2: Menjalankan Lokal Tanpa Docker (Python Multi-Proses)

```bash
python scripts/run_local_cluster.py --nodes 3 --clean
```

Endpoint & Antarmuka yang aktif:
- **Web Cloud Storage Dashboard**: `http://localhost:8000/`
- **Master Swagger UI**: `http://localhost:8000/docs`
- **Health Check Master**: `http://localhost:8000/health`
- **Cluster Status & Events**: `http://localhost:8000/api/cluster/status`, `/api/cluster/events`
- **Audit Konsistensi SHA-256 Aktif**: `POST http://localhost:8000/api/cluster/verify`
- **Prometheus Metrics**: `http://localhost:8000/metrics`

---

## Menjalankan Benchmark & Menghasilkan Grafik

Menjalankan suite benchmark penuh (100 berkas 50 MB, Fault Tolerance, Scalability `2, 4, 8, 16` Data Nodes) lalu merender grafik PNG:

```bash
python -u benchmarks/run_benchmarks.py
python benchmarks/plot_results.py
```

Menjalankan benchmark 100 berkas (50 MB) langsung ke klaster Docker Compose / eksternal yang sedang aktif:

```bash
python -u benchmarks/run_benchmarks.py --target-url http://127.0.0.1:8000
```

### Ringkasan Hasil Evaluasi Terbaru (`benchmarks/results/latest.json`)

- **Pengujian Fungsional (`pytest -v`)**: **14/14 kasus uji lulus** (*unit test*, integrasi TCP live, failover/rejoin, *read-repair*, *active SHA-256 verify + heal*, dan Web UI).
- **Eksperimen 1 — 100 Berkas (50 MB, 3 Data Nodes, RF=2)**:
  - **Download Paralel**: `13,26 MB/s` (`3,77 s`, *speedup* **`1,06x`** vs sekuensial `12,48 MB/s` / `4,01 s`).
  - **Upload Paralel**: `7,75 MB/s` (`6,46 s`, *speedup* `0,67x` vs sekuensial `11,52 MB/s` / `4,34 s` karena kontensi `os.fsync()` dan kunci SQLite `RLock` pada satu mesin host).
- **Eksperimen 2 — Fault Tolerance (Hentikan `datanode-2`, 20 Berkas / 10 MB)**:
  - Pemulihan total: **`5,19 detik`** (eksekusi transfer peer-to-peer **`26` chunk dalam `507,64 ms`**), integritas SHA-256 **`100%`** selama dan pasca failover.
- **Eksperimen 3 — Scalability (`2, 4, 8, 16` Data Nodes, 48 Berkas / 24 MB)**:
  - Titik optimum satu host tercapai pada **`4 Data Nodes`**: **`13,52 MB/s` unggah** (*speedup* **`2,23x`**, efisiensi `55,7%`) dan **`18,42 MB/s` unduh** (*speedup* **`1,48x`**), sebelum mengalami saturasi CPU/disk single-host pada `8` dan `16` node.

---

## Menjalankan Pengujian

Jalankan seluruh *unit test* dan *integration test*:

```bash
python -m pytest -v
```

Validasi sintaks konfigurasi Docker Compose di WSL/Linux:

```bash
docker compose config -q && docker compose -f docker-compose.scale.yml config -q
```
