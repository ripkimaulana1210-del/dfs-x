# DFS-X: Distributed File Storage System dengan Replication & Fault Recovery

Proyek Tugas Besar / Ujian Akhir Semester (UAS) mata kuliah **Komputasi Paralel dan Terdistribusi** (*Tema 5: Cloud-based Distributed File Storage*).

Sistem ini dirancang sebagai *mini distributed file system* berbasis web dengan arsitektur **1 Master Node + 3 Data Nodes** menggunakan **Docker Compose** (dengan dukungan *dynamic node registration* untuk uji skalabilitas), *file partitioning* (chunking), replikasi otomatis, kontrol konsistensi berbasis SHA-256, dan *fault recovery* otomatis saat salah satu node mengalami kegagalan.

---

## Status Pengembangan Tim (3 Orang)

Repositori ini dibagi untuk dikerjakan oleh **3 anggota tim**:

| Peran | Cakupan | Status |
| :--- | :--- | :--- |
| **Orang 1** — *Master & Fault Recovery Lead* | Core utilities (`src/common/`), Master Node (`src/master/`), kontrak API, & test suite Master | **Selesai & Terverifikasi** |
| **Orang 2** — *Data Node & Infra/DevOps Lead* | Layanan Data Node (`src/datanode/`), `Dockerfile`, `docker-compose.yml` (1 Master + 3 Data Nodes) | Belum diimplementasikan |
| **Orang 3** — *Web UI, Benchmark & Reporting Lead* | Antarmuka web Cloud Storage (`src/web/`), benchmark 100 file (50 MB), grafik performa, & laporan akhir | Belum diimplementasikan |

Panduan kontrak integrasi lengkap untuk **Orang 2** dan **Orang 3** tersedia di [docs/API_CONTRACT_ORANG2_DAN_3.md](docs/API_CONTRACT_ORANG2_DAN_3.md).

---

## Topologi & Arsitektur Sistem

```mermaid
flowchart TB
    Client["Web UI / Client / Benchmark"] -->|"HTTP REST (:8000)"| Master

    subgraph Cluster["Cluster DFS-X (Target Docker Compose Network)"]
        Master["Master / Coordinator Node<br/>FastAPI + SQLite WAL Metadata DB<br/>Placement Scheduler + Heartbeat Monitor + Auto Recovery"]

        Master <-->|"HTTP Internal (PUT/GET/DELETE/Replicate + Heartbeat)"| DN1["Data Node 1<br/>(Target Orang 2)"]
        Master <-->|"HTTP Internal"| DN2["Data Node 2<br/>(Target Orang 2)"]
        Master <-->|"HTTP Internal"| DN3["Data Node 3<br/>(Target Orang 2)"]

        DN1 <-->|"Peer Chunk Replication"| DN2
        DN2 <-->|"Peer Chunk Replication"| DN3
        DN1 <-->|"Peer Chunk Replication"| DN3
    end

    Master --- VolM[("data/master/metadata.db")]
```

### Komponen Arsitektur
1. **Master / Coordinator Node (`src/master/`)** *(Sudah Tersedia)*
   - **Metadata Store (`metadata_db.py`)**: SQLite dengan mode `WAL` untuk menyimpan state `nodes`, `files`, `chunks`, `chunk_replicas`, `pending_orphan_deletes`, dan `cluster_events` secara atomik.
   - **Partitioning (`src/common/hashing.py`)**: Memecah file menjadi potongan tetap (*chunk*, default `256 KB`) beserta checksum `SHA-256` per chunk dan per file utuh.
   - **Placement Scheduler (`scheduler.py`)**: Memilih Data Node `ONLINE` secara merata (*load-aware*: jumlah *chunk*, beban CPU, sisa kapasitas disk, serta rotasi per indeks chunk) dan mendukung registrasi dinamis (`2, 3, 4, 8, 16` node).
   - **Replication & Consistency Control (`service.py`, `node_client.py`)**: Default `REPLICATION_FACTOR = 2` pada 3 Data Nodes. Upload berjalan paralel dengan status `UPLOADING` $\to$ `COMMITTED`; jika ada penulisan gagal, Master melakukan *rollback* otomatis. Download membaca *chunk* paralel dengan verifikasi `SHA-256`, *fallback* otomatis, serta *read-repair* jika ada replika korup.
   - **Fault Detection & Auto Recovery (`recovery.py`)**: *Background loop* memeriksa *heartbeat* Data Node. Node yang melewati batas *timeout* ditandai `OFFLINE`, lalu *chunk* yang *under-replicated* direplikasi ulang secara otomatis ke node sehat yang tersisa.
2. **Data Nodes (`src/datanode/`)** *(Bagian Orang 2 — belum dibuat)*
   - Menyimpan biner *chunk* di volume persisten, mengirim *heartbeat* berkala, dan melayani `PUT/GET/DELETE /internal/chunks/{chunk_id}` serta `POST /internal/replicate`.
3. **Web UI & Benchmark Suite (`src/web/`, `benchmarks/`)** *(Bagian Orang 3 — belum dibuat)*
   - Dashboard web Cloud Storage untuk upload/download, inspeksi *chunk*, monitoring node, serta pengujian performa (100 file 50 MB, Speedup, Efficiency, Throughput, Latency, Fault Tolerance, Scalability).

---

## Struktur Direktori Saat Ini

```text
UAS KPT/
├── docs/
│   └── API_CONTRACT_ORANG2_DAN_3.md   # Spesifikasi endpoint Master <-> DataNode & Web UI
├── src/
│   ├── __init__.py
│   ├── common/
│   │   ├── __init__.py
│   │   ├── config.py                  # MasterConfig berbasis environment variables
│   │   ├── hashing.py                 # Utilitas SHA-256 dan split_bytes_into_chunks
│   │   └── schemas.py                 # Kontrak request/response Pydantic v2
│   └── master/
│       ├── __init__.py
│       ├── app.py                     # FastAPI factory (create_app) & lifespan
│       ├── main.py                    # Entrypoint CLI / Uvicorn
│       ├── metadata_db.py             # SQLite WAL metadata store
│       ├── node_client.py             # Async HTTP client (httpx) ke DataNode
│       ├── recovery.py                # Failure detector, re-replication, & read-repair
│       ├── scheduler.py               # Load-aware placement & recovery planner
│       └── service.py                 # Orkestrasi upload, download, delete, & metrics
├── tests/
│   ├── __init__.py
│   ├── test_master_unit.py            # Unit test chunking, MetadataDB, dan Scheduler
│   └── test_master_integration.py     # Integration test E2E dgn SimulatedDataNode HTTP
├── requirements.txt                   # Dependensi Python
└── README.md
```

---

## Prasyarat & Instalasi Dependensi

- **Python** `3.11+`
- Paket Python pada [requirements.txt](requirements.txt):
  - `fastapi`, `uvicorn[standard]`, `python-multipart`
  - `httpx`, `pydantic`, `psutil`, `pytest`

Instalasi dependensi:

```bash
pip install -r requirements.txt
```

---

## Cara Menjalankan (Master Node)

Jalankan Master Node dari root folder proyek:

```bash
python -m src.master.main
```

Atau langsung menggunakan Uvicorn:

```bash
uvicorn src.master.main:app --host 0.0.0.0 --port 8000
```

Setelah berjalan:
- **Swagger UI (API Docs)**: `http://localhost:8000/docs`
- **Health Check**: `http://localhost:8000/health`
- **Cluster Status**: `http://localhost:8000/api/cluster/status`
- **Cluster Events**: `http://localhost:8000/api/cluster/events`
- **Prometheus Metrics**: `http://localhost:8000/metrics`

> **Catatan:** Selama belum ada Data Node yang mendaftar ke `POST /internal/register`, permintaan upload file (`POST /api/files/upload`) akan mengembalikan HTTP `503` karena belum ada node `ONLINE` yang tersedia.

---

## Konfigurasi Environment Variables (`MasterConfig`)

| Variabel | Default | Keterangan |
| :--- | :--- | :--- |
| `DFSX_HTTP_HOST` | `0.0.0.0` | Host bind server HTTP Master |
| `DFSX_HTTP_PORT` | `8000` | Port HTTP Master |
| `DFSX_MASTER_DATA_DIR` | `./data/master` | Direktori penyimpanan `metadata.db` |
| `DFSX_CHUNK_SIZE` | `262144` (256 KB) | Ukuran partisi per *chunk* dalam byte |
| `DFSX_REPLICATION_FACTOR` | `2` | Jumlah replika target untuk setiap *chunk* |
| `DFSX_HEARTBEAT_INTERVAL` | `2.0` | Interval *heartbeat* yang diinstruksikan ke Data Node (detik) |
| `DFSX_HEARTBEAT_TIMEOUT` | `6.0` | Batas waktu sebelum Data Node ditandai `OFFLINE` (detik) |
| `DFSX_RECOVERY_INTERVAL` | `2.0` | Interval eksekusi *background recovery loop* (detik) |
| `DFSX_MAX_RECOVERY_CONCURRENCY` | `8` | Batas tugas replikasi paralel per siklus |
| `DFSX_REQUEST_TIMEOUT` | `15.0` | Timeout HTTP client Master ke Data Node (detik) |
| `DFSX_ENABLE_BACKGROUND_RECOVERY` | `true` | Aktif/nonaktifkan *background loop* otomatis |

---

## Ringkasan API Master Node

### Endpoint Internal (Dipanggil oleh Data Node / Orang 2)
- `POST /internal/register` — Registrasi awal atau *rejoin* Data Node beserta daftar `existing_chunk_ids` lokal; mengembalikan `orphan_chunk_ids` yang perlu dihapus.
- `POST /internal/heartbeat` — Pembaruan status hidup serta metrik CPU, RAM, disk, dan jumlah *chunk* secara berkala.

### Endpoint Publik (Dipanggil oleh Web UI / Client / Orang 3)
- `POST /api/files/upload` — Upload file (*multipart form-data* field `file`).
- `GET /api/files` — Daftar file berstatus `COMMITTED` beserta status kesehatannya (`HEALTHY`, `DEGRADED`, `UNAVAILABLE`).
- `GET /api/files/{file_id}` — Detail metadata file dan pemetaan lokasi replika tiap *chunk*.
- `GET /api/files/{file_id}/download` — Unduh file utuh dengan verifikasi `SHA-256` (*header* `X-File-Checksum`).
- `DELETE /api/files/{file_id}` — Hapus metadata file dan jadwalkan penghapusan *chunk* pada Data Nodes.
- `GET /api/cluster/status` — Status kesehatan seluruh node dan kapasitas penyimpanan cluster.
- `GET /api/cluster/events` — Riwayat peristiwa (*node registered/offline/rejoined, upload, replication, recovery, read-repair*).
- `POST /api/cluster/recover` — Menjalankan satu siklus deteksi kegagalan dan pemulihan secara langsung.
- `GET /metrics` — Ekspor metrik format Prometheus.

---

## Menjalankan Pengujian

Master Node dilengkapi *unit test* dan *integration test* (menggunakan simulasi 3 HTTP Data Nodes berbasis ASGI di memori):

```bash
python -m pytest -v
```

Cakupan pengujian saat ini (`8 passed`):
- Pemecahan *chunk* & hashing `SHA-256`.
- Siklus hidup `MetadataDB` & pembersihan *orphan chunks* saat node *rejoin*.
- Penyeimbangan penempatan *chunk* oleh `PlacementScheduler` untuk cluster 3 hingga 16 node.
- Alur *end-to-end* upload, download, delete, dan `/metrics`.
- *Atomic rollback* jika salah satu Data Node gagal saat proses upload.
- Simulasi kegagalan 1 Data Node (`OFFLINE`) dan *auto re-replication* hingga file kembali `HEALTHY`.
- *Read-repair* otomatis saat salah satu replika mengalami korupsi data.
- Pengujian *background recovery loop* aktif via FastAPI *lifespan* dan *orphan cleanup* saat node *rejoin*.
