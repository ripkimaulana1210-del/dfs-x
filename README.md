# DFS-X: Distributed File Storage System dengan Replication & Fault Recovery

Proyek Tugas Besar / Ujian Akhir Semester (UAS) mata kuliah **Komputasi Paralel dan Terdistribusi** (*Tema 5: Cloud-based Distributed File Storage*).

Sistem ini dirancang sebagai *mini distributed file system* berbasis web dengan arsitektur **1 Master Node + 3 Data Nodes** menggunakan **Docker Compose** (dengan dukungan *dynamic node registration* untuk uji skalabilitas), *file partitioning* (chunking), replikasi otomatis, kontrol konsistensi berbasis SHA-256, dan *fault recovery* otomatis saat salah satu node mengalami kegagalan.

---

## Status Pengembangan Tim (3 Orang)

Repositori ini dibagi untuk dikerjakan oleh **3 anggota tim**:

| Peran | Cakupan | Status |
| :--- | :--- | :--- |
| **Orang 1** — *Master & Fault Recovery Lead* | Core utilities (`src/common/`), Master Node (`src/master/`), kontrak API, & test suite Master | **Selesai & Terverifikasi** |
| **Orang 2** — *Data Node & Infra/DevOps Lead* | Data Node (`src/datanode/`), `Dockerfile.*`, `docker-compose.yml`, scaling compose, monitoring bonus, & manifest `k8s/` | **Selesai & Terverifikasi** |
| **Orang 3** — *Web UI, Benchmark & Reporting Lead* | Antarmuka web Cloud Storage (`src/web/`), benchmark 100 file (50 MB), grafik performa, & finalisasi laporan | Belum diimplementasikan |

Panduan kontrak integrasi tersedia di [docs/API_CONTRACT_ORANG2_DAN_3.md](docs/API_CONTRACT_ORANG2_DAN_3.md).

---

## Topologi & Arsitektur Sistem

```mermaid
flowchart TB
    Client["Web UI / Client / Benchmark"] -->|"HTTP REST (:8000)"| Master

    subgraph Cluster["Cluster DFS-X (Docker Bridge Network: dfsx-net)"]
        Master["Master / Coordinator Node<br/>FastAPI + SQLite WAL Metadata DB<br/>Placement Scheduler + Heartbeat Monitor + Auto Recovery"]

        Master <-->|"HTTP Internal (/internal/*)"| DN1["Data Node 1 (:8001)"]
        Master <-->|"HTTP Internal (/internal/*)"| DN2["Data Node 2 (:8001)"]
        Master <-->|"HTTP Internal (/internal/*)"| DN3["Data Node 3 (:8001)"]

        DN1 <-->|"Peer Replication (PUT /internal/chunks)"| DN2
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
   - **Metadata Store (`metadata_db.py`)**: SQLite mode `WAL` menyimpan `nodes`, `files`, `chunks`, `chunk_replicas`, `pending_orphan_deletes`, dan `cluster_events`.
   - **Partitioning (`src/common/hashing.py`)**: Memecah berkas menjadi potongan tetap (*chunk*, default `256 KB`) disertai checksum `SHA-256` per *chunk* dan per file.
   - **Placement Scheduler (`scheduler.py`)**: Memilih Data Node `ONLINE` secara merata (*load-aware*) dan mendukung registrasi dinamis untuk klaster `2, 3, 4, 8, 16` node.
   - **Replication & Consistency (`service.py`, `node_client.py`)**: Default `REPLICATION_FACTOR = 2`. Upload berjalan paralel (`UPLOADING` -> `COMMITTED`) dengan *atomic rollback* bila ada node gagal; download merakit *chunk* paralel dengan verifikasi `SHA-256`, *fallback*, dan *read-repair*.
   - **Fault Detection & Recovery (`recovery.py`)**: Mendeteksi *heartbeat timeout* (`OFFLINE`) dan mereplikasi ulang *chunk* yang *under-replicated* secara paralel.
2. **Data Nodes (`src/datanode/`)**
   - **Atomic Chunk Storage (`storage.py`)**: Menulis biner *chunk* via *temp file* + `fsync` + `os.replace`, memvalidasi `X-Chunk-Checksum`, dan membersihkan file `.tmp` sisa saat startup.
   - **Heartbeat Worker (`heartbeat.py`)**: Registrasi otomatis (`/internal/register`), *retry* jika Master belum siap, pengiriman metrik CPU/RAM/disk via `psutil` (`/internal/heartbeat`), serta penghapusan otomatis `orphan_chunk_ids`.
   - **Worker API & Peer Replication (`app.py`)**: Melayani `PUT/GET/DELETE /internal/chunks/{chunk_id}` dan `POST /internal/replicate` langsung antar-DataNode.
3. **Infrastruktur Docker Compose, Scaling, Monitoring, & Kubernetes**
   - `docker-compose.yml`: Menjalankan 1 Master + 3 Data Nodes dengan *named volumes* persisten dan profil opsional `monitoring` (Prometheus + Grafana).
   - `docker-compose.scale.yml`: Mendukung `--scale datanode=N` (`2, 4, 8, 16` node) dengan resolusi identitas otomatis (`DFSX_NODE_ID=auto`).
   - `k8s/`: Manifest opsional Deployment Master + StatefulSet DataNode + Services.
4. **Web UI & Benchmark Suite (`src/web/`, `benchmarks/`)** *(Bagian Orang 3 — belum dibuat)*

---

## Struktur Direktori Saat Ini

```text
UAS KPT/
├── docs/
│   ├── API_CONTRACT_ORANG2_DAN_3.md
│   ├── Laporan_UAS_KPT_DFS-X.docx     # Draft laporan IEEE A4 (siap diisi Orang 2 & 3)
│   └── ...                            # Template resmi IEEE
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
│   │   ├── app.py                     # FastAPI DataNode (/internal/chunks, /internal/replicate)
│   │   ├── heartbeat.py               # Registrasi, heartbeat psutil, & orphan cleanup
│   │   ├── main.py                    # Entrypoint CLI / Uvicorn DataNode
│   │   └── storage.py                 # Atomic chunk disk storage engine
│   └── master/
│       ├── app.py                     # FastAPI Master (/internal/*, /api/*, /metrics)
│       ├── main.py
│       ├── metadata_db.py
│       ├── node_client.py
│       ├── recovery.py
│       ├── scheduler.py
│       └── service.py
├── tests/
│   ├── test_datanode.py               # Unit test DataNode + integrasi 1 Master & 3 DataNodes + TCP live test
│   ├── test_master_integration.py     # Integration test logika Master
│   └── test_master_unit.py            # Unit test chunking, MetadataDB, & Scheduler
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
- **Python 3.11+** *(untuk menjalankan pengujian atau mode lokal tanpa Docker)*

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

Untuk mengaktifkan stack monitoring bonus (**Prometheus** `:9090` + **Grafana** `:3000`):

```bash
docker compose --profile monitoring up -d --build
```

Simulasi kegagalan 1 Data Node & verifikasi pemulihan:

```bash
docker compose stop datanode-2
# Pantau status & recovery log:
curl http://localhost:8000/api/cluster/status
curl http://localhost:8000/api/cluster/events
# Hidupkan kembali:
docker compose start datanode-2
```

Uji *Scalability* (contoh `2, 4, 8, 16` Data Nodes):

```bash
docker compose -f docker-compose.scale.yml up -d --build --scale datanode=8
```

### Opsi 2: Menjalankan Lokal Tanpa Docker (Python Multi-Proses)

```bash
python scripts/run_local_cluster.py --nodes 3 --clean
```

Endpoint yang aktif:
- **Master Swagger UI**: `http://localhost:8000/docs`
- **Health Check Master**: `http://localhost:8000/health`
- **Cluster Status**: `http://localhost:8000/api/cluster/status`
- **Cluster Events**: `http://localhost:8000/api/cluster/events`
- **Prometheus Metrics**: `http://localhost:8000/metrics`

---

## Konfigurasi Environment Variables

### Master (`MasterConfig`)
| Variabel | Default | Keterangan |
| :--- | :--- | :--- |
| `DFSX_HTTP_HOST` / `DFSX_HTTP_PORT` | `0.0.0.0` / `8000` | Alamat dan port HTTP Master |
| `DFSX_MASTER_DATA_DIR` | `./data/master` | Direktori `metadata.db` |
| `DFSX_CHUNK_SIZE` | `262144` (256 KB) | Ukuran partisi per *chunk* (byte) |
| `DFSX_REPLICATION_FACTOR` | `2` | Jumlah replika target per *chunk* |
| `DFSX_HEARTBEAT_INTERVAL` | `2.0` | Interval *heartbeat* Data Node (detik) |
| `DFSX_HEARTBEAT_TIMEOUT` | `6.0` | Timeout sebelum node berstatus `OFFLINE` |
| `DFSX_RECOVERY_INTERVAL` | `2.0` | Interval loop pemulihan otomatis |
| `DFSX_MAX_RECOVERY_CONCURRENCY` | `8` | Batas tugas replikasi paralel |

### Data Node (`DataNodeConfig`)
| Variabel | Default | Keterangan |
| :--- | :--- | :--- |
| `DFSX_NODE_ID` | `auto` (`datanode-<hostname>`) | ID unik Data Node |
| `DFSX_ADVERTISE_HOST` | `auto` (`<hostname>`) | Hostname/IP yang didaftarkan ke Master |
| `DFSX_DATANODE_HOST` / `DFSX_DATANODE_PORT` | `0.0.0.0` / `8001` | Alamat dan port HTTP Data Node |
| `DFSX_MASTER_URL` | `http://127.0.0.1:8000` | URL Master Node |
| `DFSX_DATA_DIR` | `./data/<node_id>` | Direktori volume penyimpanan *chunk* |
| `DFSX_ENABLE_HEARTBEAT` | `true` | Aktif/nonaktifkan worker registrasi & heartbeat |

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
