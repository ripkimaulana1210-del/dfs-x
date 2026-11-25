# Kontrak Antarmuka Master Node DFS-X (Untuk Orang 2 & Orang 3)

Dokumen ini menjadi pegangan integrasi antara **Master Node (Orang 1)** dengan **Data Node (Orang 2)** serta **Web UI & Benchmark Suite (Orang 3)**.

Cara menjalankan Master Node secara lokal:

```bash
python -m src.master.main
```

Dokumentasi interaktif Swagger/OpenAPI tersedia otomatis di: `http://localhost:8000/docs`.

---

## 1. Kontrak Master $\leftrightarrow$ Data Node (Untuk Orang 2)

### A. Endpoint Master yang Dipanggil oleh Data Node

1. **`POST /internal/register`** — dipanggil saat Data Node startup (dan ulangi jika koneksi sempat putus).
   ```json
   {
     "node_id": "datanode-1",
     "host": "datanode-1",
     "port": 8001,
     "disk_total_bytes": 10737418240,
     "disk_used_bytes": 1048576,
     "disk_free_bytes": 10736369664,
     "existing_chunk_ids": ["<chunk_id_1>", "<chunk_id_2>"]
   }
   ```
   Respons:
   ```json
   {
     "ok": true,
     "message": "Node datanode-1 registered successfully",
     "heartbeat_interval_sec": 2.0,
     "orphan_chunk_ids": ["<chunk_id_yang_harus_dihapus>"]
   }
   ```
   > **Penting:** Jika `orphan_chunk_ids` tidak kosong, Data Node wajib menghapus file chunk tersebut dari disk lokalnya.

2. **`POST /internal/heartbeat`** — dikirim berkala tiap `heartbeat_interval_sec` (default `2.0` detik).
   ```json
   {
     "node_id": "datanode-1",
     "cpu_percent": 12.5,
     "memory_percent": 34.2,
     "disk_total_bytes": 10737418240,
     "disk_used_bytes": 2097152,
     "disk_free_bytes": 10735321088,
     "chunk_count": 4,
     "timestamp_ms": 1733000000000
   }
   ```
   Respons (`200 OK`):
   ```json
   {
     "ok": true,
     "server_time_ms": 1733000000123,
     "orphan_chunk_ids": []
   }
   ```
   *(Jika mendapat HTTP `404`, Data Node memanggil ulang `POST /internal/register`.)*

### B. Endpoint Data Node yang Wajib Disediakan untuk Master

1. **`PUT /internal/chunks/{chunk_id}`**
   - Body: raw bytes (`Content-Type: application/octet-stream`)
   - Header dari Master:
     - `X-File-Id`: ID file
     - `X-Chunk-Index`: indeks urutan chunk
     - `X-Chunk-Checksum`: SHA-256 hex digest
   - Data Node memverifikasi SHA-256 body == `X-Chunk-Checksum`, lalu menyimpan secara atomik (`tmp` -> `fsync` -> `rename`). Return `200`/`201` jika sukses, atau `400` jika checksum tidak cocok.

2. **`GET /internal/chunks/{chunk_id}`**
   - Mengembalikan raw bytes (`Content-Type: application/octet-stream`) dari chunk tersebut, atau `404` jika tidak ada.

3. **`DELETE /internal/chunks/{chunk_id}`**
   - Menghapus file chunk dari disk lokal. Return `200`/`204` (atau `404` jika memang sudah tidak ada).

4. **`POST /internal/replicate`**
   - Dipanggil Master pada Data Node **sumber** saat terjadi *fault recovery* atau *read-repair*.
   - Request JSON:
     ```json
     {
       "chunk_id": "abc_0",
       "file_id": "abc",
       "chunk_index": 0,
       "expected_checksum": "<sha256>",
       "target_node_id": "datanode-3",
       "target_host": "datanode-3",
       "target_port": 8003
     }
     ```
   - Data Node sumber membaca chunk lokal, memverifikasi SHA-256 == `expected_checksum`, mengirimnya ke `PUT http://{target_host}:{target_port}/internal/chunks/{chunk_id}`, dan mengembalikan JSON:
     ```json
     {
       "ok": true,
       "error": null,
       "bytes_transferred": 262144,
       "elapsed_ms": 4.21
     }
     ```

---

## 2. Kontrak Master $\leftrightarrow$ Web UI & Benchmark (Untuk Orang 3)

| Method & Endpoint | Kegunaan | Catatan Respons |
| :--- | :--- | :--- |
| `GET /health` | Cek status hidup Master | `{"status": "ok", "role": "master"}` |
| `POST /api/files/upload` | Upload file (`multipart/form-data`, field `file`) | Mengembalikan `UploadResponse` (`file` + `elapsed_ms`) |
| `GET /api/files` | Daftar seluruh file berstatus `COMMITTED` | `FileListResponse` (`files`, `total_files`) |
| `GET /api/files/{file_id}` | Detail metadata, status kesehatan (`HEALTHY`/`DEGRADED`/`UNAVAILABLE`), & peta replika per chunk | `FileMetadataResponse` |
| `GET /api/files/{file_id}/download` | Unduh file utuh (Master merakit paralel + verifikasi SHA-256 + *read-repair*) | Binary stream + header `X-File-Checksum` |
| `DELETE /api/files/{file_id}` | Hapus file & seluruh replika chunk | `DeleteFileResponse` |
| `GET /api/cluster/status` | Status cluster, jumlah node `ONLINE`/`OFFLINE`, total/sisa storage, & beban CPU/RAM/disk per node | `ClusterStatusResponse` |
| `GET /api/cluster/events?limit=100` | Log peristiwa real-time (upload, node offline, chunk replicated, recovery duration) | `ClusterEventsResponse` |
| `POST /api/cluster/recover` | Memicu siklus pengecekan & pemulihan secara langsung (opsional untuk uji deterministik) | `RecoveryRunResponse` |
| `GET /metrics` | Metrik teks format Prometheus | `text/plain` |
