# DFS-X API Reference

Master API: `http://localhost:8000`. Interactive OpenAPI documentation is available at `/docs` while the Master is running. JSON request and response models are defined in `src/common/schemas.py`.

## Client API

| Method | Path | Request | Response / behavior |
| --- | --- | --- | --- |
| `GET` | `/health` | — | Master liveness and role |
| `POST` | `/api/files/upload` | `multipart/form-data`, field `file` | File metadata and elapsed time |
| `GET` | `/api/files` | — | Committed file list |
| `GET` | `/api/files/{file_id}` | — | File checksum, chunks, replica locations, health |
| `GET` | `/api/files/{file_id}/download` | — | Binary content and `X-File-Checksum` header |
| `DELETE` | `/api/files/{file_id}` | — | Delete metadata and all replicas |
| `GET` | `/api/cluster/status` | — | Master, node telemetry, and under-replication counts |
| `GET` | `/api/cluster/events?limit=100` | — | Recent cluster events |
| `POST` | `/api/cluster/recover` | — | Run one fault recovery pass |
| `POST` | `/api/cluster/verify` | — | Check expected chunk checksums and repair replicas |
| `GET` | `/metrics` | — | Prometheus text exposition |

## Master to Data Node

Each Data Node registers at startup with `POST /internal/register` and sends telemetry to `POST /internal/heartbeat` at the configured heartbeat interval. Registration includes the node ID, advertised host and port, disk totals, and locally present chunk IDs. The Master returns orphan IDs for the node to delete.

Heartbeat JSON includes `node_id`, CPU and memory percentages, disk total/used/free bytes, `chunk_count`, network I/O (`net_bytes_sent`, `net_bytes_recv`, `net_tx_kbps`, `net_rx_kbps`), and `timestamp_ms`. A `404` response means the Data Node must register again, for example after Master metadata has been reset.

## Data Node Internal API

| Method | Path | Contract |
| --- | --- | --- |
| `PUT` | `/internal/chunks/{chunk_id}` | Raw bytes; `X-Chunk-Checksum` must match SHA-256. Optional `X-File-Id` and `X-Chunk-Index` are metadata headers. |
| `GET` | `/internal/chunks/{chunk_id}` | Raw bytes and an `X-Chunk-Checksum` response header. |
| `DELETE` | `/internal/chunks/{chunk_id}` | Remove a local chunk; repeated deletion is safe. |
| `POST` | `/internal/replicate` | Ask this node to verify a local chunk and transfer it to the target Data Node. |
| `POST` | `/internal/verify` | Compare local chunks with expected SHA-256 values. |

The replication request includes `chunk_id`, `file_id`, `chunk_index`, `expected_checksum`, `target_node_id`, `target_host`, and `target_port`. The source verifies the stored bytes and sends them to the target's `PUT /internal/chunks/{chunk_id}`. A successful response includes bytes transferred and elapsed milliseconds.

## Node Environment

| Variable | Purpose | Typical value |
| --- | --- | --- |
| `DFSX_NODE_ID` | Stable registered node identity | `datanode-1` |
| `DFSX_ADVERTISE_HOST` | Host reachable by Master and peers | `datanode-1` |
| `DFSX_DATANODE_PORT` | HTTP port inside the network | `8001` |
| `DFSX_MASTER_URL` | Master base URL | `http://master:8000` |
| `DFSX_DATA_DIR` | Persistent local chunk directory | `/data/node` |
| `DFSX_HEARTBEAT_INTERVAL` | Heartbeat cadence in seconds | `2.0` |

For Compose scaling, `DFSX_NODE_ID=auto` and `DFSX_ADVERTISE_HOST=auto` derive unique identity and advertised hostname from the container hostname. Check `/api/cluster/status` to confirm registration.
