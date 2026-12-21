# Mini Distributed Cloud Object Store

A fault-tolerant, chunk-based distributed cloud object store built with Python and Docker Compose. Slices arbitrary binary objects into 1 MB chunks and distributes them across 4 storage worker nodes with a replication factor of 2, providing automated failure detection, self-healing, data integrity verification, **Active/Standby High Availability with Quorum JournalNodes**, and an **HA-aware Client Web UI**.

---

## Architecture Overview

* **1 Active Controller Node**: Exposes the client REST API gateway on port `8000`, manages metadata (SQLite with WAL mode and `ha_meta` `txid` tracking), worker health (heartbeat watchdog), chunk placement, and automated re-replication. On restart after a failover, it gracefully demotes the promoted Standby and catches up missed EditLog transactions from the JournalNodes.
* **1 Standby Controller Node**: Hot standby coordinator on port `8002` tailing edit logs, performing periodic **FSImage checkpointing**, and providing automatic failover if the primary controller fails. Once promoted, it journals new mutations to the JournalNode quorum and can gracefully step back down to `STANDBY` via `POST /internal/ha/demote`.
* **3 Quorum JournalNodes**: Dedicated distributed editlog service (`journalnode1`, `journalnode2`, `journalnode3` on ports `8011`–`8013`) providing majority-quorum write durability (`2/3` ACKs) for all metadata transactions.
* **4 Storage Worker Nodes**: Lightweight storage nodes (`worker1`, `worker2`, `worker3`, `worker4`) on port `8001` with isolated persistent Docker volume mounts (`/data`).
* **1 HA-Aware Client Web UI**: Browser storage console on port `3000` (`http://localhost:3000`) that probes both controllers and all 3 JournalNodes, automatically routing uploads/downloads/metadata actions to whichever controller is currently `ACTIVE`.
* **Replication Factor**: 2 copies per chunk stored across distinct workers.
* **Chunk Size**: 1 MB (1,048,576 bytes; final chunk $\le$ 1 MB).
* **Network**: Docker bridge network (`storage-net`) with internal service DNS.
* **Orchestration**: Docker Compose without Kubernetes.

---

## Project Structure

```
DistributedCloudStore/
├── ARCHITECTURE.md               # Comprehensive architecture design document
├── README.md                     # Build, run, and interaction guide
├── TA_Demo.md                    # TA demonstration walkthrough
├── TA_QA_Architecture_Guide.md   # Architecture Q&A guide
├── docker-compose.yml            # Cluster deployment (11 containers total)
├── client_ui/                    # HA-Aware Client Web UI (port 3000)
│   ├── Dockerfile
│   ├── requirements.txt
│   └── src/
│       ├── main.py               # FastAPI proxy/gateway with active-controller routing
│       ├── config.py             # UI configuration
│       └── static/               # index.html, app.js, styles.css
├── controller/                   # Primary Active Controller (port 8000)
│   ├── Dockerfile
│   ├── requirements.txt
│   └── src/
│       ├── main.py               # FastAPI REST endpoints, EditLog producer & recovery catch-up
│       ├── database.py           # SQLite metadata engine (WAL mode, ha_meta, apply_edit)
│       ├── journal_client.py     # Quorum Journal client & EditLog catch-up fetcher
│       ├── manager.py            # Cluster manager, health watchdog & auto-healing
│       ├── models.py             # Pydantic schemas
│       └── config.py             # Controller settings
├── standby_controller/           # Hot Standby Controller & FSImage Engine (port 8002)
│   ├── Dockerfile
│   ├── requirements.txt
│   └── src/
│       ├── main.py               # Standby API (read-only until promoted, /internal/ha/demote)
│       ├── syncer.py             # Continuous EditLog tailer & replayer
│       ├── checkpoint.py         # Periodic FSImage snapshot creator & restorer
│       ├── failover.py           # Active controller failure detector, promote & reset_to_standby
│       ├── journal_client.py     # Quorum Journal client used after promotion
│       ├── database.py           # Local replicated metadata store
│       ├── manager.py            # Cluster manager activated upon promotion
│       ├── models.py             # Standalone Pydantic schemas
│       └── config.py             # Standby settings
├── journal_node/                 # Quorum JournalNode Service (ports 8011–8013)
│   ├── Dockerfile
│   ├── requirements.txt
│   └── src/
│       ├── main.py               # Append-only EditLog & FSImage storage endpoints
│       ├── journal.py            # WAL engine with transaction IDs (txid)
│       ├── models.py             # Log entry & snapshot schemas
│       └── config.py             # JournalNode settings
├── worker/                       # Storage Worker Nodes (internal port 8001)
│   ├── Dockerfile
│   ├── requirements.txt
│   └── src/
│       ├── main.py               # Worker API (PUT/GET/DELETE chunks, list chunks)
│       ├── storage.py            # Atomic persistent file storage in /data
│       ├── heartbeat.py          # Multi-controller registration & heartbeat reporter
│       └── config.py             # Worker settings
├── tests/
│   ├── test_unit.py              # Unit tests for Database, metadata & Storage Engine
│   ├── test_ha.py                # Unit tests for JournalEngine, EditLogs, FSImage & replay
│   └── test_ui.py                # Unit tests for Client Web UI gateway
└── scripts/
    ├── demo_all.sh               # Baseline rubric demo (all 6 required scenarios)
    └── demo_ha.sh                # High Availability, EditLog quorum & Failover demo
```

---

## What's New in the Latest Update (`cebfa2f` & `22eae64`)

1. **HA-Aware Client Web UI (`client_ui/`)**: Added a full browser console at `http://localhost:3000` with automatic active-controller discovery and failover routing across `controller`, `standby-controller`, and all 3 `journalnode`s, plus unit tests in `tests/test_ui.py`.
2. **Post-Promotion Journaling & Primary Recovery**:
   * Standby Controller now has its own `journal_client.py` and logs mutations (`OP_CREATE_OBJECT`, `OP_ADD_CHUNK`, `OP_UPDATE_METADATA`, `OP_DELETE_OBJECT`) to the JournalNode quorum after promotion.
   * Primary Controller persists `last_txid` in a new `ha_meta` SQLite table, requests graceful demotion of an active Standby (`POST /internal/ha/demote`) on restart to prevent split-brain, and replays any missed failover transactions from the JournalNodes before serving traffic.
3. **EditLog Chunk Sync & Packaging Fixes**:
   * Fixed `OP_ADD_CHUNK` to include `object_id` (plus fallback extraction from `chunk_id` in `apply_edit`).
   * Added standalone `standby_controller/src/models.py` so the Standby container no longer depends on cross-package imports from `controller`.
4. **Metadata Key Deletion**: Sending `{"key": null}` in `PATCH /api/v1/objects/{object_id}/metadata` now removes that key from `custom_metadata` (both directly and during EditLog replay).
5. **Re-entrant Failover & Watchdog**: `FailoverManager.reset_to_standby()` and `StandbyClusterManager.start()` safely reopen HTTP clients so the Standby can transition `STANDBY → ACTIVE → STANDBY` cleanly.
6. **Demo & Reference Materials**: Added `TA_Demo.md`, `TA_QA_Architecture_Guide.md`, `image_to_add.png`, and `WIN_20261213_10_04_05_Pro.mp4`.

---

## Getting Started

### Prerequisites
* Docker and Docker Compose v2+
* Python 3.9+ (optional, for local unit testing)
* `curl` and `shasum` (or `sha256sum`)

### 1. Build and Start the Cluster
```bash
docker compose up -d --build
```

Verify that all **11 containers** are running (`controller`, `standby-controller`, `journalnode1`–`3`, `worker1`–`4`, `client-ui`):
```bash
docker compose ps
```

### 2. Open the Web UI & Verify Cluster Status
* **Client Web UI**: Open `http://localhost:3000` in your browser.
* **Active Controller Status**:
```bash
curl http://localhost:8000/internal/cluster/status
curl http://localhost:8000/internal/ha/status
```
* **Standby Controller Status**:
```bash
curl http://localhost:8002/internal/ha/status
```

---

## Automated Demonstration Scripts

### Baseline 6-Requirement Demo
```bash
./scripts/demo_all.sh
```

This script verifies:
1. **Object Storage**: Uploads a test document, downloads it, and verifies matching SHA-256 hashes.
2. **Chunking & Distribution**: Uploads a binary file > 1 MB, verifies 1 MB chunk slicing, and confirms distribution across workers.
3. **Replication**: Verifies every chunk has exactly 2 copies on distinct workers.
4. **Metadata Management**: Uploads custom metadata, updates it via `PATCH`, and verifies changes without re-uploading the file.
5. **Worker Failure & Self-Healing**: Stops `worker2` (`docker stop worker2`), retrieves the object from surviving copies, monitors the watchdog re-replicating under-replicated chunks, and restarts `worker2` (`docker start worker2`).
6. **Data Integrity & Auto-Healing**: Intentionally injects corrupted bytes into a worker's chunk file; verifies that the Controller detects the corruption, serves the correct data from the healthy replica, and automatically repairs the corrupted file on disk.

### High Availability & Journaling Demo
```bash
./scripts/demo_ha.sh
```

This script verifies:
1. **Quorum JournalNodes**: Confirms 3 JournalNodes (`journalnode1`, `journalnode2`, `journalnode3`) are online.
2. **EditLog Transaction Logging**: Uploads a file to the Active Controller (`:8000`) and verifies that transactions (`OP_CREATE_OBJECT`, `OP_ADD_CHUNK`) are durably committed to the Journal quorum with sequential `txid`s.
3. **Standby State Synchronization**: Confirms that the Standby Controller (`:8002`) tails the edit log in real-time and reflects the exact metadata state.
4. **FSImage Checkpointing**: Triggers an FSImage snapshot and verifies the checkpoint payload.
5. **Controller Crash & Automatic Failover**: Stops the primary controller (`docker stop controller`) and observes the Standby auto-promoting to `ACTIVE`.
6. **Zero Data Loss Verification**: Downloads the uploaded object from the promoted controller and verifies 100% SHA-256 hash match.
7. **Write Availability on Promoted Controller**: Uploads a new object to the promoted controller to prove full write capability (now journaled back to the JournalNodes).
8. **Cluster Recovery**: Restarts the primary controller (`docker start controller`), which demotes the Standby and catches up missed transactions.

---

## Manual API Reference (curl)

### 1. Upload an Object
```bash
curl -X POST http://localhost:8000/api/v1/objects \
  -F "file=@sample.pdf" \
  -F 'metadata={"project": "Cloud", "department": "Computer Science"}'
```
*Returns `201 Created` with `object_id`, chunk breakdown, and replica locations.*

### 2. Download an Object
```bash
curl -O -J http://localhost:8000/api/v1/objects/<OBJECT_ID>
```

### 3. Retrieve Object Metadata
```bash
curl http://localhost:8000/api/v1/objects/<OBJECT_ID>/metadata
```

### 4. Update Custom Metadata (Set a key to `null` to delete it)
```bash
curl -X PATCH http://localhost:8000/api/v1/objects/<OBJECT_ID>/metadata \
  -H "Content-Type: application/json" \
  -d '{"status": "published", "reviewer": "professor"}'
```

### 5. List Stored Objects
```bash
curl "http://localhost:8000/api/v1/objects?page=1&limit=20"
```

### 6. Delete an Object
```bash
curl -X DELETE http://localhost:8000/api/v1/objects/<OBJECT_ID>
```
*Returns `204 No Content` and removes all chunks across worker volumes.*

---

## Running Unit Tests

Run the local unit tests (independent of Docker):
```bash
python3 -m unittest discover tests
```

---

## Stopping the System

To stop all containers:
```bash
docker compose down
```

To stop containers and wipe persistent volumes:
```bash
docker compose down -v
```
