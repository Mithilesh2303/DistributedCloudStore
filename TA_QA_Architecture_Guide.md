# Architecture & TA Viva Guide: FSImage, EditLogs, JournalNodes & Failover

> **Purpose:** Use this guide to explain our High Availability (HA) design clearly to the TA, fix common conceptual traps before your viva, and walk through exact step-by-step flows backed directly by our code.

---

## 1. FSImage vs. EditLogs (Checking Your Notes vs. Our Code)

Be careful with two details from rough notes so the TA doesn't catch you:
- **EditLogs are NOT only in RAM** — they are persisted on **disk** (write-ahead log in SQLite on the JournalNodes). If EditLogs lived only in RAM, a crash would lose recent uploads!
- **In textbook HDFS vs. our project:**
  - In *textbook Hadoop HDFS*, `FSImage` stores directory/file/block metadata on disk (without DataNode block locations, which DataNodes re-send in BlockReports).
  - In *our project* ([standby_controller/src/database.py](file:///c:/Users/ankit/Desktop/DistributedCloudStore/standby_controller/src/database.py) & [checkpoint.py](file:///c:/Users/ankit/Desktop/DistributedCloudStore/standby_controller/src/checkpoint.py)), **both EditLogs and FSImage include worker replica locations**, so a recovering node knows both the object metadata *and* which workers hold each chunk right away.

| Feature | **EditLogs** | **FSImage** |
| :--- | :--- | :--- |
| **What it is** | Append-only **transaction log (WAL)** of every state change (`OP_CREATE_OBJECT`, `OP_ADD_CHUNK`, `OP_UPDATE_METADATA`, `OP_DELETE_OBJECT`, `OP_ADD_REPLICA`, `OP_REMOVE_REPLICA`, `OP_REGISTER_WORKER`). | Point-in-time **full snapshot** of all metadata tables (`objects`, `chunks`, `chunk_replicas`, `workers`) at a specific `checkpoint_txid`. |
| **Where stored** | Disk in SQLite (`/data/journal.db`, `edits` table) across **all 3 JournalNodes** (`journalnode1`–`3`). | Disk as JSON (`/data/fsimages/fsimage_txid_<N>.json` on Standby) **and** in SQLite (`fsimages` table on **all 3 JournalNodes**). |
| **Transaction ID (`txid`)** | Strictly increasing integer (`1, 2, 3, ...`) assigned per mutation. | Tagged with the `checkpoint_txid` up to which all edits are baked into the snapshot. |
| **Why both exist** | Small, fast per-write append (doesn't dump the whole DB on every upload). | Prevents replaying millions of old edits on startup: load FSImage at `txid = N`, then replay only edits `> N`. |

---

## 2. What Is Sent in a Heartbeat?

Workers communicate with **both** the Primary Controller and Standby Controller using `CONTROLLER_URLS=http://controller:8000,http://standby-controller:8000` ([worker/src/heartbeat.py](file:///c:/Users/ankit/Desktop/DistributedCloudStore/worker/src/heartbeat.py)):

1. **On Startup — Registration (`POST /internal/workers/register`):**
   ```json
   {
     "worker_id": "worker1",
     "host": "worker1",
     "port": 8001
   }
   ```
   - Controller marks the worker `HEALTHY`, records `registered_at`, and writes `OP_REGISTER_WORKER` to the JournalNodes.

2. **Every 2 Seconds — Liveness Heartbeat (`POST /internal/workers/heartbeat`):**
   ```json
   {
     "worker_id": "worker1"
   }
   ```
   - Lightweight keepalive payload (`HEARTBEAT_INTERVAL = 2.0s`).
   - Controller updates `last_heartbeat = time.time()` and `status = 'HEALTHY'`.
   - If a Controller restarted and returns `404` ("not registered"), the worker automatically re-sends `/register`.

3. **Standby Controller $\rightarrow$ Active Controller Health Poll (`GET /health` every `1.0s`):**
   - Separate from worker heartbeats! `FailoverManager` on the Standby pings `http://controller:8000/health` every second expecting `{"status": "ok", "role": "ACTIVE"}` ([standby_controller/src/failover.py](file:///c:/Users/ankit/Desktop/DistributedCloudStore/standby_controller/src/failover.py)).

---

## 3. Why Do We Need JournalNodes? (And Why 3 of Them?)

### Question: *"Can't the Standby Controller just read FSImage and EditLogs directly from the Active Controller?"*
**No — for three reasons:**
1. **The Active Controller might be dead!** When `docker stop controller` happens (or the machine loses power), its process and local volume are unreachable. If Standby depended on reading logs directly from Primary, failover would fail right when you need it most.
2. **Decoupled Shared Source of Truth (No Shared-Disk Corruption):** Having two coordinators read/write the same SQLite file directly creates file-lock contention and split-brain corruption. JournalNodes provide a clean HTTP quorum log service instead.
3. **Recovery Catch-Up:** When the crashed Primary restarts later, it reads missed edits (`txid > local_txid`) back from the JournalNodes to catch up with writes handled by the Standby during failover.

### Question: *"Why 3 JournalNodes instead of 1 or 2?"*
Quorum consensus requires a strict majority:
$$\text{Quorum} = \lfloor N / 2 \rfloor + 1$$

| # JournalNodes ($N$) | Quorum Needed | Max Node Failures Tolerated | Verdict |
| :---: | :---: | :---: | :--- |
| **1** | 1 | **0** | If that 1 JournalNode crashes, all writes fail (becomes a new SPOF). |
| **2** | $\lfloor 2/2 \rfloor + 1 = \mathbf{2}$ | **0** | Same fault tolerance as 1 node — if 1 of 2 goes down, you only have 1 ACK (< 2), so writes still stall! |
| **3** | $\lfloor 3/2 \rfloor + 1 = \mathbf{2}$ | **1** | **Minimum odd number for fault tolerance:** survives 1 JournalNode crash with zero write downtime, and any two 2-node quorums overlap on at least 1 node that has the newest `txid`. |

---

## 4. How Standby Controller Works

In normal operation (`STANDBY` mode):
- **Rejects client writes** (`POST`, `PATCH`, `DELETE` return `503`) so there is never a second competing writer (no split-brain).
- **Allows reads** (`GET /api/v1/objects`, metadata, downloads).
- **Tails EditLogs** (`EditLogSyncer`, every `1.0s`): calls `GET /v1/journal/edits?since_txid=<last_applied_txid>` on JournalNodes and replays every new operation into its own `/data/metadata.db`.
- **Checkpoints FSImage** (`FSImageManager`, every `10.0s` when new edits exist): dumps its SQLite snapshot to `fsimage_txid_<N>.json` and uploads it to all 3 JournalNodes (`POST /v1/journal/fsimage`).
- **Monitors Primary** (`FailoverManager`, every `1.0s`): triggers automatic promotion after `FAILOVER_TIMEOUT = 5.0s` of unreachable `/health`.

---

## 5. Exact Step-by-Step Sequence Flows

### Flow A: Worker Heartbeat & Worker Crash (`docker stop worker2`)
```
Normal (every 2s):
  worker1..4 ──POST /internal/workers/heartbeat {worker_id}──▶ Active & Standby Controllers
  Controller updates last_heartbeat timestamp

When worker2 stops:
  t = 0s    : docker stop worker2 (heartbeats from worker2 stop)
  t = 0..6s : Controller watchdog (_watchdog_loop, runs every 2s) sees last_heartbeat < 6.0s -> still HEALTHY
  t > 6.0s  : HEARTBEAT_TIMEOUT exceeded -> Controller marks worker2 = OFFLINE in SQLite
  t ~ 6-8s  : Watchdog scans all_chunks, finds chunks with active replicas < REPLICATION_FACTOR (2):
                1. Logs "Chunk <id> is UNDER-REPLICATED (Active: 1 / Required: 2)"
                2. Picks least-loaded healthy worker NOT holding this chunk (e.g. worker4)
                3. Fetches chunk bytes from surviving replica (e.g. worker1), verifies SHA-256
                4. PUT /internal/chunks/<id> to worker4 (atomic write + fsync + replace)
                5. Adds worker4 replica, removes worker2 replica in SQLite
                6. Logs OP_ADD_REPLICA + OP_REMOVE_REPLICA to JournalNodes (quorum >= 2/3 ACKs)
  t > 8s    : Replication Factor 2 is fully restored; client downloads succeed throughout!
```

### Flow B: Active Controller Crash, Automatic Failover & Recovery
```
Normal Operation:
  Client/UI ──▶ Active Controller (:8000) ──▶ Workers (PUT chunks)
                       │
                       └──▶ JournalNodes 1..3 (txid=N, >=2/3 ACKs)
                                  ▲
  Standby Controller (:8002) ─────┴── tails edits every 1s + checkpoints FSImage every 10s

When Active Controller crashes (docker stop controller):
  t = 0s    : Primary Controller stops.
  t = 1..5s : Standby FailoverManager polls http://controller:8000/health every 1s -> fails.
  t = 5.0s  : FAILOVER_TIMEOUT (5.0s) reached!
              Standby initiates FailoverManager.promote():
                1. Drains any final unapplied edits from JournalNodes (sync_once -> 0 data loss).
                2. Initializes its own JournalClient at latest txid.
                3. Flips role from "STANDBY" to "ACTIVE".
                4. Starts StandbyClusterManager watchdog (worker liveness + self-healing).
  t = 5-6s  : client-ui gateway polls /health on both controllers, sees standby-controller is ACTIVE,
              and switches traffic transparently ("Active: Standby (Failover)").
              Workers are already heartbeating to standby-controller via CONTROLLER_URLS!

During Failover:
  Client/UI ──▶ Promoted Standby (:8002) ──▶ Workers + JournalNodes (reads & new writes work!)

When Primary restarts (docker start controller):
  1. Primary calls POST http://standby-controller:8000/internal/ha/demote -> Standby steps down
     to STANDBY cleanly and resumes FailoverManager monitoring (prevents split-brain!).
  2. Primary reads its local ha_meta.last_txid (e.g., N) and queries JournalNodes for latest_txid (e.g., N+4).
  3. Primary fetches missed edits since_txid=N and replays them into Primary's SQLite DB -> caught up!
  4. Primary starts ClusterManager as the sole ACTIVE coordinator.
```

---

## 6. How to Justify Active-Passive (Active-Standby) vs. Active-Active

**Do NOT tell the TA:** *"Running two active containers was too costly on my PC."* (Both containers are already running on your PC anyway — `standby-controller` is a full container running 24/7!)

**Give this real distributed-systems justification instead:**
> *"We chose Active-Standby with Quorum JournalNodes — the exact model used by **Hadoop HDFS HA** and **GFS** — for **strong metadata consistency and split-brain prevention**, not hardware cost:*
> 1. *If two Active controllers accepted concurrent writes simultaneously without distributed locking, they could race on `txid` ordering, assign conflicting chunk placements, or overwrite/delete the same object out of order (split-brain).*
> 2. *Coordinating Active-Active writes would require distributed multi-leader locking or Paxos/Raft consensus on every metadata request, adding latency for zero real throughput gain.*
> 3. *Because our **data plane** already scales horizontally across 4 workers in parallel and the Controller only handles lightweight metadata, Active-Standby gives us **linear metadata ordering**, **zero split-brain**, and **automatic 5-second failover**."*

---

## 7. Likely TA Viva Questions & Quick Answers

1. **Q: What happens if 1 out of 3 JournalNodes crashes?**
   - **A:** Writes continue normally because quorum needs 2 out of 3 ACKs (`(3 // 2) + 1 = 2`).
2. **Q: What happens if 2 out of 3 JournalNodes crash?**
   - **A:** Quorum cannot be reached (only 1 ACK < 2), so metadata writes fail/reject cleanly (`RuntimeError` / HTTP error) rather than risking inconsistent state or data loss (CAP theorem: sacrifices write availability under majority partition to preserve consistency).
3. **Q: Why doesn't a `GET` download or `Verify SHA-256` increase `txid`?**
   - **A:** `txid` only counts metadata state mutations (`OP_CREATE_OBJECT`, `OP_ADD_CHUNK`, `OP_UPDATE_METADATA`, `OP_DELETE_OBJECT`, replica changes, worker registrations). Reads don't alter metadata tables, so no EditLog entry is created.
4. **Q: Why does Standby replay FSImage + EditLogs instead of just querying Primary's SQLite DB?**
   - **A:** Primary's SQLite file lives on Primary's private volume. If Primary crashes, that file is unreachable. Replicating EditLogs to 3 independent JournalNodes keeps the log available even when Primary is gone.
5. **Q: When does bit-rot auto-repair run vs. missing-worker self-healing?**
   - **A:** Missing-worker self-healing runs **proactively in a background watchdog every 2 seconds** after `HEARTBEAT_TIMEOUT = 6.0s`. Bit-rot repair runs **reactively on read (`GET`)**: when `retrieve_chunk_with_integrity` detects a chunk checksum mismatch, it serves the healthy replica immediately and repairs the bad worker file asynchronously in the background.
6. **Q: How does `client-ui` survive controller failure without the user changing URLs?**
   - **A:** `client-ui` (`:3000`) runs a stateless HA gateway that probes `/health` on both `controller:8000` and `standby-controller:8000` and automatically forwards requests to whichever coordinator reports `role == "ACTIVE"`.
7. **Q: Does `client-ui` store file IDs or talk directly to workers?**
   - **A:** No. `client-ui` has zero persistent storage (browser holds the fetched list only in tab RAM) and never touches workers — worker port `8001` is isolated inside Docker's internal `storage-net` bridge.
8. **Q: How do you prevent partial/corrupted chunk files if a worker crashes mid-write?**
   - **A:** In [worker/src/storage.py](file:///c:/Users/ankit/Desktop/DistributedCloudStore/worker/src/storage.py), workers write to a temporary file (`tempfile.mkstemp`), flush to physical disk with `os.fsync()`, and atomically swap it into place using `os.replace()`.

