# TA Demonstration Guide — Mini Distributed Cloud Object Store

This guide walks through the live demonstration step by step, starting from a freshly booted Windows PC. It pairs **PowerShell commands** with **what to show the TA in the Client Web UI (`http://localhost:3000`)** so every requirement in `Mini_Distributed_Cloud_Object_Store.pdf` and our High Availability (HA) extension is easy to verify.

---

## Quick Reference: Ports & Services

| Service | URL / Port | Purpose |
| :--- | :--- | :--- |
| **Client Web UI** | `http://localhost:3000` | User/client storage console (auto-routes to active controller) |
| **Primary Controller** | `http://localhost:8000` | Active metadata & chunk coordinator |
| **Standby Controller** | `http://localhost:8002` | Hot standby coordinator + FSImage checkpointer |
| **JournalNodes 1–3** | `http://localhost:8011`–`8013` | 3-node quorum EditLog & FSImage store |
| **Workers 1–4** | Internal port `8001` | 4 persistent storage nodes (`worker1`–`worker4`) |

---

## Part 1: Fresh Boot Setup & Initial Cluster State

### 1.1 Commands to Run After Turning On the Computer

1. Make sure **Docker Desktop** is open and running (green status in the bottom-left of Docker Desktop).
2. Open **PowerShell**, navigate to the project folder, and start the entire cluster:

```powershell
cd C:\Users\ankit\Desktop\DistributedCloudStore
docker compose up -d --build
```

3. Wait ~10 seconds for workers to register heartbeats, then confirm all **10 containers** are `Up`:

```powershell
docker compose ps
```

4. *(Optional)* Run the automated unit test suite to show core database, atomic storage, journaling, and FSImage tests pass:

```powershell
python -m unittest discover -s tests -v
```

### 1.2 What to Open & Show the TA (Initial Cluster State)

Open **`http://localhost:3000`** in your browser.

1. Look at the **top-right status pill**: it should show **`Active: Primary`** with a green dot.
2. Click the **`Cluster & HA`** tab in the top navigation bar and point out the grading configuration (**PDF Sections 2 & 9**):
   - **Coordinators:** `Primary Controller` (`ACTIVE`) and `Standby Controller` (`STANDBY`).
   - **Storage Workers:** All **4 workers** (`worker1`, `worker2`, `worker3`, `worker4`) are `HEALTHY` with recent heartbeats (`0s–2s ago`), backed by persistent Docker volumes (`/data`).
   - **Quorum JournalNodes:** `journalnode1`, `journalnode2`, `journalnode3` are all `ONLINE`.
   - **Replication Banner:** Shows **`All <N> chunks healthy (RF=2)`**.
3. Switch back to the **`My Objects`** tab and show the 4 top KPI cards (`Stored Objects`, `Storage Used`, `Cluster Chunks — 1 MB slices • 2x replicated`, `Worker Health: 4/4`).

---

## Part 2: Upload Any Image (Object Storage, Chunking & Replication)

This covers **PDF Section 10: Object Storage, Chunking and Distribution (> 1 MB), and Replication (RF = 2)**.

> **Recommended sample file:** `image_to_add.png` in the project folder (`2,550,637 bytes` ≈ `2.43 MB`, which cleanly slices into three chunks: `1 MB + 1 MB + 0.43 MB`), or any image on your computer larger than 1 MB.

### 2.1 How to Upload in the UI

1. In the **`My Objects`** tab, click **`+ Custom Metadata`** on the Upload card and add tags, for example:
   - `project` = `CloudStore`
   - `owner` = `student`
2. Drag and drop `image_to_add.png` (or any >1 MB image) into the upload dropzone (or click **browse from device**).
3. Click **`Upload All`**. Show the TA the live progress bar completing with **`Stored & replicated`**.

### 2.2 What to Show the TA After Uploading

1. **Object Browser Table:**
   - The new image appears immediately with its name, shortened `Object ID` (with **Copy ID**), total size (`2.43 MB • 3 chunks • RF 2`), custom metadata pills, and MIME type (`image/png`).
   - Click **`Preview`** to render the reconstructed image directly from the cluster's streamed chunks, then close the preview.
2. **Inspector Drawer (Chunking, Replication & Integrity):**
   - Click **`Details`** (or click the filename row) to open the slide-over inspector.
   - **Object Properties:** Point out the unique `Object ID`, byte size, `MIME Type`, `Created` / `Modified` timestamps, and full-file **`SHA-256`** digest (**PDF Section 3**).
   - **Chunk & Replica Map:** Scroll down in the drawer and show:
     - **Chunk #0:** `1.00 MB` (`1,048,576 B`), unique chunk ID `<object_id>_chunk_0`, chunk SHA-256, and **2 distinct worker badges** (e.g., `worker1`, `worker3`).
     - **Chunk #1:** `1.00 MB` (`1,048,576 B`), stored on **2 distinct workers**.
     - **Chunk #2:** `442.86 KB` (`453,485 B`), final chunk `< 1 MB`, stored on **2 distinct workers**.
     - Point out that chunks are spread across workers and **no chunk ever places both replicas on the same worker**.
3. **End-to-End Integrity Verification (Matching Original):**
   - Click **`Verify SHA-256`** at the top of the drawer. The browser downloads the streamed object and computes its SHA-256 via WebCrypto — show the green **`Integrity Verified: Computed SHA-256 matches stored digest`** banner.
   - *(Optional PowerShell double-check)* Download via UI (**`Download`** button) and compare hashes against the original file:

```powershell
Get-FileHash image_to_add.png, "$env:USERPROFILE\C:\Users\ankit\Desktop\DistributedCloudStore\image_to_add.png" -Algorithm SHA256 | Format-Table -AutoSize
```

---

## Part 3: Core Rubric Demonstrations (PDF Section 10)

### 3.1 Metadata Retrieval & Update Without Re-Uploading

**In the UI:**
1. Keep the **`Details`** inspector drawer open for your uploaded image.
2. Under **Custom Metadata**, click **`+ Add Key`** and add or edit fields, e.g.:
   - `status` = `approved`
   - `grade` = `A+`
3. Click **`Save Metadata`**.
4. Show the TA:
   - Toast confirmation: **`Metadata updated without re-uploading chunks`**.
   - The **`Modified`** timestamp updated, **`Object ID`** stayed identical, and all chunk IDs & SHA-256 hashes remained untouched.
   - The new tag pills appear in the **My Objects** table.

*(Optional CLI check to show the raw REST `PATCH` / `GET` endpoints — replace `<OBJECT_ID>` using the **Copy ID** button):*

```powershell
curl.exe -s http://localhost:8000/api/v1/objects/<OBJECT_ID>/metadata | python -m json.tool
```

---

### 3.2 Worker Failure & Self-Healing (`worker2`)

**Goal:** Prove the system detects a dead worker, continues serving downloads from the surviving replica, automatically re-replicates under-replicated chunks to restore `RF=2`, and re-integrates the worker on restart (**PDF Section 7**).

> **Tip:** Before stopping `worker2`, look at the **Chunk & Replica Map** in the UI (or check `docker compose ps`) so you know which chunks currently sit on `worker2`. If your image has no chunks on `worker2`, upload one more small/medium image or check which worker holds a chunk and stop `worker2` as required by the PDF (`docker stop worker2`).

**Step 1 — Stop `worker2` in PowerShell:**

```powershell
docker stop worker2
Start-Sleep -Seconds 8
```

**Step 2 — What to Show in the UI During Failure:**
1. Open the **`Cluster & HA`** tab and click **`Refresh Topology`** (or wait up to 5 seconds for auto-refresh):
   - **`worker2`** is marked **`OFFLINE`** (red pill).
   - Top summary shows **`Worker Health: 3/4`**.
   - If self-healing is still running, the yellow **`Self-Healing Active`** banner appears; within seconds, it finishes and returns to **`All <N> chunks healthy (RF=2)`**.
2. Switch to **`My Objects`**, open **`Details`** on your image, and show:
   - Click **`Verify SHA-256`** (or **`Download`** / **`Preview`**): **the object is still 100% downloadable with matching SHA-256** from surviving workers.
   - Look at the **Chunk & Replica Map**: any chunk that was on `worker2` has now been **automatically re-replicated** onto another healthy worker (`worker1`, `worker3`, or `worker4`) so every chunk still has **2 replicas**!

**Step 3 — Show Controller Failure & Healing Logs in PowerShell:**

```powershell
docker compose logs --since 2m controller | Select-String "timed out|UNDER-REPLICATED|Self-healing complete"
```

**Step 4 — Restart `worker2` & Show Recovery:**

```powershell
docker start worker2
Start-Sleep -Seconds 5
```

- Refresh **`Cluster & HA`** in the UI and show **`worker2`** is back to **`HEALTHY`** (`4/4` healthy workers) and all chunks maintain replication factor 2.

---

### 3.3 Data Integrity & Bit-Rot Auto-Repair

**Goal:** Deliberately corrupt a chunk file on disk, prove the controller detects the SHA-256 mismatch, serves clean data to the client from the healthy replica, and automatically overwrites the corrupted chunk on disk (**PDF Section 8**).

**Step 1 — Pick a chunk and corrupt one replica on disk:**
1. In the UI, open **`Details`** on your uploaded image and note **Chunk #0**'s `chunk_id` and its **first replica worker** (e.g. `worker1` or `worker3`).
2. Run these commands in PowerShell (replace `<CHUNK_ID>` and `<WORKER>` with the values from Chunk #0):

```powershell
$ChunkId = "<CHUNK_ID>"
$BadWorker = "<WORKER>"

# Show valid checksum before corruption
docker exec $BadWorker sha256sum "/data/$ChunkId"

# Inject corrupted bytes directly onto the worker volume
docker exec $BadWorker sh -c "printf 'CORRUPTED_BYTES_INJECTION' > /data/$ChunkId"

# Confirm the on-disk chunk checksum is now corrupted (different hash)
docker exec $BadWorker sha256sum "/data/$ChunkId"
```

Show the TA the two different hashes: the file on `$BadWorker` is genuinely corrupted on disk.

**Step 2 — Trigger Detection & Auto-Repair via the UI:**
1. Go back to the browser UI for that object and click **`Verify SHA-256`** (or **`Preview`** / **`Download`**).
2. Point out to the TA:
   - The UI **still passes SHA-256 verification** (and displays/downloads the intact image with zero errors) because the Controller detected the bad chunk and seamlessly fell back to the healthy replica!

**Step 3 — Prove Detection & On-Disk Auto-Repair in PowerShell:**

```powershell
# 1. Show the security warning + auto-repair log in the Controller
docker compose logs --since 2m controller | Select-String "Corruption|corrupted|Auto-repairing|repaired"

# 2. Verify the corrupted chunk file on disk has been restored to its original SHA-256 hash
Start-Sleep -Seconds 2
docker exec $BadWorker sha256sum "/data/$ChunkId"
```

Compare that restored hash with the original hash from Step 1 (and with Chunk #0's SHA-256 in the UI's **Chunk & Replica Map**) — they match identically.

---

### 3.4 List & Delete Objects

1. In **`My Objects`**, demonstrate the search bar (filter by filename or metadata tag like `approved`) and pagination bar.
2. Upload a quick small test file (or select a secondary file), click **`Delete`**, confirm **`Delete Permanently`**, and show the TA it is removed from the object table and chunk counts decrease accordingly.

*(Optional PowerShell check verifying `HTTP 404` after delete — replace `<DELETED_ID>`):*

```powershell
curl.exe -i -s http://localhost:8000/api/v1/objects/<DELETED_ID>
```

---

## Part 4: Extra Extensions (Active/Standby HA, Quorum JournalNodes & FSImage)

Explain briefly to the TA what we added beyond the baseline:
1. **Eliminated Controller Single Point of Failure (SPOF):** Modeled after **Hadoop HDFS QJM**, every metadata mutation is committed to a majority quorum ($\ge 2$ of $3$) of independent **JournalNodes** with monotonic `txid`s, tailed continuously by a hot **Standby Controller** with periodic **FSImage** snapshots and automatic **5-second failover**.
2. **Crash-Consistent Worker Storage:** Workers write chunks using `tempfile` + `os.fsync()` + atomic `os.replace()` so partial writes never occur.

### 4.1 Show Quorum JournalNodes, EditLogs & FSImage Checkpoints

**In the UI:**
1. Open the **`Cluster & HA`** tab and show the TA:
   - **Primary Controller:** `ACTIVE` with `Latest TxID`.
   - **Standby Controller:** `STANDBY` with matching `Latest TxID` and `FSImage TxID`.
   - **3 Quorum JournalNodes (`journalnode1`–`3`):** All `ONLINE` with identical `Latest TxID` and `Stored Edits` counts.

**In PowerShell (show raw EditLog transactions & trigger an FSImage Checkpoint):**

```powershell
# Inspect append-only EditLog transactions committed across JournalNode 1
curl.exe -s "http://localhost:8011/v1/journal/edits?since_txid=0" | python -m json.tool

# Trigger an on-demand FSImage snapshot checkpoint on the Standby Controller
curl.exe -s -X POST http://localhost:8002/internal/ha/checkpoint | python -m json.tool
```

Show the TA that every operation (`OP_REGISTER_WORKER`, `OP_CREATE_OBJECT`, `OP_ADD_CHUNK`, `OP_UPDATE_METADATA`, etc.) has a sequential monotonic `txid`.

---

### 4.2 Simulate Primary Controller Crash & Zero-Downtime Failover

**Step 1 — Kill the Primary Controller in PowerShell:**

```powershell
docker stop controller
```

**Step 2 — Watch Automatic Promotion (~5–6 seconds):**
Wait ~6 seconds, then look at the UI (or click **`Refresh`**):
1. In the **top-right status pill**, notice the gateway automatically flips from **`Active: Primary`** to **`Active: Standby (Failover)`** (green dot)!
2. Open the **`Cluster & HA`** tab:
   - `Primary Controller` shows **`OFFLINE`**.
   - `Standby Controller` automatically promoted itself to **`ACTIVE`** with the latest `txid`.

*(Optional PowerShell confirmation on port `8002`):*

```powershell
curl.exe -s http://localhost:8002/internal/ha/status | python -m json.tool
```

**Step 3 — Prove Zero Data Loss & Full Read/Write Availability in the UI:**
1. Go to **`My Objects`**:
   - Click **`Details`** on your existing `image_to_add.png` and click **`Verify SHA-256`** (or **`Preview`** / **`Download`**). It downloads cleanly with **100% SHA-256 match** even though the primary controller container is stopped!
2. **Prove Writes Still Work:**
   - Drag and drop any file into the upload zone (or re-upload an image with a new tag like `ha_test: after_failover`) and click **`Upload All`**.
   - It uploads, chunks, and replicates cleanly through the promoted Standby Controller with zero downtime!

---

### 4.3 Restore Cluster Back to Normal Active / Standby State

After finishing the HA demo, simply start the primary controller back up:

```powershell
docker start controller
```

On startup, Primary automatically:
1. Sends a graceful demotion signal (`POST /internal/ha/demote`) to the promoted Standby so **both are never `ACTIVE` at the same time (no split-brain)**.
2. Catches up any edits written during failover from the JournalNodes (`txid`).
3. Takes over as `ACTIVE`, while Standby resumes `STANDBY` monitoring.

Wait ~5 seconds and refresh `http://localhost:3000` -> **`Cluster & HA`** to verify **`Primary Controller`** is `ACTIVE` and **`Standby Controller`** automatically returned to `STANDBY`.

