(() => {
  const state = {
    page: 1,
    limit: 20,
    total: 0,
    objects: [],
    searchQuery: "",
    queuedFiles: [],
    isUploading: false,
    activeDrawerObject: null,
    deleteTarget: null,
    activeTab: "objects",
    lastObjectsError: false,
    lastServedBy: null,
  };

  // DOM helpers
  const $ = (id) => document.getElementById(id);

  function escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function formatBytes(bytes) {
    if (bytes === 0) return "0 B";
    if (!bytes && bytes !== 0) return "—";
    const units = ["B", "KB", "MB", "GB", "TB"];
    const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
    const val = bytes / Math.pow(1024, i);
    return `${val.toFixed(i === 0 ? 0 : 2)} ${units[i]}`;
  }

  function formatDate(iso) {
    if (!iso) return "—";
    try {
      const d = new Date(iso);
      return d.toLocaleString(undefined, {
        month: "short",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
      });
    } catch {
      return iso;
    }
  }

  function fileBadgeInfo(name, mime) {
    const ext = (name.split(".").pop() || "").toLowerCase();
    if (mime?.startsWith("image/") || ["png", "jpg", "jpeg", "gif", "webp", "svg"].includes(ext)) {
      return { label: ext.toUpperCase().slice(0, 4) || "IMG", cls: "img" };
    }
    if (mime === "application/pdf" || ext === "pdf") {
      return { label: "PDF", cls: "pdf" };
    }
    if (mime?.startsWith("video/") || ["mp4", "webm", "mov"].includes(ext)) {
      return { label: "VID", cls: "vid" };
    }
    if (mime?.startsWith("text/") || mime === "application/json" || ["txt", "md", "json", "csv", "log", "py", "sh"].includes(ext)) {
      return { label: ext.toUpperCase().slice(0, 4) || "TXT", cls: "txt" };
    }
    return { label: (ext || "BIN").toUpperCase().slice(0, 4), cls: "" };
  }

  function canPreview(obj) {
    const mime = obj.content_type || "";
    const ext = (obj.name.split(".").pop() || "").toLowerCase();
    return (
      mime.startsWith("image/") ||
      mime.startsWith("text/") ||
      mime.startsWith("video/") ||
      mime.startsWith("audio/") ||
      mime === "application/pdf" ||
      mime === "application/json" ||
      ["png", "jpg", "jpeg", "gif", "webp", "svg", "pdf", "txt", "md", "json", "csv", "log", "mp4", "webm"].includes(ext)
    );
  }

  function showToast(message, type = "info") {
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.innerHTML = `<span>${escapeHtml(message)}</span>`;
    $("toastContainer").appendChild(el);
    setTimeout(() => {
      el.remove();
    }, 3600);
  }

  async function copyText(text, label = "Copied") {
    try {
      await navigator.clipboard.writeText(text);
      showToast(`${label} to clipboard`, "success");
    } catch {
      showToast("Copy failed in this browser context", "error");
    }
  }

  async function apiFetch(url, options = {}) {
    const resp = await fetch(url, options);
    if (!resp.ok) {
      let msg = `HTTP ${resp.status}`;
      try {
        const data = await resp.json();
        msg = data.error || data.detail || msg;
      } catch {
        // ignore parse failure
      }
      throw new Error(msg);
    }
    if (resp.status === 204) return null;
    return resp.json();
  }

  // -------------------- Tabs --------------------
  function switchTab(tab) {
    state.activeTab = tab;
    $("tabBtnObjects").classList.toggle("active", tab === "objects");
    $("tabBtnCluster").classList.toggle("active", tab === "cluster");
    $("panelObjects").classList.toggle("active", tab === "objects");
    $("panelCluster").classList.toggle("active", tab === "cluster");
    if (tab === "cluster") {
      loadClusterAndHA();
    }
  }

  $("tabBtnObjects").addEventListener("click", () => switchTab("objects"));
  $("tabBtnCluster").addEventListener("click", () => switchTab("cluster"));

  // -------------------- Data Loaders --------------------
  async function loadGatewayAndClusterSummary() {
    try {
      const [ha, cluster] = await Promise.all([
        apiFetch("/proxy/ha/status"),
        apiFetch("/proxy/cluster/status").catch(() => null),
      ]);

      const dot = $("gatewayDot");
      const label = $("gatewayLabel");

      if (ha.active_controller) {
        const isPrimary = ha.active_controller.url.includes(":8000") && !ha.active_controller.url.includes("standby");
        dot.className = "status-dot online";
        label.textContent = isPrimary ? "Active: Primary" : "Active: Standby (Failover)";
        $("statControllerRole").textContent = `Served by ${ha.active_controller.url}`;

        if (state.lastObjectsError || (state.lastServedBy && state.lastServedBy !== ha.active_controller.url)) {
          state.lastServedBy = ha.active_controller.url;
          loadObjects();
        } else if (!state.lastServedBy) {
          state.lastServedBy = ha.active_controller.url;
        }
      } else {
        const anyStandby = (ha.controllers || []).find((c) => c.online);
        if (anyStandby) {
          dot.className = "status-dot standby";
          label.textContent = "Failover in progress...";
          $("statControllerRole").textContent = "Standby syncing";
        } else {
          dot.className = "status-dot offline";
          label.textContent = "Controllers Offline";
          $("statControllerRole").textContent = "No active coordinator";
        }
      }

      if (cluster) {
        $("statWorkerHealth").textContent = `${cluster.healthy_workers}/${cluster.total_workers}`;
        $("statTotalChunks").textContent = String(cluster.total_chunks ?? 0);
      } else {
        $("statWorkerHealth").textContent = "—";
        $("statTotalChunks").textContent = "—";
      }
    } catch {
      $("gatewayDot").className = "status-dot offline";
      $("gatewayLabel").textContent = "Gateway Unreachable";
    }
  }

  async function loadObjects() {
    try {
      const data = await apiFetch(`/proxy/objects?page=${state.page}&limit=${state.limit}`);
      state.lastObjectsError = false;
      if (data.served_by) state.lastServedBy = data.served_by;
      state.objects = data.objects || [];
      state.total = data.total || 0;

      const totalBytes = state.objects.reduce((sum, obj) => sum + (obj.size || 0), 0);
      $("statTotalObjects").textContent = String(state.total);
      $("statTotalSize").textContent = formatBytes(totalBytes);

      renderObjectsTable();
      renderPagination();
    } catch (err) {
      state.lastObjectsError = true;
      $("objectsTableBody").innerHTML = `
        <tr><td colspan="5" class="empty-cell">
          Could not load objects: ${escapeHtml(err.message)}
        </td></tr>
      `;
    }
  }

  async function refreshAll() {
    await Promise.all([loadGatewayAndClusterSummary(), loadObjects()]);
    if (state.activeTab === "cluster") {
      await loadClusterAndHA();
    }
  }

  $("globalRefreshBtn").addEventListener("click", () => {
    refreshAll();
    showToast("Refreshed", "info");
  });

  // -------------------- Render Object Table --------------------
  function renderObjectsTable() {
    const tbody = $("objectsTableBody");
    const q = state.searchQuery.trim().toLowerCase();

    const filtered = state.objects.filter((obj) => {
      if (!q) return true;
      const metaText = JSON.stringify(obj.custom_metadata || {}).toLowerCase();
      return (
        obj.name.toLowerCase().includes(q) ||
        obj.object_id.toLowerCase().includes(q) ||
        (obj.content_type || "").toLowerCase().includes(q) ||
        metaText.includes(q)
      );
    });

    $("objectCountLabel").textContent = q
      ? `${filtered.length} matching of ${state.objects.length} shown`
      : `${state.total} object${state.total === 1 ? "" : "s"}`;

    if (filtered.length === 0) {
      tbody.innerHTML = `
        <tr>
          <td colspan="5" class="empty-cell">
            ${q ? "No objects match your search filter." : "No objects stored yet. Drag & drop a file above to upload."}
          </td>
        </tr>
      `;
      return;
    }

    tbody.innerHTML = filtered
      .map((obj) => {
        const badge = fileBadgeInfo(obj.name, obj.content_type);
        const metaEntries = Object.entries(obj.custom_metadata || {});
        const tagsHtml =
          metaEntries.length === 0
            ? `<span class="muted text-xs">No tags</span>`
            : metaEntries
                .slice(0, 3)
                .map(([k, v]) => `<span class="pill">${escapeHtml(k)}: ${escapeHtml(v)}</span>`)
                .join("") +
              (metaEntries.length > 3
                ? `<span class="pill pill-blue">+${metaEntries.length - 3}</span>`
                : "");

        const previewBtn = canPreview(obj)
          ? `<button type="button" class="btn btn-ghost btn-sm" data-action="preview" data-id="${escapeHtml(obj.object_id)}">Preview</button>`
          : "";

        return `
          <tr>
            <td>
              <div class="file-cell" data-action="inspect" data-id="${escapeHtml(obj.object_id)}">
                <div class="file-badge ${badge.cls}">${escapeHtml(badge.label)}</div>
                <div>
                  <div class="file-name">${escapeHtml(obj.name)}</div>
                  <div class="file-sub">
                    <span class="mono">${escapeHtml(obj.object_id.slice(0, 8))}&hellip;</span>
                    <button type="button" class="copy-mini" data-action="copy-id" data-id="${escapeHtml(obj.object_id)}" title="Copy full Object ID">Copy ID</button>
                  </div>
                </div>
              </div>
            </td>
            <td>
              <div>${escapeHtml(formatBytes(obj.size))}</div>
              <div class="text-xs muted">${obj.total_chunks} chunk${obj.total_chunks === 1 ? "" : "s"} &bull; RF 2</div>
            </td>
            <td><div class="tags-wrap">${tagsHtml}</div></td>
            <td>
              <div class="text-sm">${escapeHtml(formatDate(obj.modified_at))}</div>
              <div class="text-xs muted">${escapeHtml(obj.content_type)}</div>
            </td>
            <td class="text-right">
              <div class="row-actions">
                ${previewBtn}
                <a class="btn btn-secondary btn-sm" href="/proxy/objects/${encodeURIComponent(obj.object_id)}" download="${escapeHtml(obj.name)}">Download</a>
                <button type="button" class="btn btn-secondary btn-sm" data-action="inspect" data-id="${escapeHtml(obj.object_id)}">Details</button>
                <button type="button" class="btn btn-danger-outline btn-sm" data-action="delete" data-id="${escapeHtml(obj.object_id)}">Delete</button>
              </div>
            </td>
          </tr>
        `;
      })
      .join("");
  }

  function renderPagination() {
    const totalPages = Math.max(1, Math.ceil(state.total / state.limit));
    $("paginationInfo").textContent = `Page ${state.page} of ${totalPages}`;
    $("prevPageBtn").disabled = state.page <= 1;
    $("nextPageBtn").disabled = state.page >= totalPages;
  }

  $("prevPageBtn").addEventListener("click", () => {
    if (state.page > 1) {
      state.page -= 1;
      loadObjects();
    }
  });

  $("nextPageBtn").addEventListener("click", () => {
    const totalPages = Math.max(1, Math.ceil(state.total / state.limit));
    if (state.page < totalPages) {
      state.page += 1;
      loadObjects();
    }
  });

  $("searchInput").addEventListener("input", (e) => {
    state.searchQuery = e.target.value;
    renderObjectsTable();
  });

  // Table row action delegation
  $("objectsTableBody").addEventListener("click", (e) => {
    const target = e.target.closest("[data-action]");
    if (!target) return;

    const action = target.dataset.action;
    const objectId = target.dataset.id;
    const obj = state.objects.find((o) => o.object_id === objectId);

    if (action === "copy-id") {
      e.stopPropagation();
      copyText(objectId, "Object ID copied");
    } else if (action === "inspect") {
      openInspector(objectId);
    } else if (action === "preview" && obj) {
      openPreview(obj);
    } else if (action === "delete" && obj) {
      openDeleteModal(obj);
    }
  });

  // -------------------- Metadata Key/Value Row Helper --------------------
  function createMetaRow(container, key = "", value = "") {
    const row = document.createElement("div");
    row.className = "meta-row";
    row.innerHTML = `
      <input type="text" class="input meta-key" placeholder="Key (e.g. project)" value="${escapeHtml(key)}" />
      <input type="text" class="input meta-val" placeholder="Value (e.g. CloudStore)" value="${escapeHtml(value)}" />
      <button type="button" class="btn btn-ghost btn-icon" title="Remove row">&times;</button>
    `;
    row.querySelector("button").addEventListener("click", () => row.remove());
    container.appendChild(row);
  }

  function readMetaRows(container) {
    const obj = {};
    container.querySelectorAll(".meta-row").forEach((row) => {
      const k = row.querySelector(".meta-key").value.trim();
      const v = row.querySelector(".meta-val").value.trim();
      if (k) {
        obj[k] = v;
      }
    });
    return obj;
  }

  // -------------------- Upload & Drag-Drop --------------------
  $("toggleMetaBuilderBtn").addEventListener("click", () => {
    const builder = $("uploadMetaBuilder");
    builder.classList.toggle("hidden");
    if (!builder.classList.contains("hidden") && $("uploadMetaRows").children.length === 0) {
      createMetaRow($("uploadMetaRows"), "project", "CloudStore");
    }
  });

  $("addUploadMetaRowBtn").addEventListener("click", () => {
    createMetaRow($("uploadMetaRows"));
  });

  function addFilesToQueue(fileList) {
    const incoming = Array.from(fileList || []);
    if (incoming.length === 0) return;
    for (const f of incoming) {
      state.queuedFiles.push({
        id: `${Date.now()}_${Math.random().toString(16).slice(2)}`,
        file: f,
        progress: 0,
        status: "pending", // pending | uploading | done | error
        message: "Ready",
      });
    }
    renderUploadQueue();
  }

  function renderUploadQueue() {
    const container = $("uploadQueueContainer");
    const listEl = $("uploadQueueList");

    if (state.queuedFiles.length === 0) {
      container.classList.add("hidden");
      listEl.innerHTML = "";
      return;
    }

    container.classList.remove("hidden");
    const totalSize = state.queuedFiles.reduce((acc, item) => acc + item.file.size, 0);
    $("uploadQueueSummary").textContent = `${state.queuedFiles.length} file${state.queuedFiles.length === 1 ? "" : "s"} (${formatBytes(totalSize)})`;

    listEl.innerHTML = state.queuedFiles
      .map((item) => {
        const fillCls = item.status === "done" ? "done" : item.status === "error" ? "error" : "";
        return `
          <div class="queue-item" id="queue_${item.id}">
            <div class="queue-item-top">
              <div>
                <strong>${escapeHtml(item.file.name)}</strong>
                <span class="muted text-xs">(${escapeHtml(formatBytes(item.file.size))})</span>
              </div>
              <span class="text-xs muted" id="qmsg_${item.id}">${escapeHtml(item.message)}</span>
            </div>
            <div class="progress-track">
              <div class="progress-fill ${fillCls}" id="qbar_${item.id}" style="width: ${item.progress}%"></div>
            </div>
          </div>
        `;
      })
      .join("");
  }

  const dropzone = $("dropzone");
  const fileInput = $("fileInput");

  dropzone.addEventListener("click", () => fileInput.click());
  dropzone.addEventListener("keydown", (e) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      fileInput.click();
    }
  });
  fileInput.addEventListener("change", (e) => {
    addFilesToQueue(e.target.files);
    fileInput.value = "";
  });

  ["dragenter", "dragover"].forEach((evt) => {
    dropzone.addEventListener(evt, (e) => {
      e.preventDefault();
      dropzone.classList.add("drag-over");
    });
  });

  ["dragleave", "drop"].forEach((evt) => {
    dropzone.addEventListener(evt, (e) => {
      e.preventDefault();
      dropzone.classList.remove("drag-over");
    });
  });

  dropzone.addEventListener("drop", (e) => {
    addFilesToQueue(e.dataTransfer.files);
  });

  $("clearQueueBtn").addEventListener("click", () => {
    if (state.isUploading) return;
    state.queuedFiles = [];
    renderUploadQueue();
  });

  function uploadSingleFile(item, metadataObj) {
    return new Promise((resolve) => {
      const xhr = new XMLHttpRequest();
      const formData = new FormData();
      formData.append("file", item.file);
      if (Object.keys(metadataObj).length > 0) {
        formData.append("metadata", JSON.stringify(metadataObj));
      }

      item.status = "uploading";
      item.message = "Uploading...";
      const bar = $(`qbar_${item.id}`);
      const msg = $(`qmsg_${item.id}`);

      xhr.upload.addEventListener("progress", (e) => {
        if (e.lengthComputable) {
          const pct = Math.round((e.loaded / e.total) * 90);
          item.progress = pct;
          if (bar) bar.style.width = `${pct}%`;
          if (msg) msg.textContent = pct < 90 ? `Uploading ${pct}%` : "Chunking & replicating...";
        }
      });

      xhr.addEventListener("load", () => {
        if (xhr.status >= 200 && xhr.status < 300) {
          item.status = "done";
          item.progress = 100;
          item.message = "Stored & replicated";
          if (bar) {
            bar.style.width = "100%";
            bar.classList.add("done");
          }
          if (msg) msg.textContent = "Stored & replicated";
          resolve(true);
        } else {
          let errText = `HTTP ${xhr.status}`;
          try {
            const parsed = JSON.parse(xhr.responseText);
            errText = parsed.error || parsed.detail || errText;
          } catch {
            // ignore
          }
          item.status = "error";
          item.message = errText;
          if (bar) {
            bar.style.width = "100%";
            bar.classList.add("error");
          }
          if (msg) msg.textContent = errText;
          resolve(false);
        }
      });

      xhr.addEventListener("error", () => {
        item.status = "error";
        item.message = "Network error";
        if (bar) {
          bar.style.width = "100%";
          bar.classList.add("error");
        }
        if (msg) msg.textContent = "Network error";
        resolve(false);
      });

      xhr.open("POST", "/proxy/objects");
      xhr.send(formData);
    });
  }

  $("startUploadBtn").addEventListener("click", async () => {
    if (state.isUploading) return;
    const pending = state.queuedFiles.filter((f) => f.status === "pending" || f.status === "error");
    if (pending.length === 0) return;

    state.isUploading = true;
    $("startUploadBtn").disabled = true;
    $("clearQueueBtn").disabled = true;

    const metaObj = readMetaRows($("uploadMetaRows"));
    let okCount = 0;

    for (const item of pending) {
      const ok = await uploadSingleFile(item, metaObj);
      if (ok) okCount += 1;
    }

    state.isUploading = false;
    $("startUploadBtn").disabled = false;
    $("clearQueueBtn").disabled = false;

    if (okCount > 0) {
      showToast(`Uploaded ${okCount} object${okCount === 1 ? "" : "s"} successfully`, "success");
      await refreshAll();
    } else {
      showToast("Upload failed. Check error details in queue.", "error");
    }
  });

  // -------------------- Inspector Drawer --------------------
  async function openInspector(objectId) {
    try {
      const detail = await apiFetch(`/proxy/objects/${encodeURIComponent(objectId)}/metadata`);
      state.activeDrawerObject = detail;

      const badge = fileBadgeInfo(detail.name, detail.content_type);
      $("drawerFileBadge").textContent = badge.label;
      $("drawerObjectName").textContent = detail.name;
      $("drawerObjectId").textContent = detail.object_id;

      $("drawerDownloadBtn").href = `/proxy/objects/${encodeURIComponent(detail.object_id)}`;
      $("drawerDownloadBtn").setAttribute("download", detail.name);
      $("drawerPreviewBtn").classList.toggle("hidden", !canPreview(detail));

      $("verifyBanner").className = "verify-banner hidden";
      $("verifyBanner").textContent = "";

      $("drawerProps").innerHTML = `
        <dt>Size</dt><dd>${escapeHtml(formatBytes(detail.size))} (${detail.size.toLocaleString()} bytes)</dd>
        <dt>MIME Type</dt><dd class="mono">${escapeHtml(detail.content_type)}</dd>
        <dt>Created</dt><dd>${escapeHtml(new Date(detail.created_at).toLocaleString())}</dd>
        <dt>Modified</dt><dd>${escapeHtml(new Date(detail.modified_at).toLocaleString())}</dd>
        <dt>SHA-256</dt>
        <dd class="mono text-xs">
          ${escapeHtml(detail.checksum)}
          <button type="button" class="copy-mini" id="copyChecksumBtn">Copy</button>
        </dd>
      `;
      $("copyChecksumBtn").addEventListener("click", () => copyText(detail.checksum, "SHA-256 copied"));

      // Populate metadata editor rows
      const metaContainer = $("drawerMetaRows");
      metaContainer.innerHTML = "";
      const entries = Object.entries(detail.custom_metadata || {});
      if (entries.length === 0) {
        createMetaRow(metaContainer);
      } else {
        entries.forEach(([k, v]) => createMetaRow(metaContainer, k, typeof v === "object" ? JSON.stringify(v) : String(v)));
      }

      // Chunks & Replicas
      const chunks = detail.chunks || [];
      $("drawerChunkCount").textContent = `${chunks.length} chunk${chunks.length === 1 ? "" : "s"}`;
      $("drawerChunksList").innerHTML =
        chunks.length === 0
          ? `<p class="muted text-sm">No chunk records available.</p>`
          : chunks
              .map(
                (ch) => `
                  <div class="chunk-card">
                    <div class="chunk-card-top">
                      <span>Chunk #${ch.chunk_index}</span>
                      <span>${escapeHtml(formatBytes(ch.size))} (${ch.size.toLocaleString()} B)</span>
                    </div>
                    <div class="mono text-xs muted">${escapeHtml(ch.chunk_id)}</div>
                    <div class="mono text-xs muted">SHA-256: ${escapeHtml(ch.checksum.slice(0, 24))}&hellip;</div>
                    <div class="chunk-replicas">
                      <span class="text-xs muted">Replicas:</span>
                      ${(ch.replicas || []).map((w) => `<span class="pill pill-green">${escapeHtml(w)}</span>`).join("")}
                    </div>
                  </div>
                `
              )
              .join("");

      $("inspectorBackdrop").classList.remove("hidden");
    } catch (err) {
      showToast(`Failed to inspect object: ${err.message}`, "error");
    }
  }

  function closeInspector() {
    $("inspectorBackdrop").classList.add("hidden");
    state.activeDrawerObject = null;
  }

  $("closeDrawerBtn").addEventListener("click", closeInspector);
  $("inspectorBackdrop").addEventListener("click", (e) => {
    if (e.target === $("inspectorBackdrop")) closeInspector();
  });

  $("addDrawerMetaRowBtn").addEventListener("click", () => {
    createMetaRow($("drawerMetaRows"));
  });

  $("saveDrawerMetaBtn").addEventListener("click", async () => {
    if (!state.activeDrawerObject) return;
    const currentMeta = readMetaRows($("drawerMetaRows"));
    const existingMeta = state.activeDrawerObject.custom_metadata || {};
    const payload = { ...currentMeta };

    // Mark removed keys as null (RFC 7396 merge patch) so the backend deletes them
    for (const key of Object.keys(existingMeta)) {
      if (!(key in currentMeta)) {
        payload[key] = null;
      }
    }

    if (Object.keys(payload).length === 0) {
      showToast("No metadata changes to save.", "info");
      return;
    }

    const btn = $("saveDrawerMetaBtn");
    btn.disabled = true;
    try {
      const updated = await apiFetch(
        `/proxy/objects/${encodeURIComponent(state.activeDrawerObject.object_id)}/metadata`,
        {
          method: "PATCH",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        }
      );
      showToast("Metadata updated without re-uploading chunks", "success");
      await openInspector(updated.object_id);
      await loadObjects();
    } catch (err) {
      showToast(`Metadata update failed: ${err.message}`, "error");
    } finally {
      btn.disabled = false;
    }
  });

  $("drawerPreviewBtn").addEventListener("click", () => {
    if (state.activeDrawerObject) openPreview(state.activeDrawerObject);
  });

  $("drawerDeleteBtn").addEventListener("click", () => {
    if (state.activeDrawerObject) openDeleteModal(state.activeDrawerObject);
  });

  $("drawerVerifyBtn").addEventListener("click", async () => {
    const obj = state.activeDrawerObject;
    if (!obj) return;
    const banner = $("verifyBanner");
    banner.className = "verify-banner pending";
    banner.textContent = "Downloading stream and computing SHA-256 in browser...";

    try {
      if (!window.crypto || !window.crypto.subtle) {
        throw new Error("WebCrypto SHA-256 requires localhost or HTTPS.");
      }
      const resp = await fetch(`/proxy/objects/${encodeURIComponent(obj.object_id)}`);
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const buffer = await resp.arrayBuffer();
      const digest = await window.crypto.subtle.digest("SHA-256", buffer);
      const hex = Array.from(new Uint8Array(digest))
        .map((b) => b.toString(16).padStart(2, "0"))
        .join("");

      if (hex === obj.checksum) {
        banner.className = "verify-banner ok";
        banner.innerHTML = `<strong>Integrity Verified:</strong> Computed SHA-256 matches stored digest (<span class="mono">${hex.slice(0, 16)}&hellip;</span>).`;
      } else {
        banner.className = "verify-banner err";
        banner.innerHTML = `<strong>Checksum Mismatch:</strong> Expected ${obj.checksum.slice(0, 16)}&hellip;, got ${hex.slice(0, 16)}&hellip;`;
      }
    } catch (err) {
      banner.className = "verify-banner err";
      banner.textContent = `Verification error: ${err.message}`;
    }
  });

  // -------------------- Preview Modal --------------------
  async function openPreview(obj) {
    const inlineUrl = `/proxy/objects/${encodeURIComponent(obj.object_id)}?inline=1`;
    const downloadUrl = `/proxy/objects/${encodeURIComponent(obj.object_id)}`;
    $("previewModalTitle").textContent = obj.name;
    $("previewModalSub").textContent = `${formatBytes(obj.size)} • ${obj.content_type}`;
    $("previewDownloadLink").href = downloadUrl;
    $("previewDownloadLink").setAttribute("download", obj.name);

    const body = $("previewModalBody");
    const mime = obj.content_type || "";
    const ext = (obj.name.split(".").pop() || "").toLowerCase();

    if (mime.startsWith("image/") || ["png", "jpg", "jpeg", "gif", "webp", "svg"].includes(ext)) {
      body.innerHTML = `<img src="${inlineUrl}" alt="${escapeHtml(obj.name)}" />`;
    } else if (mime === "application/pdf" || ext === "pdf") {
      body.innerHTML = `<iframe src="${inlineUrl}" title="${escapeHtml(obj.name)}"></iframe>`;
    } else if (mime.startsWith("video/") || ["mp4", "webm"].includes(ext)) {
      body.innerHTML = `<video src="${inlineUrl}" controls autoplay></video>`;
    } else if (mime.startsWith("audio/")) {
      body.innerHTML = `<audio src="${inlineUrl}" controls style="width:80%"></audio>`;
    } else {
      body.innerHTML = `<div class="preview-text">Loading text preview...</div>`;
      try {
        const resp = await fetch(inlineUrl);
        const txt = await resp.text();
        body.innerHTML = `<pre class="preview-text">${escapeHtml(txt.slice(0, 120000))}</pre>`;
      } catch (err) {
        body.innerHTML = `<div class="preview-text">Could not load preview: ${escapeHtml(err.message)}</div>`;
      }
    }

    $("previewModalBackdrop").classList.remove("hidden");
  }

  function closePreview() {
    $("previewModalBackdrop").classList.add("hidden");
    $("previewModalBody").innerHTML = "";
  }

  $("closePreviewBtn").addEventListener("click", closePreview);
  $("previewModalBackdrop").addEventListener("click", (e) => {
    if (e.target === $("previewModalBackdrop")) closePreview();
  });

  // -------------------- Delete Modal --------------------
  function openDeleteModal(obj) {
    state.deleteTarget = obj;
    $("deleteObjectName").textContent = obj.name;
    $("deleteModalBackdrop").classList.remove("hidden");
  }

  function closeDeleteModal() {
    state.deleteTarget = null;
    $("deleteModalBackdrop").classList.add("hidden");
  }

  $("closeDeleteModalBtn").addEventListener("click", closeDeleteModal);
  $("cancelDeleteBtn").addEventListener("click", closeDeleteModal);
  $("deleteModalBackdrop").addEventListener("click", (e) => {
    if (e.target === $("deleteModalBackdrop")) closeDeleteModal();
  });

  $("confirmDeleteBtn").addEventListener("click", async () => {
    if (!state.deleteTarget) return;
    const target = state.deleteTarget;
    const btn = $("confirmDeleteBtn");
    btn.disabled = true;

    try {
      await apiFetch(`/proxy/objects/${encodeURIComponent(target.object_id)}`, { method: "DELETE" });
      showToast(`Deleted "${target.name}"`, "success");
      closeDeleteModal();
      if (state.activeDrawerObject?.object_id === target.object_id) {
        closeInspector();
      }
      await refreshAll();
    } catch (err) {
      showToast(`Delete failed: ${err.message}`, "error");
    } finally {
      btn.disabled = false;
    }
  });

  // -------------------- Cluster & HA Tab --------------------
  async function loadClusterAndHA() {
    try {
      const [ha, cluster] = await Promise.all([
        apiFetch("/proxy/ha/status"),
        apiFetch("/proxy/cluster/status").catch(() => null),
      ]);

      // Controllers
      const controllers = ha.controllers || [];
      $("controllersGrid").innerHTML = controllers
        .map((c, idx) => {
          const isOnline = c.online;
          const role = c.role || "OFFLINE";
          const pillCls = !isOnline ? "pill-red" : role === "ACTIVE" ? "pill-green" : "pill-amber";
          const txid = c.ha?.current_txid ?? c.ha?.last_applied_txid ?? "—";
          const checkpoint = c.ha?.last_checkpoint_txid;
          const title = idx === 0 ? "Primary Controller" : "Standby Controller";

          return `
            <div class="node-card">
              <div class="node-card-top">
                <span class="node-name">${title}</span>
                <span class="pill ${pillCls}">${escapeHtml(isOnline ? role : "OFFLINE")}</span>
              </div>
              <div class="node-details">
                <div class="node-detail-row"><span>Endpoint</span><span class="mono">${escapeHtml(c.url)}</span></div>
                <div class="node-detail-row"><span>Latest TxID</span><span class="mono">${escapeHtml(String(txid))}</span></div>
                ${checkpoint !== undefined ? `<div class="node-detail-row"><span>FSImage TxID</span><span class="mono">${escapeHtml(String(checkpoint))}</span></div>` : ""}
              </div>
            </div>
          `;
        })
        .join("");

      // JournalNodes
      const journals = ha.journal_nodes || [];
      $("journalsGrid").innerHTML = journals
        .map((j, idx) => {
          const pillCls = j.online ? "pill-green" : "pill-red";
          const name = j.journal_node_id || j.node_id || `JournalNode ${idx + 1}`;
          return `
            <div class="node-card">
              <div class="node-card-top">
                <span class="node-name">${escapeHtml(name)}</span>
                <span class="pill ${pillCls}">${j.online ? "ONLINE" : "OFFLINE"}</span>
              </div>
              <div class="node-details">
                <div class="node-detail-row"><span>Endpoint</span><span class="mono">${escapeHtml(j.url)}</span></div>
                <div class="node-detail-row"><span>Latest TxID</span><span class="mono">${escapeHtml(String(j.latest_txid ?? "—"))}</span></div>
                <div class="node-detail-row"><span>Stored Edits</span><span class="mono">${escapeHtml(String(j.total_edits ?? "—"))}</span></div>
              </div>
            </div>
          `;
        })
        .join("");

      // Workers
      if (!cluster) {
        $("workersGrid").innerHTML = `<div class="card">Cluster worker data unavailable right now.</div>`;
        $("underReplicatedBox").classList.add("hidden");
        return;
      }

      const underRep = cluster.under_replicated_chunks || [];
      $("replicationHealthBadge").innerHTML =
        underRep.length === 0
          ? `<span class="pill pill-green">All ${cluster.total_chunks} chunks healthy (RF=2)</span>`
          : `<span class="pill pill-amber">${underRep.length} under-replicated (healing)</span>`;

      const nowSec = Date.now() / 1000;
      $("workersGrid").innerHTML = (cluster.workers || [])
        .map((w) => {
          const healthy = w.status === "HEALTHY";
          const age = w.last_heartbeat ? `${Math.max(0, Math.round(nowSec - w.last_heartbeat))}s ago` : "—";
          return `
            <div class="node-card">
              <div class="node-card-top">
                <span class="node-name">${escapeHtml(w.worker_id)}</span>
                <span class="pill ${healthy ? "pill-green" : "pill-red"}">${escapeHtml(w.status)}</span>
              </div>
              <div class="node-details">
                <div class="node-detail-row"><span>Address</span><span class="mono">${escapeHtml(w.host)}:${w.port}</span></div>
                <div class="node-detail-row"><span>Heartbeat</span><span>${escapeHtml(age)}</span></div>
              </div>
            </div>
          `;
        })
        .join("");

      if (underRep.length > 0) {
        $("underReplicatedBox").className = "alert-box";
        $("underReplicatedBox").innerHTML = `<strong>Self-Healing Active:</strong> ${underRep.length} chunk(s) currently below replication factor 2 and queued for automatic re-replication.`;
      } else {
        $("underReplicatedBox").className = "hidden";
      }
    } catch (err) {
      showToast(`Cluster status error: ${err.message}`, "error");
    }
  }

  $("refreshClusterBtn").addEventListener("click", loadClusterAndHA);

  // -------------------- Boot & Background Poll --------------------
  refreshAll();
  setInterval(() => {
    loadGatewayAndClusterSummary();
    if (state.activeTab === "cluster") {
      loadClusterAndHA();
    }
  }, 5000);
})();

