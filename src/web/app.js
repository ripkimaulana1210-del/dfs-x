"use strict";

const state = {
  files: [],
  cluster: null,
  events: [],
  selectedFileId: null,
  activeView: "storage",
  pollTimer: null,
  clusterHealth: null,
  masterUnavailable: false,
  filesUnavailable: false,
  recoveryPending: false,
  pendingDeleteIds: new Set()
};

const notifications = window.DFSXNotifications;

const viewDetails = {
  storage: { title: "Cloud Storage", breadcrumb: "Cloud Storage" },
  cluster: { title: "Cluster & Fault Recovery", breadcrumb: "Cluster & Recovery" },
  benchmarks: { title: "Benchmark Analytics", breadcrumb: "Benchmark Analytics" }
};

function setTheme(theme) {
  const activeTheme = theme === "dark" ? "dark" : "light";
  document.documentElement.dataset.theme = activeTheme;

  const toggle = document.getElementById("btn-theme-toggle");
  if (toggle) {
    const nextTheme = activeTheme === "dark" ? "light" : "dark";
    const action = nextTheme === "dark" ? "Aktifkan mode gelap" : "Aktifkan mode terang";
    toggle.setAttribute("aria-label", action);
    toggle.title = action;
  }

  try {
    localStorage.setItem("dfsx.theme", activeTheme);
  } catch (_) {
    // Theme still applies for this session when storage is unavailable.
  }
}

function setSidebarCollapsed(isCollapsed) {
  const shell = document.getElementById("app-shell");
  const toggle = document.getElementById("btn-collapse-sidebar");
  shell.classList.toggle("sidebar-collapsed", isCollapsed);
  toggle.setAttribute("aria-expanded", String(!isCollapsed));
  toggle.setAttribute("aria-label", isCollapsed ? "Perluas sidebar" : "Ciutkan sidebar");
  toggle.title = isCollapsed ? "Perluas sidebar" : "Ciutkan sidebar";

  try {
    localStorage.setItem("dfsx.sidebarCollapsed", String(isCollapsed));
  } catch (_) {
    // Sidebar state still applies for this session when storage is unavailable.
  }
}

function closeMobileSidebar() {
  const shell = document.getElementById("app-shell");
  shell.classList.remove("sidebar-open");
  document.getElementById("btn-mobile-nav").setAttribute("aria-expanded", "false");
  document.getElementById("btn-mobile-nav").setAttribute("aria-label", "Buka navigasi");
}

// ---------------------------------------------------------------------------
// Formatting & Utilities
// ---------------------------------------------------------------------------

function formatBytes(bytes) {
  if (bytes == null || isNaN(bytes)) return "0 B";
  if (bytes === 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const idx = Math.min(units.length - 1, Math.floor(Math.log(bytes) / Math.log(1024)));
  const val = bytes / Math.pow(1024, idx);
  return `${val >= 10 || idx === 0 ? val.toFixed(0) : val.toFixed(2)} ${units[idx]}`;
}

function formatTime(epochMs) {
  const d = new Date(epochMs);
  return d.toLocaleTimeString("id-ID", { hour12: false });
}

function escapeHtml(str) {
  return String(str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function statusBadge(status) {
  const s = String(status || "").toUpperCase();
  const cls =
    s === "ONLINE" || s === "HEALTHY"
      ? "badge-healthy"
      : s === "DEGRADED"
        ? "badge-degraded"
        : "badge-offline";
  return `<span class="badge ${cls}">${escapeHtml(s)}</span>`;
}

// ---------------------------------------------------------------------------
// Navigation: Landing Screen <-> App Workspace
// ---------------------------------------------------------------------------

function enterWorkspace() {
  document.getElementById("landing-screen").classList.add("hidden");
  document.getElementById("app-shell").classList.remove("hidden");
  window.location.hash = "app";
  refreshAll();
}

function backToLanding() {
  closeInspector();
  closeMobileSidebar();
  document.getElementById("app-shell").classList.add("hidden");
  document.getElementById("landing-screen").classList.remove("hidden");
  history.replaceState(null, "", window.location.pathname);
}

function switchView(viewName) {
  if (!viewDetails[viewName]) {
    return;
  }

  state.activeView = viewName;
  document.querySelectorAll(".nav-tab").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.view === viewName);
    if (btn.dataset.view === viewName) {
      btn.setAttribute("aria-current", "page");
    } else {
      btn.removeAttribute("aria-current");
    }
  });
  ["storage", "cluster", "benchmarks"].forEach((name) => {
    document.getElementById(`view-${name}`).classList.toggle("hidden", name !== viewName);
  });
  document.getElementById("page-title").textContent = viewDetails[viewName].title;
  document.getElementById("page-breadcrumb").textContent = viewDetails[viewName].breadcrumb;
  document.getElementById("btn-quick-upload").classList.toggle("hidden", viewName !== "storage");
  closeMobileSidebar();
  if (viewName === "benchmarks") {
    loadBenchmarks();
  }
}

// ---------------------------------------------------------------------------
// API Fetching & Live Polling
// ---------------------------------------------------------------------------

async function fetchJson(url, options) {
  const resp = await fetch(url, options);
  if (!resp.ok) {
    let detail = `HTTP ${resp.status}`;
    try {
      const body = await resp.json();
      if (body.detail) detail = body.detail;
    } catch (_) {
      // ignore non-json error bodies
    }
    throw new Error(detail);
  }
  return resp.json();
}

async function refreshCluster() {
  try {
    const [cluster, eventsResp] = await Promise.all([
      fetchJson("/api/cluster/status"),
      fetchJson("/api/cluster/events?limit=60")
    ]);
    if (state.masterUnavailable) {
      state.masterUnavailable = false;
      notifications.toast.success("Koneksi ke Master Coordinator pulih.");
    }
    state.cluster = cluster;
    state.events = eventsResp.events || [];
    renderClusterStatus();
    renderEvents();
  } catch (err) {
    const landingTxt = document.getElementById("landing-cluster-status");
    if (landingTxt) landingTxt.textContent = "Master Coordinator offline / unreachable";
    if (!state.masterUnavailable) {
      notifications.toast.error("Master Coordinator tidak dapat dihubungi.", { duration: 12000 });
      state.masterUnavailable = true;
    }
  }
}

async function refreshFiles() {
  try {
    const data = await fetchJson("/api/files");
    state.files = data.files || [];
    state.filesUnavailable = false;
    renderFilesTable();
  } catch (err) {
    if (!state.filesUnavailable) {
      notifications.toast.error(`Gagal memuat daftar file: ${err.message}`, { duration: 10000 });
      state.filesUnavailable = true;
    }
  }
}

async function refreshAll() {
  await Promise.all([refreshCluster(), refreshFiles()]);
  if (state.selectedFileId) {
    await refreshInspector(state.selectedFileId, false);
  }
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

function renderClusterStatus() {
  const c = state.cluster;
  if (!c) return;

  const currentHealth = c.online_nodes === 0
    ? "offline"
    : c.offline_nodes > 0 || c.under_replicated_chunks > 0
      ? "degraded"
      : "healthy";
  if (state.clusterHealth !== currentHealth && currentHealth !== "healthy") {
    if (currentHealth === "offline") {
      notifications.toast.error("Semua Data Node sedang offline.", { duration: 10000 });
    } else {
      notifications.toast.warning("Ada Data Node offline atau replika yang belum lengkap.");
    }
  } else if (state.clusterHealth && state.clusterHealth !== currentHealth) {
    notifications.toast.success("Cluster kembali sehat dan seluruh replika tersedia.");
  }
  state.clusterHealth = currentHealth;

  const landingEl = document.getElementById("landing-cluster-status");
  if (landingEl) {
    landingEl.textContent = `${c.online_nodes}/${c.total_nodes} Nodes Online · Replication Factor ${c.replication_factor}`;
  }

  const pill = document.getElementById("topbar-health-pill");
  const pillText = document.getElementById("topbar-health-text");
  pill.classList.remove("degraded", "offline");
  if (c.online_nodes === 0) {
    pill.classList.add("offline");
  } else if (c.offline_nodes > 0 || c.under_replicated_chunks > 0) {
    pill.classList.add("degraded");
  }
  pillText.textContent = `${c.online_nodes}/${c.total_nodes} Nodes Online · RF ${c.replication_factor}`;

  document.getElementById("kpi-total-files").textContent = String(c.total_files);
  document.getElementById("kpi-total-chunks").textContent = `${c.total_chunks} chunks terpartisi`;
  document.getElementById("kpi-storage-free").textContent = formatBytes(c.free_storage_bytes);
  document.getElementById("kpi-storage-total").textContent = `dari ${formatBytes(c.total_storage_bytes)} total`;
  document.getElementById("kpi-nodes-online").textContent = `${c.online_nodes} / ${c.total_nodes}`;
  document.getElementById("kpi-rf-info").textContent = `Replication Factor = ${c.replication_factor}`;
  document.getElementById("kpi-under-rep").textContent = String(c.under_replicated_chunks);
  document.getElementById("kpi-under-rep-note").textContent =
    c.under_replicated_chunks === 0
      ? "Seluruh replika sehat"
      : `${c.under_replicated_chunks} chunk menunggu pemulihan`;

  document.getElementById("master-config-summary").textContent =
    `Chunk ${formatBytes(c.chunk_size)} · RF = ${c.replication_factor}`;
  document.getElementById("dropzone-config-hint").textContent =
    `Setiap file otomatis dipartisi menjadi chunk ${formatBytes(c.chunk_size)}, diverifikasi SHA-256, dan direplikasi paralel (RF = ${c.replication_factor}).`;

  const grid = document.getElementById("nodes-grid");
  if (!c.nodes || c.nodes.length === 0) {
    grid.innerHTML = `<div class="empty-cell muted">Belum ada Data Node yang terdaftar. Jalankan Data Nodes agar muncul di sini.</div>`;
    return;
  }

  grid.innerHTML = c.nodes
    .map((n) => {
      const diskPct = n.disk_total_bytes > 0 ? Math.min(100, Math.round((n.disk_used_bytes / n.disk_total_bytes) * 100)) : 0;
      return `
        <div class="node-card">
          <div class="node-card-head">
            <div>
              <div class="mono"><strong>${escapeHtml(n.node_id)}</strong></div>
              <div class="mono muted" style="font-size:12px;">${escapeHtml(n.host)}:${n.port}</div>
            </div>
            ${statusBadge(n.status)}
          </div>
          <div class="node-metrics">
            <div class="metric-box">
              <div class="label">CPU</div>
              <div class="val mono">${n.status === "ONLINE" ? n.cpu_percent.toFixed(1) + "%" : "-"}</div>
            </div>
            <div class="metric-box">
              <div class="label">RAM</div>
              <div class="val mono">${n.status === "ONLINE" ? n.memory_percent.toFixed(1) + "%" : "-"}</div>
            </div>
            <div class="metric-box">
              <div class="label">Chunks</div>
              <div class="val mono">${n.chunk_count}</div>
            </div>
            <div class="metric-box">
              <div class="label">Heartbeat</div>
              <div class="val mono">${n.seconds_since_heartbeat.toFixed(1)}s ago</div>
            </div>
            <div class="metric-box" title="Total dikirim: ${formatBytes(n.net_bytes_sent || 0)}">
              <div class="label">Net TX</div>
              <div class="val mono">${n.status === "ONLINE" ? `${(n.net_tx_kbps || 0).toFixed(1)} KB/s` : "-"}</div>
            </div>
            <div class="metric-box" title="Total diterima: ${formatBytes(n.net_bytes_recv || 0)}">
              <div class="label">Net RX</div>
              <div class="val mono">${n.status === "ONLINE" ? `${(n.net_rx_kbps || 0).toFixed(1)} KB/s` : "-"}</div>
            </div>
          </div>
          <div>
            <div style="display:flex; justify-content:space-between; font-size:12px;">
              <span class="muted">Disk Free</span>
              <span class="mono">${formatBytes(n.disk_free_bytes)}</span>
            </div>
            <div class="disk-bar"><div class="disk-bar-fill" style="width:${diskPct}%"></div></div>
          </div>
        </div>
      `;
    })
    .join("");
}

function renderEvents() {
  const list = document.getElementById("events-list");
  document.getElementById("events-count").textContent = `${state.events.length} events`;
  if (state.events.length === 0) {
    list.innerHTML = `<div class="empty-cell muted">Belum ada log peristiwa klaster.</div>`;
    return;
  }
  list.innerHTML = state.events
    .map((ev) => {
      const dur = ev.duration_ms != null ? `<span class="mono muted">${ev.duration_ms.toFixed(2)} ms</span>` : "";
      return `
        <div class="event-row">
          <div class="event-left">
            <span class="mono muted">${formatTime(ev.timestamp_ms)}</span>
            <span class="event-type mono">${escapeHtml(ev.event_type)}</span>
            <span>${escapeHtml(ev.detail)}</span>
          </div>
          ${dur}
        </div>
      `;
    })
    .join("");
}

function renderFilesTable() {
  const tbody = document.getElementById("files-tbody");
  const query = (document.getElementById("search-files").value || "").trim().toLowerCase();
  const healthFilter = document.getElementById("filter-health").value;

  const filtered = state.files.filter((f) => {
    const matchName = f.filename.toLowerCase().includes(query);
    const matchHealth = healthFilter === "ALL" || f.health === healthFilter;
    return matchName && matchHealth;
  });

  if (filtered.length === 0) {
    tbody.innerHTML = `<tr><td colspan="7" class="empty-cell">Belum ada berkas yang cocok. Unggah file untuk memulai.</td></tr>`;
    return;
  }

  tbody.innerHTML = filtered
    .map(
      (f) => `
        <tr data-file-id="${escapeHtml(f.file_id)}">
          <td><strong>${escapeHtml(f.filename)}</strong></td>
          <td class="mono">${formatBytes(f.total_size)}</td>
          <td class="mono">${f.chunk_count}</td>
          <td class="mono">${f.replication_factor}</td>
          <td>${statusBadge(f.health)}</td>
          <td class="mono muted">${escapeHtml(f.file_checksum.slice(0, 12))}&hellip;</td>
          <td class="text-right">
            <div class="row-actions">
              <button class="btn btn-secondary btn-sm action-inspect" data-id="${escapeHtml(f.file_id)}" type="button">Inspect</button>
              <button class="btn btn-secondary btn-sm action-download" data-id="${escapeHtml(f.file_id)}" type="button">Download</button>
              <button class="btn btn-danger btn-sm action-delete" data-id="${escapeHtml(f.file_id)}" data-name="${escapeHtml(f.filename)}" type="button">Hapus</button>
            </div>
          </td>
        </tr>
      `
    )
    .join("");
}

// ---------------------------------------------------------------------------
// File Upload, Download, Delete, & Chunk Inspector
// ---------------------------------------------------------------------------

async function uploadFiles(fileList) {
  const files = Array.from(fileList || []);
  if (files.length === 0) return;

  const wrap = document.getElementById("upload-progress-wrap");
  const fill = document.getElementById("upload-progress-fill");
  const text = document.getElementById("upload-progress-text");
  wrap.classList.remove("hidden");
  notifications.toast.info(
    files.length === 1 ? `Mengunggah ${files[0].name}.` : `Memulai upload ${files.length} file.`,
    { title: "Upload dimulai", duration: 4200 }
  );

  for (let i = 0; i < files.length; i++) {
    const f = files[i];
    fill.style.width = `${Math.round(((i + 0.3) / files.length) * 100)}%`;
    text.textContent = `Mengunggah (${i + 1}/${files.length}): ${f.name}...`;

    const formData = new FormData();
    formData.append("file", f);
    try {
      const res = await fetchJson("/api/files/upload", { method: "POST", body: formData });
      notifications.toast.success(`Berhasil mengunggah ${f.name} (${res.elapsed_ms.toFixed(1)} ms)`);
    } catch (err) {
      notifications.toast.error(`Gagal mengunggah ${f.name}: ${err.message}`, { duration: 10000 });
    }
    fill.style.width = `${Math.round(((i + 1) / files.length) * 100)}%`;
  }

  text.textContent = "Selesai.";
  setTimeout(() => wrap.classList.add("hidden"), 900);
  await refreshAll();
}

function downloadFile(fileId) {
  notifications.toast.info("Unduhan file sedang diproses.");
  window.location.href = `/api/files/${encodeURIComponent(fileId)}/download`;
}

async function deleteFile(fileId, filename) {
  if (state.pendingDeleteIds.has(fileId)) return;
  state.pendingDeleteIds.add(fileId);
  const confirmed = await notifications.confirm({
    title: "Hapus File?",
    message: `Apakah Anda yakin ingin menghapus file "${filename}" beserta seluruh replika chunk-nya? Tindakan ini tidak dapat dibatalkan.`,
    confirmText: "Ya, Hapus",
    cancelText: "Batal",
    variant: "danger"
  });
  if (!confirmed) {
    state.pendingDeleteIds.delete(fileId);
    return;
  }

  const loadingDialog = notifications.loading({
    title: "Menghapus file",
    message: `Menghapus "${filename}" beserta replika chunk-nya. Mohon tunggu.`
  });
  try {
    await fetchJson(`/api/files/${encodeURIComponent(fileId)}`, { method: "DELETE" });
    loadingDialog.close();
    notifications.toast.success(`Berkas "${filename}" berhasil dihapus.`);
    if (state.selectedFileId === fileId) closeInspector();
    await refreshAll();
  } catch (err) {
    loadingDialog.close();
    notifications.toast.error(`Gagal menghapus: ${err.message}`, { duration: 10000 });
  } finally {
    loadingDialog.close();
    state.pendingDeleteIds.delete(fileId);
  }
}

async function openInspector(fileId) {
  state.selectedFileId = fileId;
  document.getElementById("inspector-backdrop").classList.remove("hidden");
  document.getElementById("inspector-drawer").classList.remove("hidden");
  await refreshInspector(fileId, true);
}

function closeInspector() {
  state.selectedFileId = null;
  document.getElementById("inspector-backdrop").classList.add("hidden");
  document.getElementById("inspector-drawer").classList.add("hidden");
}

async function refreshInspector(fileId, showError) {
  try {
    const meta = await fetchJson(`/api/files/${encodeURIComponent(fileId)}`);
    document.getElementById("drawer-filename").textContent = meta.filename;
    document.getElementById("drawer-meta").innerHTML = `
      <div class="metric-box"><div class="label">Ukuran Total</div><div class="val mono">${formatBytes(meta.total_size)}</div></div>
      <div class="metric-box"><div class="label">Status Kesehatan</div><div class="val">${statusBadge(meta.health)}</div></div>
      <div class="metric-box"><div class="label">Jumlah Chunk</div><div class="val mono">${meta.chunk_count} &times; ${formatBytes(meta.chunk_size)}</div></div>
      <div class="metric-box"><div class="label">SHA-256</div><div class="val mono" style="font-size:12px;" title="${escapeHtml(meta.file_checksum)}">${escapeHtml(meta.file_checksum.slice(0, 14))}&hellip;</div></div>
    `;
    document.getElementById("drawer-btn-download").onclick = () => downloadFile(meta.file_id);
    document.getElementById("drawer-btn-delete").onclick = () => deleteFile(meta.file_id, meta.filename);

    document.getElementById("drawer-chunks").innerHTML = meta.chunks
      .map(
        (ch) => `
          <div class="chunk-card">
            <div class="chunk-card-top">
              <strong class="mono">chunk_${ch.chunk_index} (${formatBytes(ch.size_bytes)})</strong>
              <span class="mono muted">${escapeHtml(ch.checksum.slice(0, 14))}&hellip;</span>
            </div>
            <div class="replica-pills">
              ${ch.replicas
                .map((r) => {
                  const ok = r.replica_status === "HEALTHY" && r.node_status === "ONLINE";
                  const cls = ok ? "badge-healthy" : "badge-offline";
                  return `<span class="badge ${cls} mono">${escapeHtml(r.node_id)} &bull; ${escapeHtml(r.replica_status)}/${escapeHtml(r.node_status)}</span>`;
                })
                .join("")}
            </div>
          </div>
        `
      )
      .join("");
  } catch (err) {
    if (showError) notifications.toast.error(`Gagal memuat detail chunk: ${err.message}`, { duration: 10000 });
  }
}

async function triggerRecovery() {
  const btn = document.getElementById("btn-trigger-recovery");
  if (btn.disabled || state.recoveryPending) return;
  state.recoveryPending = true;
  const confirmed = await notifications.confirm({
    title: "Jalankan Recovery?",
    message: "Sistem akan memeriksa kesehatan cluster dan mencoba membuat ulang replika yang hilang.",
    confirmText: "Jalankan Recovery",
    cancelText: "Batal",
    variant: "warning"
  });
  if (!confirmed) {
    state.recoveryPending = false;
    return;
  }

  btn.disabled = true;
  const loadingDialog = notifications.loading({
    title: "Recovery sedang berjalan",
    message: "Cluster sedang diperiksa dan replika yang diperlukan sedang dipulihkan."
  });
  try {
    const res = await fetchJson("/api/cluster/recover", { method: "POST" });
    loadingDialog.close();
    const toast = res.replicated_failed > 0 ? notifications.toast.warning : notifications.toast.success;
    toast(`Recovery selesai (${res.elapsed_ms.toFixed(1)} ms): offline=${res.marked_offline_nodes.length}, replicated=${res.replicated_success}, gagal=${res.replicated_failed}`);
    await refreshAll();
  } catch (err) {
    notifications.toast.error(`Recovery gagal: ${err.message}`, { duration: 10000 });
  } finally {
    btn.disabled = false;
    loadingDialog.close();
    state.recoveryPending = false;
  }
}

async function verifyClusterConsistency() {
  const btn = document.getElementById("btn-verify-cluster");
  btn.disabled = true;
  const loadingDialog = notifications.loading({
    title: "Audit SHA-256 sedang berjalan",
    message: "Checksum chunk dan kesehatan replika sedang diperiksa."
  });
  try {
    const res = await fetchJson("/api/cluster/verify", { method: "POST" });
    const hasAnomaly = res.corrupted_found > 0 || res.missing_found > 0;
    loadingDialog.close();
    const hasUnresolvedAnomaly = hasAnomaly && res.recovered_replicas < res.corrupted_found + res.missing_found;
    const toast = hasUnresolvedAnomaly
      ? notifications.toast.error
      : hasAnomaly
        ? notifications.toast.warning
        : notifications.toast.success;
    toast(`Audit SHA-256 (${res.elapsed_ms.toFixed(1)} ms): verified=${res.chunks_verified}/${res.nodes_checked} node, corrupt=${res.corrupted_found}, missing=${res.missing_found}, healed=${res.recovered_replicas}`);
    await refreshAll();
  } catch (err) {
    notifications.toast.error(`Audit konsistensi gagal: ${err.message}`, { duration: 10000 });
  } finally {
    btn.disabled = false;
    loadingDialog.close();
  }
}

async function loadBenchmarks(showProgress = false) {
  const target = document.getElementById("benchmark-content");
  const reloadButton = document.getElementById("btn-reload-benchmarks");
  if (showProgress) {
    reloadButton.disabled = true;
    notifications.toast.info("Memuat hasil benchmark terbaru.");
  }
  try {
    const resp = await fetch("/api/benchmarks/latest");
    if (!resp.ok) {
      target.innerHTML = `
        <div class="benchmark-empty">
          <p><strong>Belum ada data hasil benchmark.</strong></p>
          <p class="muted" style="font-size:13px;">Jalankan <code>python benchmarks/run_benchmarks.py</code> untuk menghasilkan laporan performa 100 berkas (50 MB), Speedup, Fault Tolerance, dan Scalability (2, 4, 8, 16 node).</p>
        </div>
      `;
      if (showProgress) {
        notifications.toast.info("Belum ada hasil benchmark yang tersimpan.");
      }
      return;
    }
    const data = await resp.json();
    const e1 = data.exp1_100_files_50mb;
    const e2 = data.exp2_fault_tolerance;
    const e3 = data.exp3_scalability;

    target.innerHTML = `
      <div style="display:flex; flex-direction:column; gap:20px;">
        <div class="kpi-grid">
          <div class="kpi-card">
            <div class="kpi-label">Throughput Paralel (50 MB)</div>
            <div class="kpi-value mono">${e1.parallel.upload.throughput_mb_s} MB/s</div>
            <div class="kpi-meta">Upload &bull; Download: ${e1.parallel.download.throughput_mb_s} MB/s</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">Speedup Ratio (100 File)</div>
            <div class="kpi-value mono">${e1.upload_speedup}x / ${e1.download_speedup}x</div>
            <div class="kpi-meta">Efficiency: ${(e1.upload_efficiency * 100).toFixed(1)}% Up / ${(e1.download_efficiency * 100).toFixed(1)}% Down</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">Fault Recovery (Kill 1 Node)</div>
            <div class="kpi-value mono">${e2.total_failover_recovery_sec}s</div>
            <div class="kpi-meta">Peer transfer: ${e2.re_replication_exec_ms} ms &bull; Integritas: ${e2.integrity_after_recovery_pct}%</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">Master API Latency</div>
            <div class="kpi-value mono">${e1.master_api_latency_ms} ms</div>
            <div class="kpi-meta">Chunk ${e1.chunk_size_kb} KB &bull; RF = ${e1.replication_factor}</div>
          </div>
        </div>

        <div class="table-wrap" style="border:1px solid var(--border); border-radius:10px;">
          <table class="data-table">
            <thead>
              <tr>
                <th>Skala Node (P)</th>
                <th>Waktu Upload (dtk)</th>
                <th>Throughput Upload</th>
                <th>Speedup Upload</th>
                <th>Efficiency Upload</th>
                <th>Throughput Download</th>
                <th>Speedup Download</th>
              </tr>
            </thead>
            <tbody>
              ${e3.runs
                .map(
                  (r) => `
                  <tr>
                    <td class="mono"><strong>${r.nodes} Nodes</strong></td>
                    <td class="mono">${r.upload_time_sec} s</td>
                    <td class="mono">${r.upload_throughput_mb_s} MB/s</td>
                    <td class="mono">${r.upload_speedup}x</td>
                    <td class="mono">${(r.upload_efficiency * 100).toFixed(1)}%</td>
                    <td class="mono">${r.download_throughput_mb_s} MB/s</td>
                    <td class="mono">${r.download_speedup}x</td>
                  </tr>`
                )
                .join("")}
            </tbody>
          </table>
        </div>

        <div style="display:grid; grid-template-columns:repeat(auto-fit, minmax(320px, 1fr)); gap:16px;">
          <img src="/benchmarks-img/fig_throughput_access_time.png" alt="Throughput dan Waktu Akses" style="width:100%; border:1px solid var(--border); border-radius:10px;" onerror="this.style.display='none'" />
          <img src="/benchmarks-img/fig_scalability_2_4_8_16.png" alt="Scalability 2-16 Nodes" style="width:100%; border:1px solid var(--border); border-radius:10px;" onerror="this.style.display='none'" />
          <img src="/benchmarks-img/fig_fault_recovery.png" alt="Fault Recovery" style="width:100%; border:1px solid var(--border); border-radius:10px;" onerror="this.style.display='none'" />
        </div>
      </div>
    `;
    if (showProgress) {
      notifications.toast.success("Hasil benchmark terbaru berhasil dimuat.");
    }
  } catch (_) {
    target.innerHTML = `<div class="benchmark-empty">Gagal memuat data benchmark.</div>`;
    notifications.toast.error("Terjadi kesalahan saat memuat hasil benchmark.", { duration: 10000 });
  } finally {
    if (showProgress) {
      reloadButton.disabled = false;
    }
  }
}

// ---------------------------------------------------------------------------
// Wire Event Listeners & Init
// ---------------------------------------------------------------------------

document.addEventListener("DOMContentLoaded", () => {
  const savedTheme = document.documentElement.dataset.theme || "light";
  setTheme(savedTheme);
  let savedSidebarState = false;
  try {
    savedSidebarState = localStorage.getItem("dfsx.sidebarCollapsed") === "true";
  } catch (_) {
    // Use the expanded sidebar for this session when storage is unavailable.
  }
  setSidebarCollapsed(savedSidebarState);

  document.getElementById("btn-get-started").addEventListener("click", enterWorkspace);
  document.getElementById("btn-back-landing").addEventListener("click", backToLanding);
  document.getElementById("btn-theme-toggle").addEventListener("click", () => {
    setTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
  });
  document.getElementById("btn-collapse-sidebar").addEventListener("click", () => {
    setSidebarCollapsed(!document.getElementById("app-shell").classList.contains("sidebar-collapsed"));
  });
  document.getElementById("btn-mobile-nav").addEventListener("click", () => {
    const shell = document.getElementById("app-shell");
    const isOpen = shell.classList.toggle("sidebar-open");
    document.getElementById("btn-mobile-nav").setAttribute("aria-expanded", String(isOpen));
    document.getElementById("btn-mobile-nav").setAttribute("aria-label", isOpen ? "Tutup navigasi" : "Buka navigasi");
  });
  document.getElementById("sidebar-backdrop").addEventListener("click", closeMobileSidebar);
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape") {
      closeMobileSidebar();
    }
  });

  document.querySelectorAll(".nav-tab").forEach((btn) => {
    btn.addEventListener("click", () => switchView(btn.dataset.view));
  });

  const fileInput = document.getElementById("file-input");
  const dropzone = document.getElementById("dropzone");

  document.getElementById("btn-quick-upload").addEventListener("click", () => {
    switchView("storage");
    fileInput.click();
  });
  dropzone.addEventListener("click", () => fileInput.click());
  dropzone.addEventListener("dragover", (e) => {
    e.preventDefault();
    dropzone.classList.add("dragover");
  });
  dropzone.addEventListener("dragleave", () => dropzone.classList.remove("dragover"));
  dropzone.addEventListener("drop", (e) => {
    e.preventDefault();
    dropzone.classList.remove("dragover");
    uploadFiles(e.dataTransfer.files);
  });
  fileInput.addEventListener("change", () => {
    uploadFiles(fileInput.files);
    fileInput.value = "";
  });

  document.getElementById("search-files").addEventListener("input", renderFilesTable);
  document.getElementById("filter-health").addEventListener("change", renderFilesTable);

  document.getElementById("files-tbody").addEventListener("click", (e) => {
    const inspectBtn = e.target.closest(".action-inspect");
    if (inspectBtn) return openInspector(inspectBtn.dataset.id);

    const dlBtn = e.target.closest(".action-download");
    if (dlBtn) return downloadFile(dlBtn.dataset.id);

    const delBtn = e.target.closest(".action-delete");
    if (delBtn) return deleteFile(delBtn.dataset.id, delBtn.dataset.name);

    const row = e.target.closest("tr[data-file-id]");
    if (row) openInspector(row.dataset.fileId);
  });

  document.getElementById("btn-close-drawer").addEventListener("click", closeInspector);
  document.getElementById("inspector-backdrop").addEventListener("click", closeInspector);
  document.getElementById("btn-verify-cluster").addEventListener("click", verifyClusterConsistency);
  document.getElementById("btn-trigger-recovery").addEventListener("click", triggerRecovery);
  document.getElementById("btn-reload-benchmarks").addEventListener("click", () => loadBenchmarks(true));

  // Initial load: keep Landing screen visible unless #app hash is explicitly present
  if (window.location.hash === "#app") {
    enterWorkspace();
  } else {
    refreshCluster();
  }

  state.pollTimer = setInterval(() => {
    if (document.getElementById("app-shell").classList.contains("hidden")) {
      refreshCluster();
    } else {
      refreshAll();
    }
  }, 2500);
});
