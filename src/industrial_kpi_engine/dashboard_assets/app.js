"use strict";

const $ = id => document.getElementById(id);
const token = document.querySelector('meta[name="console-token"]').content;
let catalog = {kpis: [], files: [], shifts: [], tables: {}, sources: []};
let status = {};
let apiControlBusy = false;
let savedQuery = null;
let selectedSql = null;
let selectedConfig = null;
let selectedSource = null;
let deletePreview = null;
let deletePending = false;
let tableCdcPreview = null;
let tableView = null;
let tableViewRound = 0;
let selectedShift = null;
let rowOffset = 0;
let preview = null;
const reviewedTables = new Map();
let discoveryRound = 0;
let discoveryBusy = false;
let applyingDiscovery = false;
const discoveryStarts = new Map();
const discoveryPersistence = new Map();
const discoveryStartModes = {
  full: ["Complete initial snapshot + continuous CDC", "Requires paused source writes and drained CDC. Retention applies before publishing."],
  snapshot_only: ["Initial snapshot only", "Run load-history --full with SQL Server snapshot isolation to keep one complete snapshot."],
  cdc_only: ["Continuous CDC only", "Captures inserts, updates and deletes from the latest log position. KPI totals need a complete baseline."],
  cdc_append: ["Continuous CDC only (append-only)", "For tables that only insert rows. The first sync starts from the latest captured log position."],
  poll: ["Periodic keyed polling", "Poll the configured retention window using the event timestamp. Select Keep table persistent to poll the full table instead."],
};
let resourceTimer = null;
let resourceRequest = null;

function node(tag, label, classname) {
  const el = document.createElement(tag);
  if (label !== undefined && label !== null) el.textContent = label;
  if (classname) el.className = classname;
  return el;
}
function button(label, click, classname) {
  const el = node("button", label, classname);
  el.type = "button";
  el.addEventListener("click", () => run(click, el));
  return el;
}
function notice(message, error = false) {
  $("notice").textContent = message;
  $("notice").classList.toggle("bad", error);
  $("notice").hidden = !message;
}
async function api(path, data, signal) {
  const headers = {"X-Console-Token": token};
  const options = {headers, cache: "no-store", signal};
  if (data !== undefined) {
    options.method = "POST";
    headers["Content-Type"] = "application/json";
    options.body = JSON.stringify(data);
  }
  const response = await fetch("/api/" + path, options);
  if (!response.ok) {
    const failure = await response.json().catch(() => ({}));
    throw new Error(failure.error || "The local dashboard could not complete the request.");
  }
  return response.json();
}
async function run(task, control) {
  if (control) control.disabled = true;
  try {
    await task();
  } catch (error) {
    notice(error.message, true);
  } finally {
    if (control) control.disabled = false;
  }
}
function on(id, name, fn) {
  $(id).addEventListener(name, event => {
    if (name === "submit") event.preventDefault();
    run(fn, event.submitter || (name === "click" ? event.currentTarget : null));
  });
}
function url(route, data) {
  return route + "?" + new URLSearchParams(Object.entries(data).filter(([, value]) => value));
}
function options(id, values, empty, labels = values) {
  const el = $(id);
  const previous = el.value;
  const rows = empty === undefined ? [] : [new Option(empty, "")];
  values.forEach((value, i) => rows.push(new Option(labels[i], value)));
  el.replaceChildren(...rows);
  if (values.includes(previous)) el.value = previous;
}
function stamp(value) {
  if (!value) return "—";
  const date = new Date(value);
  if (Number.isNaN(date.valueOf())) return value;
  return new Intl.DateTimeFormat("en-GB", {
    day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", hour12: false,
    timeZone: catalog.timezone || "UTC"
  }).format(date);
}
function badge(value) {
  const key = String(value || "unknown");
  const tone = ["ready", "done", "synchronized", "rolling_polled", "snapshot_only", "capturing_changes", "running", "poll_complete"].includes(key) ? "good" :
    ["failed", "unavailable", "blocked", "resync_required", "requires_resync", "poll_failed", "retry_pending"].includes(key) ? "bad" :
    ["syncing", "pending", "in_progress", "catching_up", "awaiting_baseline", "schema_update_pending", "poll_queued", "polling", "awaiting_first_poll", "awaiting_registration"].includes(key) ? "warn" : "";
  return node("span", key.replaceAll("_", " "), "badge " + tone);
}
function table(id, columns, rows, empty) {
  if (!rows.length) {
    $(id).replaceChildren(node("p", empty, "empty"));
    return;
  }
  const wrap = node("div", null, "table-wrap");
  const grid = node("table");
  const head = grid.createTHead().insertRow();
  columns.forEach(label => {
    const th = node("th", label);
    th.scope = "col";
    head.append(th);
  });
  const body = grid.createTBody();
  for (const values of rows) {
    const row = body.insertRow();
    for (const value of values) {
      const cell = row.insertCell();
      if (value instanceof Node) cell.append(value);
      else cell.textContent = value === null || value === undefined ? "—" :
        typeof value === "object" ? JSON.stringify(value) : value;
    }
  }
  wrap.append(grid);
  $(id).replaceChildren(wrap);
}
function metrics(id, cards) {
  $(id).replaceChildren(...cards.map(([name, value, detail]) => {
    const card = node("div", null, "metric");
    card.append(node("span", name), node("strong", value ?? "—"), node("small", detail));
    return card;
  }));
}
function serviceState(service, isReplication) {
  if (!service || service.status !== "running") return service?.status || "unknown";
  if (!isReplication && service.phase === "idle") return "Idle";
  if (isReplication && service.phase === "syncing") return "Syncing";
  if (isReplication && service.ready && !service.config_error) return "Ready";
  if (isReplication && service.version != null && Object.keys(service.errors || {}).length) return "Degraded";
  if (service.error_detail || service.config_error || Object.keys(service.errors || {}).length) return "Needs attention";
  if (isReplication && service.version) return "Ready";
  return service.phase === "running" ? "Calculating" : isReplication ? "Starting" : "Idle";
}
function message(service) {
  if (service?.phase === "idle" && !service.capabilities?.includes("resources") &&
      service.errors?.replication === "TypeError" &&
      Object.values(service.jobs || {}).some(job => job.status === "done")) {
    return "Restart the calculation engine to load the cycle-status fix.";
  }
  return service?.error_detail || service?.config_error || service?.error || Object.values(service?.errors || {})[0] ||
    (service?.status === "running" && !service.capabilities ?
      "Stop and start this service to enable dashboard controls." : "");
}
function renderServiceTracker() {
  for (const pill of document.querySelectorAll("[data-service]")) {
    const service = status[pill.dataset.service];
    let state = service?.status || "unknown";
    let label = "Checking";
    if (state === "running") {
      if (service.error_detail || service.config_error || service.error || Object.keys(service.errors || {}).length) {
        state = "attention";
        label = pill.dataset.service === "calengine" && service.phase === "idle" ?
          "Idle · last cycle error" : pill.dataset.service === "duckdb" && service.version != null ?
            "Degraded" : "Needs attention";
      } else {
        label = pill.dataset.service === "calengine" && service.phase === "idle" ? "Idle" : "Running";
      }
    } else if (state === "stopped") {
      label = "Stopped";
    } else if (state === "unavailable") {
      state = "attention";
      label = "Unavailable";
    } else if (state === "stopping" || state === "starting") {
      label = state === "starting" ? "Starting" : "Stopping";
      state = "attention";
    }
    pill.dataset.state = state;
    const text = pill.querySelector("[data-state-label]");
    if (text.textContent !== label) text.textContent = label;
  }
}
function formatBytes(value) {
  if (value === null || value === undefined) return "—";
  const bytes = Number(value);
  if (!Number.isFinite(bytes) || bytes < 0) return "—";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  const group = Math.min(units.length - 1, Math.floor(Math.log2(Math.max(1, bytes)) / 10));
  return (bytes / 1024 ** group).toFixed(group === 0 ? 0 : 1) + " " + units[group];
}
function renderResources(resources) {
  for (const key of ["duckdb", "rocksdb", "cache"]) {
    const usage = resources[key] || {};
    const disk = usage.disk_bytes;
    const ram = $(key + "-ram");
    ram.textContent = formatBytes(usage.memory_bytes);
    ram.title = usage.memory_bytes == null ? "Live memory usage is unavailable" :
      usage.stale ? "Last available reading. DuckDB is busy." : "";
    $(key + "-disk").textContent = formatBytes(disk);
    if (key === "duckdb") {
      $("duckdb-disk").title = usage.temporary_bytes == null ? "Database file plus WAL" :
        "Database file plus WAL. Temporary spill: " + formatBytes(usage.temporary_bytes);
    }
  }
}
async function refreshResources() {
  if (resourceTimer === null || resourceRequest || document.hidden) return;
  const request = new AbortController();
  resourceRequest = request;
  try {
    const resources = await api("resources", undefined, request.signal);
    if (resourceRequest !== request || request.signal.aborted) return;
    renderResources(resources);
    $("resource-note").textContent = "Updates every minute";
  } catch (error) {
    if (!request.signal.aborted) $("resource-note").textContent = "Reading unavailable. Retrying in a minute.";
  } finally {
    if (resourceRequest === request) resourceRequest = null;
  }
}
function setResourceMonitoring(enabled) {
  window.clearInterval(resourceTimer);
  resourceTimer = null;
  resourceRequest?.abort();
  resourceRequest = null;
  $("resource-toggle").setAttribute("aria-pressed", String(enabled));
  $("resource-toggle").textContent = enabled ? "On" : "Off";
  $("resource-usage").hidden = !enabled;
  $("resource-note").textContent = enabled ? "Reading usage…" : "Monitoring off";
  renderResources({});
  if (enabled) {
    resourceTimer = window.setInterval(refreshResources, 60000);
    refreshResources();
  }
}
function renderStatus() {
  renderServiceTracker();
  renderApiStatus();
  const duck = status.duckdb || {};
  const engine = status.calengine || {};
  const jobs = engine.jobs || {};
  const stagingGaps = renderTables();
  function jobDetails(id, job, timestamp) {
    const detail = job?.detail || job?.error || job?.shift || (timestamp && stamp(timestamp));
    if (job?.error !== "Unresolved column or unsupported query scope") return detail;
    const sources = catalog.kpis.find(kpi => kpi.id === id)?.sources || [];
    const pending = sources.flatMap(source => {
      const columns = stagingGaps.get(JSON.stringify(source));
      return columns ? [`${source.slice(1).join(".")} (${columns.join(", ")})`] : [];
    });
    return pending.length ? `${detail}. Saved columns awaiting staging for ${pending.join(" and ")}.` : detail;
  }
  const active = Object.values(jobs).filter(job => job.status === "in_progress").length;
  const duckState = serviceState(duck, true);
  const engineState = serviceState(engine, false);
  metrics("overview-metrics", [
    ["Replication", duckState, message(duck) || "DuckDB staging"],
    ["Staging version", duck.version, "Last sync " + stamp(duck.last_sync_at)],
    ["Calculation engine", engineState, message(engine) || "Last cycle " + stamp(engine.last_cycle_at)],
    ["Enabled KPIs", catalog.kpis.filter(item => item.enabled).length, active + " calculating"]
  ]);
  metrics("duck-metrics", [
    ["Replication", duckState, message(duck) || (duck.calculation_pinned ? "Calculation lease active" : "No calculation lease")],
    ["Staging version", duck.version, "Last sync " + stamp(duck.last_sync_at)],
    ["Latest sync changes", (duck.inserts ?? 0) + (duck.updates ?? 0) + (duck.deletes ?? 0), "Active poll: " + (duck.poll_interval_seconds ?? "—") + " sec"]
  ]);
  metrics("engine-metrics", [
    ["Engine", engineState, message(engine) || engine.restart_required || (engine.force_queued ? "Recalculation queued" : "Cycle " + (engine.cycle ?? "—"))],
    ["Active workers", active + " / " + (engine.workers ?? catalog.workers ?? "—"), "Pending: " + Object.values(jobs).filter(job => job.status === "pending").length],
    ["Last cycle", stamp(engine.last_cycle_at), "Staging version " + (engine.staging_version ?? "—")],
    ["Next cycle", stamp(engine.next_cycle_at), "Active interval: " + (engine.cycle_interval_minutes ?? "—") + " min"]
  ]);
  $("overview-sync").textContent = message(duck) || (duck.sync_queued ? "Sync queued" : "Last sync " + stamp(duck.last_sync_at));
  $("overview-cycle").textContent = message(engine) || "Last cycle " + stamp(engine.last_cycle_at);
  table("overview-tables", ["Source table", "Status", "Latest row"],
    (duck.tables || []).slice(0, 8).map(item => [
      item.source.slice(1).join("."), badge(item.status), stamp(item.latest_row_event_at)
    ]), "Table status appears after the first sync.");
  table("overview-jobs", ["KPI", "Status", "Details"], Object.entries(jobs).map(
    ([id, item]) => [id, badge(item.status), jobDetails(id, item, item.finished_at) || stamp(null)]
  ), "No calculation jobs reported.");
  for (const cell of document.querySelectorAll("[data-engine-job]")) {
    const id = cell.dataset.engineJob;
    const job = jobs[id];
    cell.replaceChildren(badge(job?.status || (cell.dataset.enabled === "true" ? "waiting" : "disabled")));
    const detail = jobDetails(id, job, job?.last_calculated_at);
    if (detail) cell.append(node("small", detail));
  }
}
function missingStagedColumns(required, published) {
  if (!published?.length) return [];
  const staged = new Set(published.map(column => column.toLowerCase()));
  return (required || []).filter(column => !staged.has(column.toLowerCase()));
}
function usesPolling(entry) {
  if (!entry || entry.initial_load === "snapshot_only") return false;
  const append = entry.sync_mode === "incremental_append" && Boolean(entry.incremental_column);
  return (entry.cdc_enabled ?? !append) === false &&
    (entry.poll_full === true || entry.poll_window_days != null || (append && entry.retention_days != null));
}
function renderTables() {
  const live = status.duckdb?.tables || [];
  const used = new Set();
  const stagingGaps = new Map();
  const rows = Object.entries(catalog.tables).map(([name, entry]) => {
    const current = live.find(item =>
      [entry.source_id, entry.database, entry.schema_name, entry.source_table || entry.table]
        .every((part, i) => !part || part === item.source[i]));
    if (current) used.add(current);
    const missing = missingStagedColumns(entry.required_columns, current?.published_columns);
    if (missing.length) stagingGaps.set(JSON.stringify(current.source), missing);
    return tableRow(name, current, entry, missing);
  });
  for (const item of live) {
    if (!used.has(item)) rows.push(tableRow(item.source.slice(1).join("."), item));
  }
  table("tables", ["Table", "Status", "Retention", "Version", "Latest row event", "CDC applied", "Last poll", ""],
    rows, "No stage tables configured.");
  return stagingGaps;
}
function tableRow(name, live, entry, missing = []) {
  const state = node("span");
  const job = status.duckdb?.baseline_job;
  const identity = live?.source ?? (entry && [entry.source_id, entry.database, entry.schema_name,
    entry.source_table || entry.table]);
  const baseline = job && JSON.stringify(job.source) === JSON.stringify(identity) ? job : null;
  const busy = ["queued", "running"].includes(baseline?.status);
  const polled = usesPolling(entry);
  const poll = polled && status.duckdb?.poll_jobs?.find(item =>
    identity.every((part, i) => !part || part === item.source[i]));
  const pollStatus = {queued: "poll_queued", polling: "polling", done: "poll_complete", failed: "poll_failed"}[poll?.status];
  const stageStatus = pollStatus && (poll?.status !== "done" || !missing.length) ? pollStatus :
    missing.length ? "schema_update_pending" : live?.status || (polled ? "awaiting_registration" : "configured");
  state.append(badge(busy ? (baseline.status === "running" ? "baselining" : "queued") : stageStatus));
  if (missing.length) state.append(node("small", `Waiting to stage ${missing.join(", ")}`));
  if (poll?.error || live?.error) state.append(node("small", poll?.error || live.error));
  if (live?.capture_lag_seconds != null && live.capture_lag_seconds >= 60) {
    state.append(node("small", `SQL Server capture lag ${Math.floor(live.capture_lag_seconds / 60)} min`));
  }
  if (live?.retention_gap?.detected_at) {
    const gap = live.retention_gap;
    const recovery = gap.replaced_at_version == null ? "" : ` · replica replaced at version ${gap.replaced_at_version}`;
    state.append(node("small", `CDC history gap detected ${stamp(gap.detected_at)}${recovery}`));
  }
  if (baseline?.status === "failed") state.append(node("small", baseline.error));
  const actions = node("div", null, "actions");
  if (live?.version != null) actions.append(button("View data", () => openTableData(name, live.source)));
  if (entry) {
    const remove = button("Delete", () => openTableDeletion(name), "danger-quiet");
    remove.setAttribute("aria-label", "Delete " + name);
    actions.append(button("Configure", () => openTable(name, entry)));
    if (polled) {
      const pollNow = button("Poll now", async () => {
        const result = await api("table-poll", {name});
        notice(result.status === "polling" ? "Polling " + name + "." : "Poll queued for " + name + ".");
        await refreshStatus();
      });
      pollNow.setAttribute("aria-label", "Poll " + name + " now");
      pollNow.disabled = busy || ["queued", "polling"].includes(poll?.status) || status.duckdb?.status !== "running";
      actions.append(pollNow);
    }
    if (entry.cdc_enabled !== false || live?.sql_server_cdc === true) {
      const start = button(entry.cdc_enabled === false ? "Start CDC" : "Baseline", () => openTableCdc(name));
      start.disabled = busy;
      actions.append(start);
    }
    actions.append(remove);
  }
  const days = live && Object.hasOwn(live, "retention_days") ? live.retention_days :
    entry?.poll_window_days ?? entry?.retention_days ?? (entry?.hybrid_history_start && entry?.hybrid_live_days);
  const retention = days == null || days === false ? "No expiry" :
    `${days} production ${days === 1 ? "day" : "days"}`;
  return [name, state, retention, live?.version, stamp(live?.latest_row_event_at),
    stamp(live?.latest_change_applied_at), stamp(live?.last_poll_at), actions];
}
async function openTableData(name, source) {
  tableView = {source};
  $("table-data-title").textContent = name;
  $("table-data-source").textContent = source.slice(1).join(".");
  $("table-data-filters").replaceChildren();
  $("table-data-order").value = "asc";
  $("table-data-dialog").showModal();
  await loadTableData({direction: "asc", filters: {}, offset: 0}, []);
}
async function loadTableData(query, previous) {
  if (!tableView) return;
  const source = tableView.source;
  const round = ++tableViewRound;
  const summary = $("table-data-summary");
  const controls = $("table-data-pages");
  const order = $("table-data-order");
  const apply = $("table-data-apply");
  const filters = $("table-data-filters");
  summary.textContent = "Reading the committed DuckDB copy…";
  controls.hidden = true;
  apply.disabled = true;
  order.disabled = true;
  for (const input of filters.querySelectorAll("input")) input.disabled = true;
  $("table-data-rows").replaceChildren();
  try {
    const page = await api("table-data", {source, ...query});
    if (round !== tableViewRound || !$("table-data-dialog").open) return;
    const inputs = page.primary_key.map(key => {
      const label = node("label", key);
      const input = node("input");
      input.name = key;
      input.maxLength = 2048;
      input.value = Object.hasOwn(query.filters, key) ? query.filters[key] : "";
      label.append(input);
      return label;
    });
    filters.replaceChildren(...inputs);
    order.disabled = page.primary_key.length === 0;
    const shown = page.rows.length ? `Rows ${page.offset + 1}–${page.offset + page.rows.length}` : "No matching rows";
    summary.textContent = `Version ${page.version} · ${page.status.replaceAll("_", " ")} · ${shown}` +
      (page.truncated ? " · Preview limited to the first page" : "");
    table("table-data-rows", page.columns, page.rows, "No staged rows match these filters.");
    tableView = {source, query: {...query, version: page.version}, previous, next: page.next_offset};
    $("table-data-prev").disabled = previous.length === 0;
    $("table-data-next").disabled = page.next_offset == null;
    controls.hidden = previous.length === 0 && page.next_offset == null;
  } catch (error) {
    if (round !== tableViewRound) return;
    summary.textContent = error.message;
    order.disabled = false;
  } finally {
    if (round === tableViewRound) {
      apply.disabled = false;
      for (const input of filters.querySelectorAll("input")) input.disabled = false;
    }
  }
}
async function openTableCdc(name) {
  tableCdcPreview = await api(url("table-cdc", {name}));
  $("table-cdc-title").textContent = "Start CDC for " + name;
  $("table-cdc-source").textContent = tableCdcPreview.source.slice(1).join(".");
  const mode = $("table-cdc-mode");
  for (const option of mode.options) {
    option.disabled = option.value === "append" && !tableCdcPreview.has_event_timestamp ||
      option.value === "changes" && !tableCdcPreview.can_start_changes;
  }
  mode.value = tableCdcPreview.mode;
  $("table-cdc-controlled").checked = false;
  $("table-cdc-replace").checked = false;
  $("table-cdc-replace").required = tableCdcPreview.has_staging;
  $("table-cdc-replace-field").hidden = !tableCdcPreview.has_staging;
  $("table-cdc-error").hidden = true;
  renderTableCdcMode();
  $("table-cdc-dialog").showModal();
}
function renderTableCdcMode() {
  const mode = $("table-cdc-mode").value;
  const snapshot = mode === "snapshot";
  $("table-cdc-controlled-field").hidden = !snapshot;
  $("table-cdc-controlled").required = snapshot;
  const retention = tableCdcPreview.retention_days;
  const snapshotScope = retention ? `the retained ${retention} production days` : "all source rows";
  $("table-cdc-hint").textContent = snapshot ?
    `Copies ${snapshotScope}. Keep source writes paused until the baseline finishes.` : mode === "append" ?
      "Starts at the latest captured log position. KPI totals wait for the full cutoff window." :
      "Starts at the latest captured log position and follows inserts, updates and deletes. KPI totals need a complete baseline.";
}
async function openTableDeletion(name) {
  deletePreview = await api(url("table-delete", {name}));
  $("delete-table-title").textContent = "Delete " + name;
  $("delete-table-source").textContent = deletePreview.source.slice(1).join(".");
  const affected = deletePreview.disabled_kpis;
  $("delete-table-kpis").hidden = !affected.length;
  $("delete-table-kpis").textContent = "This also disables these KPIs: " + affected.join(", ") + ".";
  $("delete-table-error").hidden = true;
  $("delete-table-dialog").showModal();
}
function openTable(name = "", values = {}) {
  $("table-panel").hidden = false;
  $("table-name").value = name;
  $("table-yaml").value = JSON.stringify(values, null, 2);
  $("table-name").focus();
}
const duckTabs = [$("duck-staging-tab"), $("duck-sources-tab")];
function selectDuckTab(active, focus = false) {
  for (const tab of duckTabs) {
    const selected = tab === active;
    tab.setAttribute("aria-selected", String(selected));
    tab.tabIndex = selected ? 0 : -1;
    $(tab.getAttribute("aria-controls")).hidden = !selected;
  }
  if (focus) active.focus();
}
function renderSources() {
  table("db-sources", ["Source ID", "Default database", "Authentication", "CDC", ""],
    (catalog.sources || []).map(source => [
      source.id, source.database, source.authentication === "windows" ? "Windows" : "SQL Server",
      source.cdc_enabled ? "Enabled" : "Disabled",
      button("Configure", () => openSource(source.id))
    ]), "No SQL Server sources configured.");
}
async function openSource(sourceId = "") {
  const dto = await api(url("source", {source_id: sourceId}));
  selectedSource = {source_id: sourceId || null, file: dto.file, revision: dto.revision};
  $("source-title").textContent = sourceId ? "Configure " + sourceId : "Add SQL Server source";
  $("source-file").textContent = "Writes to " + dto.file + ". Restart DuckDB after saving.";
  $("source-yaml").value = dto.yaml;
  $("source-panel").hidden = false;
  $("source-yaml").focus();
}
function renderCatalog() {
  $("zone").textContent = catalog.timezone || "";
  $("interval").value = catalog.interval;
  $("workers").value = catalog.workers;
  $("cutoff").value = catalog.cutoff_days;
  $("duck-path").value = catalog.duckdb_path;
  $("duck-threads").value = catalog.duckdb_threads;
  $("duck-memory").value = catalog.duckdb_memory_limit;
  $("duck-connections").value = catalog.max_worker_connections;
  $("duck-interval").value = catalog.sync_interval;
  options("results-kpi", catalog.kpis.filter(item => item.registered).map(item => item.id));
  options("results-shift", catalog.shifts, "All shifts");
  options("api-results-kpi", catalog.kpis.filter(item => item.registered).map(item => item.id));
  options("api-results-shift", catalog.shifts, "All shifts");
  renderApiResultsRequest();
  options("query-source", catalog.sources.map(source => source.id), "Auto-detect from SQL");
  renderQueryDatabases();
  $("query-period-help").textContent =
    `Period inputs use ${catalog.timezone || "the configured timezone"}. Keep the named parameters in the query.`;
  options("query-kpi", catalog.kpis.filter(item => item.registered).map(item => item.id));
  options("query-shift", catalog.shifts, "All shifts");
  options("config-file", catalog.files);
  const files = catalog.kpis.flatMap(item => item.files.map(file => {
    const control = button(item.id, async () => {
      const dto = await api(url("sql", {kpi: item.id, file}));
      selectedSql = {kpi: item.id, file, revision: dto.revision};
      $("editor-title").textContent = item.id;
      $("editor-file").textContent = file;
      $("sql-editor").value = dto.sql;
      $("sql-editor").disabled = false;
      $("save-sql").disabled = false;
      renderFileSelection(control);
    });
    control.append(node("small", " · " + file));
    control.setAttribute("aria-pressed", String(selectedSql?.file === file));
    control.dataset.sqlFile = file;
    const row = node("div", null, "file-entry");
    row.append(control);
    if (item.discoverable) {
      const discoverButton = button("Discover", () => openDiscovery(item.id));
      discoverButton.setAttribute("aria-label", "Discover metadata for " + item.id);
      row.append(discoverButton);
    }
    return row;
  }));
  $("kpi-files").replaceChildren(...files);
  renderSources();
  table("engine-kpis", ["KPI", "Enabled", "Cutoff days", "Cycle counter", "Latest status", ""],
    catalog.kpis.filter(item => item.registered).map(engineRow), "Refresh to register SQL files.");
  renderStatus();
}
function renderFileSelection(active) {
  for (const control of $("kpi-files").querySelectorAll("[data-sql-file]")) {
    control.setAttribute("aria-pressed", String(active === control));
  }
}
function engineRow(item) {
  const enabled = node("input");
  enabled.type = "checkbox";
  enabled.checked = item.enabled;
  enabled.setAttribute("aria-label", "Enable " + item.id);
  const cutoff = node("input", null, "small-input");
  const counter = node("input", null, "small-input");
  for (const input of [cutoff, counter]) {
    input.type = "number";
    input.min = "1";
    input.step = "1";
  }
  cutoff.placeholder = String(catalog.cutoff_days);
  cutoff.value = item.cutoff_days ?? "";
  cutoff.setAttribute("aria-label", item.id + " cutoff days");
  counter.value = item.every_n_cycles;
  counter.setAttribute("aria-label", item.id + " cycle counter");
  const job = node("span");
  job.dataset.engineJob = item.id;
  job.dataset.enabled = item.enabled;
  const action = node("div", null, "actions");
  const save = button("Save", async () => {
    if (!cutoff.reportValidity() || !counter.reportValidity() || !counter.value) return;
    await api("kpi", {kpi: item.id, enabled: enabled.checked,
      cutoff_days: cutoff.value ? Number(cutoff.value) : null, every_n_cycles: Number(counter.value)});
    notice(item.id + " saved to YAML. Apply saved settings to load it now.");
    await refreshCatalog();
  });
  const calculate = button("Calculate", () => control("calengine", "calculate", item.id));
  calculate.disabled = !item.enabled;
  action.append(save, calculate);
  return [item.id, enabled, cutoff, counter, job, action];
}
async function refreshCatalog() {
  catalog = await api("catalog");
  renderCatalog();
}
let polling = false;
async function refreshStatus() {
  if (polling) return;
  polling = true;
  try {
    status = await api("status");
    renderStatus();
  } catch (error) {
    status = {duckdb: {status: "unavailable"}, calengine: {status: "unavailable"}, api: {status: "unavailable"}};
    renderStatus();
    throw error;
  } finally {
    polling = false;
  }
}
async function control(role, action, kpi) {
  if (action === "stop" && !window.confirm("Stop " + role + "?")) return;
  const result = await api("control", {role, action, kpi});
  notice(action === "reload" ? "Settings reload requested. Check the active interval above." :
    result.queued ? "Request queued for the next available cycle." : role + " is " + result.status + ".");
  await refreshStatus();
}
function renderApiStatus() {
  const service = status.api;
  const state = service?.status || "checking";
  const running = state === "running";
  const address = service?.url || catalog.results_api_url;
  $("api-address").textContent = address || "";
  $("api-status").replaceChildren(badge(state));
  $("api-error").textContent = service?.error || "";
  $("api-error").hidden = !service?.error;
  const toggle = $("api-toggle");
  toggle.disabled = apiControlBusy || !["running", "stopped"].includes(state);
  toggle.setAttribute("aria-pressed", String(running));
  toggle.textContent = running ? "On" : "Off";
  $("api-links").hidden = !running || !address;
  const base = address || "http://SERVER_IP:8767";
  $("api-health").href = base + "/health";
  const curl = 'curl -H "Authorization: Bearer YOUR_TOKEN" ';
  $("api-kpi-catalog-command").textContent = curl + '"' + base + '/api/v1/kpis"';
  renderApiResultsRequest();
  $("api-raw-command").textContent = [
    curl + '"' + base + '/api/v1/duckdb/tables"',
    curl + '"' + base + '/api/v1/duckdb/rows?source_id=SOURCE&database=DB&schema=dbo&table=TABLE"',
  ].join("\n");
}

function renderApiResultsRequest() {
  const form = $("api-results-request");
  const date = $("api-results-date");
  const offset = $("api-results-offset").value;
  const version = $("api-results-version");
  const continuing = /[1-9]/.test(offset);
  date.required = continuing;
  version.required = continuing;
  let error = "";
  if (continuing && (!date.value || !version.value)) {
    error = "Enter the production date and result version from the previous page.";
  } else if (!form.checkValidity()) {
    error = "Choose a KPI and enter valid pagination values. The page limit is 1,000 rows.";
  } else if (BigInt(offset) >= 2n ** 63n || (version.value && BigInt(version.value) >= 2n ** 64n)) {
    error = "The offset or result version exceeds the API range.";
  }
  const base = status.api?.url || catalog.results_api_url || "http://SERVER_IP:8767";
  const endpoint = url("api/v1/results", {
    kpi: $("api-results-kpi").value, date: date.value, shift: $("api-results-shift").value || "all",
    limit: $("api-results-limit").value, offset, result_version: version.value
  });
  const command = error ? "" : `curl -H "Authorization: Bearer YOUR_TOKEN" "${base}/${endpoint}"`;
  const output = $("api-kpi-command");
  if (output.value !== command) output.value = command;
  $("api-results-copy").disabled = !command;
  $("api-results-request-help").textContent = error;
  $("api-results-request-help").hidden = !error;
}

async function copyApiResultsRequest() {
  const output = $("api-kpi-command");
  if (!output.value) return;
  try {
    if (navigator.clipboard) {
      await navigator.clipboard.writeText(output.value);
      notice("API request copied.");
      return;
    }
  } catch {}
  output.focus();
  output.select();
  notice("API request selected. Copy the highlighted command.");
}

function accessTable(target, labels, rows) {
  const table = document.createElement("table");
  const header = table.createTHead().insertRow();
  for (const label of labels) {
    const cell = document.createElement("th");
    cell.scope = "col";
    cell.textContent = label;
    header.append(cell);
  }
  const body = table.createTBody();
  for (const values of rows) {
    const row = body.insertRow();
    for (const value of values) row.insertCell().append(value);
  }
  $(target).replaceChildren(table);
}

function accessAction(label, data) {
  const button = document.createElement("button");
  button.type = "button";
  button.textContent = label;
  button.addEventListener("click", () => run(async () => {
    if (data.action === "disable" && !window.confirm("Disable this user and revoke all their tokens?")) return;
    await api("access", data);
    await loadApiAccess();
  }, button));
  return button;
}

async function loadApiAccess() {
  try {
    const access = await api("access");
    $("api-access-controls").hidden = false;
    $("api-access-error").hidden = true;
    options("api-token-user", access.users.filter(user => user.enabled).map(user => user.name), "Select user");
    accessTable("api-users", ["User", "Status", "Action"], access.users.map(user => [
      user.name, user.enabled ? "Enabled" : "Disabled",
      accessAction(user.enabled ? "Disable" : "Enable", {action: user.enabled ? "disable" : "enable", name: user.name}),
    ]));
    accessTable("api-tokens", ["Token ID", "User", "Access", "Expires", "Status", "Action"],
      access.tokens.map(item => [
        item.id, item.consumer, {kpi: "KPI results", duckdb: "DuckDB tables", both: "Both"}[item.scope],
        item.expires ? new Date(item.expires).toLocaleString() : "Lifetime",
        item.status, item.status === "Active" ? accessAction("Revoke", {action: "revoke", id: item.id}) : "",
      ]));
  } catch (error) {
    $("api-access-controls").hidden = true;
    $("api-access-error").textContent = error.message;
    $("api-access-error").hidden = false;
  }
}

function hideApiToken() {
  $("api-token-value").value = "";
  $("api-new-token").hidden = true;
}
async function toggleApi() {
  if (apiControlBusy) return;
  const action = status.api?.status === "running" ? "stop" : "start";
  apiControlBusy = true;
  renderApiStatus();
  try {
    status.api = await api("control", {role: "api", action});
    renderStatus();
  } finally {
    apiControlBusy = false;
    renderApiStatus();
  }
}
function renderQueryDatabases() {
  const source = catalog.sources.find(item => item.id === $("query-source").value);
  const configured = catalog.query_databases || {};
  const databases = source ? configured[source.id] || [] : [...new Set(Object.values(configured).flat())].sort();
  options("query-database", databases, "Automatic");
}
async function runMssqlQuery() {
  const summary = $("mssql-query-summary");
  summary.textContent = "Querying SQL Server…";
  $("mssql-query-rows").replaceChildren();
  try {
    const result = await api("mssql-preview", {source: $("query-source").value,
      database: $("query-database").value, dialect: $("query-dialect").value,
      period_start: $("query-start").value, period_end: $("query-end").value,
      sql: $("mssql-query").value});
    const databases = result.databases || [result.database];
    summary.textContent = `${result.rows.length} rows shown · ${result.source} · ${databases.join(", ")}` +
      (result.period?.period_shift ?
        ` · ${result.period.period_label_date} · ${result.period.period_shift}` : "") +
      (result.truncated ? " · Preview limit reached" : "");
    table("mssql-query-rows", result.columns, result.rows, "No rows returned.");
  } catch (error) {
    summary.textContent = error.message;
  }
}
async function loadSavedQuery(offset = 0, filters = {
  kpi: $("query-kpi").value, date: $("query-date").value, shift: $("query-shift").value
}, previous = []) {
  const summary = $("saved-query-summary");
  const controls = $("saved-query-pages");
  summary.textContent = "Reading saved results…";
  controls.hidden = true;
  $("saved-query-rows").replaceChildren();
  try {
    const result = await api(url("results-page", {...filters, offset, limit: 50}));
    if (filters.result_version != null && filters.result_version !== result.result_version) {
      summary.textContent = "Saved results changed. Run the query again to start from the first page.";
      return;
    }
    const pageFilters = {kpi: filters.kpi, shift: filters.shift, from: result.from, to: result.to,
      result_version: result.result_version};
    savedQuery = {filters: pageFilters, offset, previous, next: result.next_offset};
    const columns = [...new Set(result.shifts.flatMap(shift => shift.rows.flatMap(Object.keys)))];
    const rows = result.shifts.flatMap(shift => shift.rows.map(row => [
      shift.production_date, shift.shift, ...columns.map(column => row[column])
    ]));
    summary.textContent = result.result_version == null ? "No saved result for this KPI." :
      `${rows.length} of ${result.total_rows ?? rows.length} rows shown · Result version ${result.result_version}`;
    table("saved-query-rows", ["Production date", "Saved shift", ...columns], rows, "No rows match these filters.");
    $("saved-query-prev").disabled = previous.length === 0;
    $("saved-query-next").disabled = result.next_offset == null;
    controls.hidden = offset === 0 && result.next_offset == null;
  } catch (error) {
    summary.textContent = error.message;
  }
}
function resultFilters() {
  return {kpi: $("results-kpi").value, from: $("results-from").value,
    to: $("results-to").value, shift: $("results-shift").value};
}
async function loadResults() {
  selectedShift = null;
  $("result-detail").hidden = true;
  const request = resultFilters();
  if (!request.kpi) {
    table("shift-results", [], [], "Register a KPI to browse results.");
    return;
  }
  const data = await api(url("results", request));
  $("result-checkpoint").textContent = data.checkpoint ?
    "Latest result version " + data.checkpoint.result_version + " · Saved " + stamp(data.checkpoint.committed_at) :
    "No saved checkpoint for this KPI.";
  showShifts("shift-results", data.shifts || [], request);
}
function showShifts(target, shifts, filters) {
  table(target, ["Production date", "Shift", "Queried from", "Queried through", "Rows", "Calculated", "Source version", ""],
    shifts.map(shift => [shift.production_date, shift.shift, stamp(shift.data_from),
      stamp(shift.data_before), shift.rows, stamp(shift.calculated_at), shift.source_version,
      filters ? button("View", async () => {
        selectedShift = {...filters, start: shift.start, period_id: shift.period_id};
        rowOffset = 0;
        $("row-search").value = "";
        $("detail-title").textContent = shift.production_date + " · " + shift.shift;
        await loadRows();
        $("result-detail").scrollIntoView({block: "nearest"});
      }) : null]), "No saved shifts match the selection.");
}
async function loadRows() {
  if (!selectedShift) return;
  const data = await api(url("results", {...selectedShift, search: $("row-search").value, offset: rowOffset}));
  $("result-detail").hidden = false;
  const shown = data.rows?.length || 0;
  $("row-count").textContent = shown ?
    "Rows " + (rowOffset + 1) + "–" + (rowOffset + shown) + " of " + data.matched :
    "No matching rows";
  $("rows-prev").disabled = rowOffset <= 0;
  $("rows-next").disabled = rowOffset + shown >= data.matched;
  table("rows", data.columns || [], data.rows || [], "No matching rows.");
}
async function overviewResults() {
  const kpi = catalog.kpis.find(item => item.enabled) || catalog.kpis.find(item => item.registered);
  if (!kpi) return;
  $("overview-results-title").textContent = kpi.id;
  try {
    const data = await api(url("results", {kpi: kpi.id}));
    showShifts("overview-results", (data.shifts || []).slice(0, 5));
  } catch (error) {
    $("overview-results").replaceChildren(node("p", error.message, "empty"));
  }
}
async function loadConfig() {
  const file = $("config-file").value;
  if (!file) return;
  const dto = await api(url("config", {file}));
  selectedConfig = {file, revision: dto.revision};
  $("config-editor").value = dto.yaml;
}
async function openDiscovery(kpi = null) {
  options("discover-scope", catalog.kpis.filter(item => item.discoverable).map(item => item.id),
    "All KPIs");
  $("discover-scope").value = kpi ?? "";
  $("allow-lossy").checked = false;
  discoveryStarts.clear();
  discoveryPersistence.clear();
  clearDiscovery("Preview a KPI to see its source tables and proposed configuration.");
  $("discover-dialog").showModal();
  if (kpi) await discover(false);
}
function setDiscoveryBusy(busy, applying = false) {
  discoveryBusy = busy;
  applyingDiscovery = applying;
  for (const control of $("discover-form").elements) control.disabled = busy;
  for (const control of $("discovered-catalog").querySelectorAll("select, input")) {
    control.disabled = busy || control.dataset.fixedPersistence === "true";
  }
  $("close-discover").disabled = applying;
  updateDiscoveryActions();
}
function updateDiscoveryActions() {
  $("apply-discover").disabled = discoveryBusy || !preview?.canApply;
  for (const check of $("discovered-catalog").querySelectorAll("[data-preview-discovery-table]")) {
    check.disabled = discoveryBusy;
  }
  for (const save of $("discovered-catalog").querySelectorAll("[data-save-discovery-table]")) {
    save.disabled = discoveryBusy || !reviewedTables.has(save.dataset.saveDiscoveryTable);
  }
}
function invalidateDiscoveryPreview(message, table = null) {
  preview = null;
  if (table === null) reviewedTables.clear();
  else reviewedTables.delete(table);
  for (const row of $("discovered-catalog").children) {
    if (table === null || row.dataset.discoverySource === table) {
      row.querySelector(".discovery-table-feedback")?.replaceChildren();
    }
  }
  updateDiscoveryActions();
  $("discovery-apply-status").textContent = message;
}
function clearDiscovery(message) {
  discoveryRound += 1;
  invalidateDiscoveryPreview(message);
  $("discover-review").hidden = true;
  $("discover-note").hidden = true;
  $("discovery-yaml").open = false;
  setDiscoveryBusy(false);
}
function discoveredTable(source, previousOpen) {
  const [, database, schema, name] = source.identity;
  const labels = {review: ["Needs review", "warn"], new: ["Add table", "good"],
    expand: ["Add columns", "good"],
    retention: ["Update retention", "good"],
    configured: ["Configured", ""]};
  const [label, tone] = labels[source.status];
  const details = node("details", null, "discovery-table");
  details.open = previousOpen ?? Boolean(source.missing_columns?.length || source.retention_changed ||
    source.issue?.includes("Keep table persistent"));
  const key = JSON.stringify(source.identity);
  details.dataset.discoverySource = key;
  const heading = node("span", null, "discovery-table-name");
  heading.append(node("strong", `${schema}.${name}`), node("small", `${database} / ${source.identity[0]}`));
  if (source.issue) heading.append(node("small", source.issue, "discovery-issue"));
  const summary = node("summary");
  summary.append(heading, node("span", label, "badge " + tone));
  details.append(summary);
  let persistentInput;
  if (source.can_choose_persistence) {
    const container = node("div", null, "discovery-persistence");
    const label = node("label", null, "check");
    persistentInput = node("input");
    persistentInput.type = "checkbox";
    persistentInput.setAttribute("aria-label", `Keep ${database}.${schema}.${name} persistent`);
    setPersistenceChoice(discoveryStarts.get(key) ?? source.cdc_start);
    persistentInput.addEventListener("change", () => {
      discoveryPersistence.set(key, persistentInput.checked);
      invalidateDiscoveryPreview("Use Preview table to check the updated retention.", key);
    });
    label.append(persistentInput, node("span", "Keep table persistent"));
    container.append(label, node("p", "No age-based expiry. Applies to every KPI using this table.", "muted"));
    details.append(container);
  }
  function setPersistenceChoice(start) {
    if (!persistentInput) return;
    const snapshotOnly = start === "snapshot_only";
    persistentInput.checked = snapshotOnly || (discoveryPersistence.get(key) ?? source.configured_persistent);
    persistentInput.dataset.fixedPersistence = String(snapshotOnly);
    persistentInput.disabled = snapshotOnly;
  }
  if (source.choose_cdc_start) {
    details.open = true;
    const container = node("div", null, "discovery-start");
    const label = node("label", "CDC startup mode");
    const select = node("select");
    select.setAttribute("aria-label", `CDC startup mode for ${database}.${schema}.${name}`);
    select.append(new Option("Choose a startup mode", ""));
    for (const [value, [title]] of Object.entries(discoveryStartModes)) {
      select.append(new Option(title, value));
    }
    select.value = discoveryStarts.get(key) ?? source.cdc_start ?? "";
    const help = node("p", discoveryStartModes[select.value]?.[1] ?? "", "muted");
    select.addEventListener("change", () => {
      if (select.value) discoveryStarts.set(key, select.value);
      else discoveryStarts.delete(key);
      setPersistenceChoice(select.value);
      help.textContent = discoveryStartModes[select.value]?.[1] ?? "";
      invalidateDiscoveryPreview("Use Preview table to check the updated startup mode.", key);
    });
    label.append(select);
    container.append(label, help);
    details.append(container);
  }
  const fields = node("dl", null, "discovery-fields");
  const published = status.duckdb?.tables?.find(table =>
    JSON.stringify(table.source) === JSON.stringify(source.identity)
  )?.published_columns;
  const configured = new Set((source.configured_columns || []).map(column => column.toLowerCase()));
  const pending = missingStagedColumns(
    source.required_columns.filter(column => configured.has(column.toLowerCase())), published
  );
  const values = [
    ["Used by", source.kpis.join(", ")],
    ["Staging mode", source.mode],
    ["CDC startup mode", source.choose_cdc_start ? null : discoveryStartModes[source.cdc_start]?.[0]],
    [source.retention_changed ? "Proposed retention" : "Retention",
      source.retention_days != null ? `${source.retention_days} days` : source.persistent ? "Persistent" : null],
    ["Poll interval", source.poll_interval_seconds == null ? null : `${source.poll_interval_seconds} seconds`],
    ["Event timestamp", source.event_timestamp ?? source.event_candidates.join(", ")],
    ["Verified key", source.verified_key.join(", ")],
    ["Key index", source.key_index],
    ["SQL Server CDC", source.native_cdc ? "Enabled" : "Disabled"],
    ["Capture instances", source.captures.join(", ")],
    ["Selected capture", source.selected_capture],
    [`Columns used by KPI SQL (${source.required_columns.length} of ${source.column_count})`,
      source.required_columns.join(", ")],
    [`Configured columns (${source.configured_columns?.length ?? 0})`, source.configured_columns?.join(", ")],
    [`Published in DuckDB (${published?.length ?? 0})`, published && (published.join(", ") || "None published")],
    ["Saved columns awaiting staging", pending.join(", ")],
    ["Additional columns needed", source.missing_columns?.join(", ")],
    [`Columns after applying (${source.proposed_columns?.length ?? 0})`, source.proposed_columns?.join(", ")],
    ["Allowed lossy mappings", (source.proposed_lossy_columns?.length ?
      source.proposed_lossy_columns : source.lossy_columns).join(", ")]
  ];
  for (const [name, value] of values) {
    if (value) fields.append(node("dt", name), node("dd", value));
  }
  details.append(fields);
  if (source.proposed_columns || source.retention_changed || pending.length) {
    const steps = {
      "Rolling poll": "Restart DuckDB to reconcile the retained window on the next poll.",
      "Reference poll": "Restart DuckDB to reconcile the full source table on the next poll.",
      "Native CDC": ["cdc_only", "cdc_append"].includes(source.cdc_start) ?
        "Choose a controlled snapshot to backfill history, or explicitly replace staging to restart continuous CDC from the latest position." :
        "Take a controlled CDC baseline with --initialize --controlled --replace to apply the changed staging settings.",
      "Snapshot only": "Refresh the snapshot with load-history --full --replace before calculating with the new columns."
    };
    details.append(node("p", steps[source.mode] ?? "Refresh the staged table before calculating with the new columns.", "muted"));
  }
  if (source.status !== "configured" || source.can_choose_persistence) {
    const actions = node("div", null, "actions end discovery-table-actions");
    const feedback = node("small", null, "discovery-table-feedback");
    feedback.setAttribute("role", "status");
    const check = node("button", "Preview table", "discovery-table-preview");
    check.type = "button";
    check.dataset.previewDiscoveryTable = "";
    check.setAttribute("aria-label", `Preview configuration for ${schema}.${name}`);
    check.addEventListener("click", () => previewDiscoveryTable(source.identity, details, feedback));
    const save = node("button", "Save table configuration");
    save.type = "button";
    save.disabled = true;
    save.dataset.saveDiscoveryTable = key;
    save.setAttribute("aria-label", `Save configuration for ${schema}.${name}`);
    save.addEventListener("click", () => discover(false, source.identity));
    actions.append(feedback, check, save);
    details.append(actions);
  }
  return details;
}
function discoveryApplyMessage(result, tableChanges, updates) {
  if (result.applied) {
    if (updates) return "Saved to config.yaml. Follow the replication step on each updated table.";
    const additions = result.tables.filter(source => source.status === "new");
    if (additions.length && additions.every(source => ["cdc_only", "cdc_append"].includes(source.cdc_start))) {
      return result.cdc_only_sync_queued ? "Saved to config.yaml. CDC-only sync is queued." :
        "Saved to config.yaml. CDC-only tables initialize when DuckDB starts.";
    }
    return tableChanges ? "Saved to config.yaml. Initialize new tables in the selected mode before starting DuckDB." : "Saved to config.yaml.";
  }
  if (result.issue_count) {
    const messages = [];
    if (result.tables.some(source => source.issue?.startsWith("Review lossy column mappings"))) {
      messages.push("If you accept the flagged conversions, select Allow lossy column mappings and preview again.");
    }
    if (result.tables.some(source => source.choose_cdc_start && !source.cdc_start)) {
      messages.push("Choose a CDC startup mode for each new CDC table.");
    }
    if (result.tables.some(source => source.can_save)) {
      messages.push("You can save ready tables individually.");
    }
    return [`${result.issue_count} ${result.issue_count === 1 ? "issue blocks" : "issues block"} Apply all.`, ...messages].join(" ");
  }
  if (!result.has_changes) return "No configuration changes to apply.";
  if (!result.single_file) return "Copy the proposed YAML into the appropriate config fragments.";
  return "Preview is ready to apply.";
}
function renderDiscovery(result, savedMessage = "") {
  const kpis = Object.entries(result.kpis);
  const failures = kpis.filter(([, check]) => check.issue);
  const sourceChanges = kpis.filter(([, check]) => check.change && !check.issue);
  const tableChanges = result.tables.filter(source => source.status === "new").length;
  const expansions = result.tables.filter(source => source.status === "expand").length;
  const retentionChanges = result.tables.filter(source => source.retention_changed).length;
  const summary = `${kpis.length} KPIs checked · ${result.tables.length} source tables · ` +
    `${tableChanges} table additions · ${expansions} column expansions · ` +
    `${retentionChanges} retention changes · ${sourceChanges.length} KPI updates`;
  $("discover-note").textContent = summary;
  $("discover-note").hidden = false;
  $("discovery-apply-status").textContent = [savedMessage,
    discoveryApplyMessage(result, tableChanges, expansions + retentionChanges)].filter(Boolean).join(" ");

  const checks = $("discovery-kpi-checks");
  checks.replaceChildren();
  if (failures.length) {
    const issuePanel = node("details", null, "discovery-kpi-issues");
    issuePanel.open = true;
    issuePanel.append(node("summary", `KPI SQL issues (${failures.length})`));
    const eligible = new Set(catalog.kpis.filter(item => item.discoverable).map(item => item.id));
    for (const [name, check] of failures) {
      const row = node("div", null, "discovery-check");
      const issue = node("div");
      issue.append(node("strong", name), node("p", check.issue));
      row.append(issue);
      if (!$("discover-scope").value && eligible.has(name)) {
        row.append(button("Preview only this KPI", async () => {
          if (discoveryBusy) return;
          $("discover-scope").value = name;
          discoveryStarts.clear();
          discoveryPersistence.clear();
          await discover(false);
        }));
      }
      issuePanel.append(row);
    }
    checks.append(issuePanel);
  }
  if (sourceChanges.length) {
    const details = node("details", null, "discovery-kpi-changes");
    details.append(node("summary", `KPI configuration changes (${sourceChanges.length})`));
    const changes = node("ul");
    for (const [name, check] of sourceChanges) {
      const label = check.change === "register" ? "Register as disabled" : "Update source bindings";
      changes.append(node("li", `${name} · ${label} (${check.table_count} tables)`));
    }
    details.append(changes);
    checks.append(details);
  }

  const order = {review: 0, expand: 1, retention: 1, new: 2, configured: 3};
  const sources = [...result.tables].sort((left, right) => order[left.status] - order[right.status]);
  const tableList = $("discovered-catalog");
  const previous = new Map([...tableList.querySelectorAll("[data-discovery-source]")]
    .map(details => [details.dataset.discoverySource, details.open]));
  const dialog = $("discover-dialog");
  const scrollTop = dialog.scrollTop;
  tableList.replaceChildren(...sources.map(source => discoveredTable(
    result.applied ? {...source, choose_cdc_start: false, can_choose_persistence: false, status: "configured",
      configured_columns: source.proposed_columns ?? source.configured_columns, missing_columns: []} : source,
    previous.get(JSON.stringify(source.identity))
  )));
  $("discovery-yaml").hidden = !result.has_changes;
  $("discover-preview").textContent = result.yaml;
  $("discover-review").hidden = false;
  dialog.scrollTop = scrollTop;
}
function discoveryValues() {
  return {
    retention_days: Number($("retention").value), allow_lossy: $("allow-lossy").checked,
    kpi: $("discover-scope").value || null,
    cdc_starts: [...discoveryStarts].map(([identity, mode]) => [JSON.parse(identity), mode]),
    persistent_tables: [...discoveryPersistence].map(([identity, value]) => [JSON.parse(identity), value])
  };
}
async function previewDiscoveryTable(identity, details, feedback) {
  if (discoveryBusy || !$("discover-form").reportValidity()) return;
  const key = JSON.stringify(identity);
  const values = discoveryValues();
  const round = ++discoveryRound;
  reviewedTables.delete(key);
  feedback.textContent = "Checking table settings…";
  setDiscoveryBusy(true);
  let row = details;
  try {
    const result = await api("discovery", values);
    if (round !== discoveryRound || !$("discover-dialog").open) return;
    const table = result.tables.find(item => JSON.stringify(item.identity) === key);
    if (!table) {
      feedback.textContent = "This table is no longer part of the selected KPI scope. Run the bulk preview again.";
      return;
    }
    if (table.can_save) reviewedTables.set(key, {values, revision: result.revision});
    row = discoveredTable(table, true);
    details.replaceWith(row);
    const status = row.querySelector(".discovery-table-feedback");
    if (status && !table.issue) {
      status.textContent = table.can_save ? "Ready to save." :
        result.single_file ? "No changes to save." : "Saving requires a single config.yaml.";
    }
    if (!preview) $("discovery-apply-status").textContent = "Use the bulk Preview before applying all changes.";
  } catch (error) {
    if (round === discoveryRound) feedback.textContent = error.message;
  } finally {
    if (round === discoveryRound) {
      setDiscoveryBusy(false);
      const action = row.querySelector("[data-save-discovery-table]:enabled") ??
        row.querySelector("[data-preview-discovery-table]");
      action?.focus({preventScroll: true});
    }
  }
}
async function discover(apply, table = null) {
  const saving = apply || table !== null;
  if (discoveryBusy || (!saving && !$("discover-form").reportValidity())) return;
  const reviewed = table === null ? preview : reviewedTables.get(JSON.stringify(table));
  if (saving && !reviewed) return;
  let values = saving ? reviewed.values : discoveryValues();
  const revision = saving ? reviewed.revision : undefined;
  const round = ++discoveryRound;
  const message = table ? "Validating and saving the selected table…" :
    apply ? "Checking and applying the plan…" : "Reading catalog metadata…";
  invalidateDiscoveryPreview(message);
  setDiscoveryBusy(true, saving);
  let savedMessage = "";
  try {
    let result = await api("discovery", {...values, apply, revision, apply_table: table});
    if (result.saved_table) {
      savedMessage = `Saved ${result.saved_table.slice(1).join(".")} to config.yaml.`;
      if (result.cdc_only_sync_queued) savedMessage += " CDC-only sync is queued.";
      $("discovery-apply-status").textContent = savedMessage + " Refreshing the preview…";
      await run(refreshCatalog);
      values = discoveryValues();
      result = await api("discovery", values);
    }
    if (round !== discoveryRound || !$("discover-dialog").open) return;
    renderDiscovery(result, savedMessage);
    if (!result.applied) {
      preview = {values, revision: result.revision, canApply: result.can_apply};
      for (const source of result.tables) {
        if (source.can_save) reviewedTables.set(JSON.stringify(source.identity), preview);
      }
    }
    if (result.applied) await run(refreshCatalog);
  } catch (error) {
    if (round !== discoveryRound) return;
    invalidateDiscoveryPreview([savedMessage, error.message].filter(Boolean).join(" "));
  } finally {
    if (round === discoveryRound) setDiscoveryBusy(false);
  }
}
const pages = new Set(["overview", "duckdb", "kpis", "engine", "results", "apis", "query-testing", "settings"]);
async function showPage() {
  let current = location.hash.slice(1);
  if (!pages.has(current)) current = "overview";
  for (const name of pages) {
    $(name).hidden = name !== current;
    const link = document.querySelector('nav a[href="#' + name + '"]');
    if (name === current) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  if (current === "overview") await overviewResults();
  if (current === "results") await loadResults();
  if (current === "apis") await loadApiAccess();
  else hideApiToken();
  if (current === "settings" && selectedConfig === null) await loadConfig();
}
on("refresh", "click", async () => {
  await refreshCatalog();
  await refreshStatus();
  if (location.hash === "#results") await loadResults();
  if (location.hash === "#overview" || !location.hash) await overviewResults();
});
for (const el of document.querySelectorAll("[data-control]")) {
  el.addEventListener("click", () => run(() => control(...el.dataset.control.split(":")), el));
}
on("discover-kpis", "click", () => openDiscovery());
on("new-table", "click", () => openTable());
on("close-table", "click", () => { $("table-panel").hidden = true; });
on("close-table-data", "click", () => $("table-data-dialog").close());
$("table-data-dialog").addEventListener("close", () => {
  tableView = null;
  tableViewRound += 1;
});
$("table-data-form").addEventListener("submit", event => {
  event.preventDefault();
  const filters = Object.fromEntries([...$("table-data-filters").querySelectorAll("input")]
    .filter(input => input.value !== "").map(input => [input.name, input.value]));
  loadTableData({direction: $("table-data-order").value, filters, offset: 0}, []);
});
$("table-data-prev").addEventListener("click", () => {
  const {query, previous} = tableView;
  loadTableData({...query, offset: previous.at(-1)}, previous.slice(0, -1));
});
$("table-data-next").addEventListener("click", () => {
  const {query, previous, next} = tableView;
  loadTableData({...query, offset: next}, [...previous, query.offset]);
});
on("cancel-table-cdc", "click", () => $("table-cdc-dialog").close());
on("table-cdc-mode", "change", renderTableCdcMode);
on("table-cdc-form", "submit", async () => {
  const {name, revision} = tableCdcPreview;
  $("table-cdc-error").hidden = true;
  try {
    await api("table-cdc", {name, revision, mode: $("table-cdc-mode").value,
      controlled: $("table-cdc-controlled").checked, replace_existing: $("table-cdc-replace").checked});
  } catch (error) {
    $("table-cdc-error").textContent = error.message;
    $("table-cdc-error").hidden = false;
    return;
  }
  $("table-cdc-dialog").close();
  notice("CDC start queued for " + name + ".");
  await refreshCatalog();
  await refreshStatus();
});
on("cancel-delete-table", "click", () => $("delete-table-dialog").close());
$("delete-table-dialog").addEventListener("cancel", event => {
  if (deletePending) event.preventDefault();
});
on("delete-table-form", "submit", async () => {
  if (!deletePreview || deletePending) return;
  deletePending = true;
  $("cancel-delete-table").disabled = true;
  $("delete-table-error").hidden = true;
  const {name, revision} = deletePreview;
  try {
    const result = await api("table-delete", {name, revision});
    $("delete-table-dialog").close();
    if ($("table-name").value === name) $("table-panel").hidden = true;
    const disabled = result.disabled_kpis.length;
    notice(name + " deleted from DuckDB and configuration." + (disabled ?
      ` Disabled ${disabled} ${disabled === 1 ? "KPI" : "KPIs"}.` : ""));
    await refreshCatalog();
    await refreshStatus();
  } catch (error) {
    if (!$("delete-table-dialog").open) throw error;
    $("delete-table-error").textContent = error.message;
    $("delete-table-error").hidden = false;
  } finally {
    deletePending = false;
    $("cancel-delete-table").disabled = false;
  }
});
for (const [index, tab] of duckTabs.entries()) {
  tab.addEventListener("click", () => selectDuckTab(tab));
  tab.addEventListener("keydown", event => {
    const target = {ArrowRight: (index + 1) % duckTabs.length,
      ArrowLeft: (index - 1 + duckTabs.length) % duckTabs.length,
      Home: 0, End: duckTabs.length - 1}[event.key];
    if (target === undefined) return;
    event.preventDefault();
    selectDuckTab(duckTabs[target], true);
  });
}
on("new-source", "click", () => openSource());
on("close-source", "click", () => {
  selectedSource = null;
  $("source-yaml").value = "";
  $("source-panel").hidden = true;
});
on("source-form", "submit", async () => {
  if (!selectedSource) return;
  const result = await api("source", {...selectedSource, yaml: $("source-yaml").value});
  selectedSource = null;
  $("source-yaml").value = "";
  $("source-panel").hidden = true;
  await refreshCatalog();
  notice("Source " + result.source_id + " saved to " + result.file + ". Restart DuckDB to apply it.");
});
on("table-form", "submit", async () => {
  const name = $("table-name").value;
  const isNew = !Object.hasOwn(catalog.tables, name);
  await api("table", {name, yaml: $("table-yaml").value});
  $("table-panel").hidden = true;
  await refreshCatalog();
  const startsPolling = isNew && usesPolling(catalog.tables[name]) &&
    status.duckdb?.capabilities?.includes("poll_table");
  notice(startsPolling ? "Table saved. DuckDB will pick it up on the next sync." :
    "Table saved. Restart DuckDB to apply table settings.");
});
on("replication-form", "submit", async () => {
  await api("replication", {path: $("duck-path").value, threads: Number($("duck-threads").value),
    memory_limit: $("duck-memory").value, max_worker_connections: Number($("duck-connections").value),
    poll_interval_seconds: Number($("duck-interval").value)});
  notice("Saved to YAML. Apply the poll interval live or restart DuckDB for startup settings.");
  await refreshCatalog();
});
on("sync-kpis", "click", async () => {
  const data = await api("refresh", {});
  notice(data.added.length ? data.added.length + " KPI(s) registered as disabled." : "KPI list is current.");
  await refreshCatalog();
});
on("engine-form", "submit", async () => {
  await api("engine", {loop_interval_minutes: Number($("interval").value),
    workers: Number($("workers").value), cutoff_days: Number($("cutoff").value)});
  notice("Saved to YAML. Use Apply saved settings to update the running schedule.");
  await refreshCatalog();
});
on("pick-sql", "click", () => $("sql-files").click());
on("sql-files", "change", async () => {
  const files = [...$("sql-files").files];
  $("sql-files").value = "";
  if (!files.length) return;
  if (files.length > 50 || files.reduce((total, file) => total + file.size, 0) > 1_500_000) {
    throw new Error("Select at most 50 SQL files totaling no more than 1.5 MB.");
  }
  const data = await api("import", {files: await Promise.all(files.map(async file =>
    ({name: file.name, sql: await file.text()})))});
  notice(data.imported.length + " SQL file(s) imported. Refresh the engine KPI list to register them.");
  await refreshCatalog();
});
on("save-sql", "click", async () => {
  if (!selectedSql) return;
  await api("sql", {...selectedSql, sql: $("sql-editor").value});
  const dto = await api(url("sql", selectedSql));
  selectedSql.revision = dto.revision;
  notice("SQL saved. Enabled KPI definitions reload on the next calculation cycle.");
});
on("config-file", "change", loadConfig);
on("load-config", "click", loadConfig);
on("config-form", "submit", async () => {
  if (!selectedConfig) return;
  await api("config", {...selectedConfig, yaml: $("config-editor").value});
  await loadConfig();
  notice("YAML validated and saved. Apply live intervals from the service tab or restart for startup settings.");
  await refreshCatalog();
});
on("results-form", "submit", loadResults);
$("api-toggle").addEventListener("click", () => run(toggleApi));
$("api-hide-token").addEventListener("click", hideApiToken);
$("api-results-request").addEventListener("input", renderApiResultsRequest);
$("api-results-request").addEventListener("submit", event => event.preventDefault());
$("api-results-copy").addEventListener("click", copyApiResultsRequest);
$("api-user-form").addEventListener("submit", event => {
  event.preventDefault();
  run(async () => {
    await api("access", {action: "create", name: $("api-user-name").value.trim()});
    event.target.reset();
    await loadApiAccess();
  }, event.submitter);
});
$("api-token-form").addEventListener("submit", event => {
  event.preventDefault();
  run(async () => {
    hideApiToken();
    const issued = await api("access", {
      action: "issue", name: $("api-token-user").value, scope: $("api-token-scope").value,
      duration: $("api-token-duration").value,
    });
    $("api-token-value").value = issued.token;
    $("api-new-token").hidden = false;
    $("api-token-value").select();
    await loadApiAccess();
  }, event.submitter);
});
on("query-source", "change", () => {
  $("query-database").value = "";
  renderQueryDatabases();
});
on("mssql-query-form", "submit", runMssqlQuery);
on("saved-query-form", "submit", () => loadSavedQuery());
on("saved-query-prev", "click", () => loadSavedQuery(
  savedQuery.previous.at(-1), savedQuery.filters, savedQuery.previous.slice(0, -1)
));
on("saved-query-next", "click", () => loadSavedQuery(
  savedQuery.next, savedQuery.filters, [...savedQuery.previous, savedQuery.offset]
));
on("row-form", "submit", async () => { rowOffset = 0; await loadRows(); });
on("rows-prev", "click", async () => { rowOffset = Math.max(0, rowOffset - 50); await loadRows(); });
on("rows-next", "click", async () => { rowOffset += 50; await loadRows(); });
on("close-discover", "click", () => $("discover-dialog").close());
$("discover-dialog").addEventListener("cancel", event => {
  if (applyingDiscovery) event.preventDefault();
});
$("discover-dialog").addEventListener("close", () => clearDiscovery(""));
$("discover-form").addEventListener("input", event => {
  if (event.target.id === "discover-scope") {
    discoveryStarts.clear();
    discoveryPersistence.clear();
    clearDiscovery("Preview the selected KPI scope.");
  } else {
    invalidateDiscoveryPreview("Preview the updated retention before saving.");
  }
});
$("allow-lossy").addEventListener("change", () => {
  invalidateDiscoveryPreview("Preview the updated mapping choice before saving.");
});
$("discover-form").addEventListener("submit", event => {
  event.preventDefault();
  discover(false);
});
$("apply-discover").addEventListener("click", () => discover(true));
window.addEventListener("hashchange", () => run(showPage));
on("resource-toggle", "click", () => {
  const enabled = resourceTimer === null;
  setResourceMonitoring(enabled);
  try { localStorage.setItem("kpi.resource-monitoring", String(enabled)); } catch {}
});
try {
  if (localStorage.getItem("kpi.resource-monitoring") === "true") setResourceMonitoring(true);
} catch {}
run(async () => { await refreshCatalog(); await refreshStatus(); await showPage(); });
window.setInterval(() => {
  if (!document.hidden) refreshStatus().catch(() => {});
}, 4000);
