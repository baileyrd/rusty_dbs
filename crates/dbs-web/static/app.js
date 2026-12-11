"use strict";

// --- tiny helpers ----------------------------------------------------------

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));
const el = (tag, props = {}, ...kids) => {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    // `dataset` is a getter-only DOMStringMap — assign its keys, don't replace it.
    if (k === "dataset") Object.assign(n.dataset, v);
    else n[k] = v;
  }
  for (const k of kids) n.append(k);
  return n;
};

// --- auth token (dbs serve --token) -----------------------------------------
// Picked up once from the URL fragment (#token=..., never sent to the server or
// logged), stored locally and sent as a Bearer header on every api() call.
// POST /api/login then trades it for an HttpOnly session cookie, which is what
// authenticates URL-based consumers (EventSource, <img>, downloads) that can't
// set headers — the token itself never appears in a request URL.

const TOKEN_KEY = "dbs-token";
(function pickupToken() {
  const t = new URLSearchParams(location.hash.slice(1)).get("token");
  if (t) {
    localStorage.setItem(TOKEN_KEY, t);
    history.replaceState(null, "", location.pathname + location.search);
  }
})();

// Resolves once the session cookie is installed (or there is no token), so
// nothing that needs it — EventSource, images, downloads — starts earlier.
const loginReady = (async () => {
  const stored = localStorage.getItem(TOKEN_KEY);
  if (!stored) return;
  try {
    await fetch("/api/login", { method: "POST", headers: { Authorization: "Bearer " + stored } });
  } catch (_) {}
})();

async function api(path, opts = {}) {
  const headers = { "Content-Type": "application/json", ...(opts.headers || {}) };
  const t = localStorage.getItem(TOKEN_KEY);
  if (t) headers["Authorization"] = "Bearer " + t;
  const res = await fetch(path, {
    ...opts,
    headers,
  });
  if (!res.ok) {
    let detail = res.statusText;
    try { detail = (await res.json()).detail || detail; } catch (_) {}
    const err = new Error(detail);
    err.status = res.status;
    throw err;
  }
  return res.status === 204 ? null : res.json();
}

let toastTimer = null;
function toast(msg, kind = "") {
  const t = $("#toast");
  t.textContent = msg;
  t.className = "toast " + kind;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => t.classList.add("hidden"), 4000);
}

const statusClass = (s) => "st-" + (s || "");

// Run statuses → semantic badge/dot tones, kept separate from the accent so
// health always reads unambiguously.
const STATUS_TONE = {
  success: "ok", partial: "warn", failed: "err",
  skipped: "info", interrupted: "warn", running: "info",
};
const tone = (s) => STATUS_TONE[s] || "neutral";
const badge = (s, text) => el("span", { className: "badge " + tone(s), textContent: text ?? s });
const dot = (s) => el("span", { className: "dot " + tone(s) });

const num = (n) => (typeof n === "number" ? n.toLocaleString() : n);

function fmtBytes(n) {
  if (!n) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let v = n, i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${v.toFixed(i > 0 && v < 10 ? 1 : 0)} ${units[i]}`;
}

// "today 06:02" / "yesterday 22:00" / "Jul 3 06:02" — falls back to the raw
// string when the timestamp doesn't parse.
function fmtWhen(iso) {
  if (!iso) return "—";
  const t = new Date(iso);
  if (isNaN(t)) return iso.replace("T", " ").slice(0, 16);
  const time = t.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hour12: false });
  const day = new Date(t); day.setHours(0, 0, 0, 0);
  const today = new Date(); today.setHours(0, 0, 0, 0);
  const diff = Math.round((today - day) / 86400000);
  if (diff === 0) return `today ${time}`;
  if (diff === 1) return `yesterday ${time}`;
  const d = t.toLocaleDateString([], { month: "short", day: "numeric" });
  return `${d} ${time}`;
}

const fmtStamp = (iso) => (iso || "").replace("T", " ").slice(0, 19);

// --- tabs / navigation -------------------------------------------------------

const TAB_TITLES = {
  dashboard: "Overview", browse: "Library", history: "Activity",
  sources: "Sources", add: "Add source", connectors: "Connectors",
  secrets: "API keys", export: "Export", research: "Research", verify: "Verify",
};

const LOADERS = {};
function switchTab(tab) {
  closeMobileSidebar();
  // "Add source" lives under Sources in the nav.
  const navTab = tab === "add" ? "sources" : tab;
  // Source sub-links all share data-tab="source" — match on the source name too.
  $$(".nav-item").forEach((b) => b.classList.toggle("active",
    b.dataset.tab === navTab && (navTab !== "source" || b.dataset.source === SOURCE_PAGE.name)));
  $$(".tab").forEach((s) => s.classList.toggle("hidden", s.id !== "tab-" + tab));
  if ($(`#nav-advanced [data-tab="${navTab}"]`)) $("#nav-advanced").open = true;
  const crumb = tab === "source"
    ? `Library / ${SOURCE_PAGE.name}`
    : (TAB_TITLES[tab] || tab);
  $("#crumb").textContent = crumb;
  document.title = tab === "dashboard" ? "Daily Backup System" : `${crumb} — Daily Backup System`;
  if (LOADERS[tab]) LOADERS[tab]();
}
$$(".nav-item").forEach((btn) => {
  btn.addEventListener("click", () => switchTab(btn.dataset.tab));
});
$$("[data-goto]").forEach((btn) => {
  btn.addEventListener("click", () => switchTab(btn.dataset.goto));
});

// --- mobile sidebar (hidden by default under the `max-width: 760px`
// breakpoint; `.open` on both `.sidebar` and `.sidebar-scrim` reveals it
// as a slide-in drawer) ------------------------------------------------------

function closeMobileSidebar() {
  $("#menu-toggle").setAttribute("aria-expanded", "false");
  document.querySelector(".sidebar").classList.remove("open");
  $("#sidebar-scrim").classList.remove("open");
}
$("#menu-toggle").addEventListener("click", () => {
  const sidebar = document.querySelector(".sidebar");
  const open = !sidebar.classList.contains("open");
  sidebar.classList.toggle("open", open);
  $("#sidebar-scrim").classList.toggle("open", open);
  $("#menu-toggle").setAttribute("aria-expanded", String(open));
});
$("#sidebar-scrim").addEventListener("click", closeMobileSidebar);
document.addEventListener("keydown", (e) => { if (e.key === "Escape") closeMobileSidebar(); });

// --- theme -------------------------------------------------------------------

function applyTheme(theme) {
  if (theme) document.documentElement.dataset.theme = theme;
  else delete document.documentElement.dataset.theme;
}
applyTheme(localStorage.getItem("dbs-theme") || "");
$("#theme-toggle").addEventListener("click", () => {
  const current = document.documentElement.dataset.theme
    || (window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
  const next = current === "dark" ? "light" : "dark";
  localStorage.setItem("dbs-theme", next);
  applyTheme(next);
});

// --- meta ------------------------------------------------------------------

let META = {};

async function loadMeta() {
  try {
    const m = await api("/api/meta");
    META = m;
    // Research is a compile-time feature: the tab starts hidden, shown only when confirmed.
    document.querySelector('[data-tab="research"]')?.classList.toggle("hidden", m.research !== true);
    $("#meta-version").textContent = `dbs v${m.tool_version}`;
    $("#meta").textContent = `core API v${m.core_api_version}\n${m.config_path}`
      + (m.setup_enabled ? "\nsetup enabled" : "")
      + (m.scheduler_enabled ? "\nscheduler on" : "");
    const fmt = $("#export-format");
    fmt.innerHTML = "";
    m.formats.forEach((f) => fmt.append(el("option", { value: f, textContent: f })));
  } catch (e) { toast(e.message, "err"); }
}

// --- shared status fetch (health chip + nav counts) --------------------------

function updateHealthChip(rows) {
  const chip = $("#health-chip");
  if (!rows.length) { chip.classList.add("hidden"); return; }
  const failed = rows.filter((r) => r.last_run_status === "failed").length;
  const partial = rows.filter((r) => r.last_run_status === "partial").length;
  const d = $("#health-dot");
  const t = $("#health-text");
  if (failed) { d.className = "dot err"; t.textContent = `${failed} source${failed > 1 ? "s" : ""} failing`; }
  else if (partial) { d.className = "dot warn"; t.textContent = `${partial} source${partial > 1 ? "s" : ""} partial`; }
  else { d.className = "dot ok"; t.textContent = "all sources healthy"; }
  chip.classList.remove("hidden");
}

// --- VPN awareness -------------------------------------------------------------
// Sources marked requires_vpn run through the server's VPN wrapper. The UI
// tags them and, when the tunnel is verifiably down, disables their Run
// buttons (the wrapper is fail-closed, so running anyway would just fail).

let VPN = { relevant: false, up: null, detail: "" };

function applyVpnUI() {
  $$(".vpn-pill").forEach((pill) => {
    if (VPN.up === false) {
      pill.className = "badge warn vpn-pill";
      pill.textContent = "VPN down";
      pill.title = VPN.detail || "VPN tunnel is down";
    } else {
      pill.className = "badge info vpn-pill";
      pill.textContent = "VPN";
      pill.title = VPN.up ? `Runs through the VPN tunnel — ${VPN.detail}` : "Runs through the VPN tunnel";
    }
  });
  $$('.run-btn[data-vpn="1"]').forEach((btn) => {
    if (btn.dataset.srcDisabled) return; // disabled source stays disabled
    if (VPN.up === false) {
      btn.disabled = true;
      btn.title = "VPN tunnel is down — start it with: sudo systemctl start vpn-netns";
    } else {
      btn.disabled = false;
      btn.title = "Runs through the VPN tunnel";
    }
  });
}

async function refreshVpn(rows) {
  if (!rows.some((r) => r.requires_vpn)) {
    VPN = { relevant: false, up: null, detail: "" };
    return;
  }
  try { VPN = await api("/api/vpn"); } catch (_) { return; }
  applyVpnUI();
}

// --- dashboard (overview) ----------------------------------------------------

function tile(label, value, deltaText, deltaClass = "flat") {
  return el("div", { className: "card tile" },
    el("div", { className: "label", textContent: label }),
    el("div", { className: "value", textContent: String(value) }),
    el("div", { className: "delta " + deltaClass, textContent: deltaText || "" }));
}

function runCounts(r) {
  const parts = [`+${num(r.items_created ?? 0)}`];
  if (r.items_updated) parts.push(`~${num(r.items_updated)}`);
  if (r.items_deleted) parts.push(`✕${num(r.items_deleted)}`);
  return parts.join(" ");
}

function sourceRow(s, { compact = false } = {}) {
  const row = el("div", { className: "source-row" + (s.enabled ? "" : " disabled") });
  row.append(dot(s.last_run_status || (s.enabled ? "" : "skipped")));
  row.append(el("span", { className: "sname", textContent: s.name }));
  row.append(el("span", { className: "stype", textContent: s.type }));
  if (s.requires_vpn) row.append(el("span", { className: "badge info vpn-pill", textContent: "VPN" }));
  if (s.due_now) row.append(el("span", { className: "badge warn", textContent: "due now" }));
  row.append(s.last_run_status ? badge(s.last_run_status) : badge("", s.enabled ? "no runs yet" : "disabled"));
  const nextDue = !compact && !s.due_now && s.next_due_at
    ? ` · due ${fmtWhen(s.next_due_at)}` : "";
  row.append(el("span", {
    className: "slast",
    textContent: compact
      ? `${fmtWhen(s.last_run_at)}`
      : `${num(s.live_items)} items · ${num(s.run_count)} runs${nextDue}`,
  }));

  const ac = CONNECTOR_BY_TYPE[s.type] && CONNECTOR_BY_TYPE[s.type].auth_capture;
  if (!compact && ac && META.setup_enabled) {
    const login = el("button", { className: "btn small", textContent: ac.label });
    login.title = "Open a browser to capture this source's login session";
    // per_source captures write into the source's own tool dir -> per-source endpoint.
    login.addEventListener("click", () => ac.per_source
      ? sourceCapture(s.name, ac.label, login)
      : captureConnector(s.type, login));
    row.append(login);
    const importUrl = ac.per_source
      ? `/api/sources/${encodeURIComponent(s.name)}/import`
      : `/api/connectors/${encodeURIComponent(s.type)}/import`;
    row.append(importControl(importUrl));
  }
  const run = el("button", { className: "btn small run-btn", textContent: "Run", disabled: !s.enabled });
  if (!s.enabled) run.dataset.srcDisabled = "1";
  if (s.requires_vpn) run.dataset.vpn = "1";
  run.addEventListener("click", () => startBackup({ source: s.name }));
  row.append(run);
  if (!compact) {
    const toggle = el("button", { className: "btn small", textContent: s.enabled ? "Disable" : "Enable" });
    toggle.addEventListener("click", () => setSourceEnabled(s.name, !s.enabled));
    row.append(toggle);
    const remove = el("button", { className: "btn small err", textContent: "Remove" });
    remove.addEventListener("click", () => removeSource(s.name));
    row.append(remove);
  }
  return row;
}

// Shown wherever the source list is empty: the first thing a new user
// needs is a source, so make that one obvious button.
function emptySourcesCTA() {
  const btn = el("button", { className: "btn primary", textContent: "+ Add your first source" });
  btn.addEventListener("click", () => switchTab("add"));
  return el("div", { className: "empty-cta" },
    el("strong", { textContent: "Nothing is being backed up yet." }),
    el("span", { className: "muted", textContent: "Pick a service, paste its key or sign in, and you're done." }),
    btn);
}

function feedItem(r) {
  const what = el("div", { className: "what" });
  what.append(el("strong", { textContent: r.source_name || "?" }));
  what.append(document.createTextNode(` ${r.status} — `));
  what.append(el("span", { className: "counts", textContent: runCounts(r) }));
  if (r.error) what.append(document.createTextNode(` · ${r.error}`));
  return el("div", { className: "feed-item" },
    dot(r.status),
    el("div", {}, what, el("div", { className: "when", textContent: fmtWhen(r.started_at) })));
}

function renderSparkline(runs) {
  const card = $("#dash-spark-card");
  const svg = $("#dash-spark");
  const days = [];
  const today = new Date(); today.setHours(0, 0, 0, 0);
  for (let i = 13; i >= 0; i--) {
    const d = new Date(today); d.setDate(d.getDate() - i);
    days.push({ key: d.toDateString(), date: d, count: 0 });
  }
  const byKey = new Map(days.map((d) => [d.key, d]));
  let any = false;
  runs.forEach((r) => {
    const t = new Date(r.started_at);
    if (isNaN(t)) return;
    const b = byKey.get(new Date(t.getFullYear(), t.getMonth(), t.getDate()).toDateString());
    if (b) { b.count += r.items_created || 0; any = true; }
  });
  if (!any) { card.classList.add("hidden"); return; }

  const counts = days.map((d) => d.count);
  const max = Math.max(1, ...counts);
  const x = (i) => (i * 560) / (days.length - 1);
  const y = (c) => 88 - (c / max) * 72;
  const pts = counts.map((c, i) => `${x(i).toFixed(1)},${y(c).toFixed(1)}`);

  const NS = "http://www.w3.org/2000/svg";
  svg.innerHTML = "";
  [24, 52, 80].forEach((gy) => {
    const line = document.createElementNS(NS, "line");
    line.setAttribute("x1", "0"); line.setAttribute("x2", "560");
    line.setAttribute("y1", gy); line.setAttribute("y2", gy);
    line.setAttribute("stroke", "var(--border)"); line.setAttribute("stroke-width", "1");
    svg.append(line);
  });
  const area = document.createElementNS(NS, "polygon");
  area.setAttribute("points", pts.join(" ") + " 560,96 0,96");
  area.setAttribute("fill", "var(--accent-soft)");
  svg.append(area);
  const line = document.createElementNS(NS, "polyline");
  line.setAttribute("points", pts.join(" "));
  line.setAttribute("fill", "none");
  line.setAttribute("stroke", "var(--accent)");
  line.setAttribute("stroke-width", "2");
  line.setAttribute("stroke-linejoin", "round");
  svg.append(line);
  const end = document.createElementNS(NS, "circle");
  end.setAttribute("cx", "560"); end.setAttribute("cy", y(counts.at(-1)).toFixed(1));
  end.setAttribute("r", "3.5"); end.setAttribute("fill", "var(--accent)");
  svg.append(end);

  const fmt = (d) => d.toLocaleDateString([], { month: "short", day: "numeric" });
  $("#dash-spark-from").textContent = fmt(days[0].date);
  $("#dash-spark-to").textContent = `today · ${num(counts.at(-1))}`;
  const avg = Math.round(counts.reduce((a, b) => a + b, 0) / days.length);
  $("#dash-spark-aux").textContent = `avg ${num(avg)} / day`;
  card.classList.remove("hidden");
}

async function loadDashboard() {
  let rows, metrics, runs;
  try {
    [rows, metrics, runs] = await Promise.all([
      api("/api/status"),
      api("/api/metrics"),
      api("/api/history?limit=200"),
    ]);
  } catch (e) { toast(e.message, "err"); return; }

  updateHealthChip(rows);
  updateNavSources(rows);
  $("#nav-source-count").textContent = rows.length || "";

  const totals = metrics.by_source_kind.reduce(
    (acc, r) => ({ total: acc.total + r.total, live: acc.live + r.live, deleted: acc.deleted + r.deleted }),
    { total: 0, live: 0, deleted: 0 },
  );
  $("#nav-item-count").textContent = totals.live ? num(totals.live) : "";

  const todayKey = new Date().toDateString();
  const addedToday = runs
    .filter((r) => { const t = new Date(r.started_at); return !isNaN(t) && t.toDateString() === todayKey; })
    .reduce((a, r) => a + (r.items_created || 0), 0);
  const enabled = rows.filter((r) => r.enabled).length;
  const last = runs[0];

  const tiles = $("#dash-tiles");
  tiles.innerHTML = "";
  tiles.append(
    tile("Items stored", num(totals.live), addedToday ? `+${num(addedToday)} today` : "none added today",
      addedToday ? "up" : "flat"),
    tile("Sources", `${enabled} / ${rows.length}`,
      enabled === rows.length ? "all enabled" : `${rows.length - enabled} disabled`, "flat"),
    tile("Last run", last ? fmtWhen(last.started_at) : "never",
      last ? `${last.status} · ${runCounts(last)}` : "run a backup to get started",
      last && last.status === "success" ? "up" : last ? "warn" : "flat"),
    tile("Media stored", fmtBytes(metrics.media_bytes), `${num(metrics.media_count)} files`, "flat"),
  );

  const list = $("#dash-sources");
  list.innerHTML = "";
  $("#dash-sources-aux").textContent = rows.length ? `${rows.length} configured` : "";
  if (!rows.length) {
    list.append(emptySourcesCTA());
  } else {
    rows.forEach((s) => list.append(sourceRow(s, { compact: true })));
  }
  refreshVpn(rows);
  applyVpnUI();

  const feed = $("#dash-feed");
  feed.innerHTML = "";
  if (!runs.length) {
    feed.append(el("div", { className: "empty-row", textContent: "No runs yet." }));
  } else {
    runs.slice(0, 8).forEach((r) => feed.append(feedItem(r)));
  }

  renderSparkline(runs);
}
LOADERS.dashboard = loadDashboard;

// --- sources ---------------------------------------------------------------

let CONNECTOR_BY_TYPE = {};

async function loadSources() {
  const list = $("#sources-list");
  let rows = [];
  let conns = [];
  try {
    [rows, conns] = await Promise.all([api("/api/status"), api("/api/connectors")]);
  } catch (e) { toast(e.message, "err"); return; }
  CONNECTOR_BY_TYPE = Object.fromEntries(conns.map((c) => [c.type, c]));
  updateHealthChip(rows);
  updateNavSources(rows);
  $("#nav-source-count").textContent = rows.length || "";

  list.innerHTML = "";
  if (!rows.length) {
    list.append(emptySourcesCTA());
  } else {
    rows.forEach((s) => list.append(sourceRow(s)));
  }
  refreshVpn(rows);
  applyVpnUI();

  // Hint: connectors that are available but have no configured source yet.
  const hint = $("#sources-hint");
  hint.innerHTML = "";
  const have = new Set(rows.map((r) => r.type));
  const missing = conns.map((c) => c.type).filter((t) => !have.has(t));
  if (missing.length) {
    hint.append(document.createTextNode(`Available connectors with no source yet: ${missing.join(", ")}. `));
    const a = el("a", { href: "#", textContent: "Add a source →" });
    a.addEventListener("click", (e) => { e.preventDefault(); switchTab("add"); });
    hint.append(a);
  }
}

async function setSourceEnabled(name, enabled) {
  try {
    await api(`/api/sources/${encodeURIComponent(name)}`, { method: "PATCH", body: JSON.stringify({ enabled }) });
    toast(`${enabled ? "Enabled" : "Disabled"} ${name}.`, "ok");
    loadSources();
  } catch (e) { toast(e.message, "err"); }
}

async function removeSource(name) {
  try {
    await api(`/api/sources/${encodeURIComponent(name)}`, { method: "DELETE" });
    toast(`Removed ${name}.`, "ok");
    loadSources();
  } catch (e) { toast(e.message, "err"); }
}
LOADERS.sources = loadSources;
$("#refresh-sources").addEventListener("click", loadSources);
$("#backup-all").addEventListener("click", () => startBackup({ all: true }));

// --- history (activity) ------------------------------------------------------

async function loadHistory() {
  const tbody = $("#history-table tbody");
  tbody.innerHTML = "";
  const source = $("#history-source").value.trim();
  const limit = $("#history-limit").value || 25;
  const qs = new URLSearchParams({ limit });
  if (source) qs.set("source", source);
  try {
    const runs = await api("/api/history?" + qs);
    if (!runs.length) {
      tbody.append(el("tr", {}, el("td", { colSpan: 8, className: "muted", textContent: "No runs yet." })));
      return;
    }
    runs.forEach((r) => {
      tbody.append(el("tr", {},
        el("td", { className: "mono", textContent: fmtWhen(r.started_at) }),
        el("td", { className: "mono", textContent: r.source_name || "?" }),
        el("td", {}, badge(r.status)),
        el("td", { className: "mono", textContent: r.mode }),
        el("td", { className: "mono num", textContent: num(r.items_created ?? 0) }),
        el("td", { className: "mono num", textContent: num(r.items_updated ?? 0) }),
        el("td", { className: "mono num", textContent: num(r.items_deleted ?? 0) }),
        el("td", { className: "muted",
                   textContent: [r.error, ...(r.warnings || [])].filter(Boolean).join(" — ") || "—" }),
      ));
    });
  } catch (e) { toast(e.message, "err"); }
}
LOADERS.history = loadHistory;
$("#refresh-history").addEventListener("click", loadHistory);

// --- browse / library (paginated item listing + metrics + detail drawer) ----

const BROWSE_LIMIT = 50;
const BROWSE_GROUP_LIMIT = 12; // cards per source section in the grouped view
let browseOffset = 0;
const BROWSE_SOURCES = new Set(); // empty = all sources
let SOURCE_NAMES = [];            // all known sources, for the grouped view
let LIB_VIEW = localStorage.getItem("dbs-lib-view") || "cards";

function statTile(value, label) {
  return el("div", { className: "card tile" },
    el("div", { className: "label", textContent: label }),
    el("div", { className: "value", textContent: String(value) }));
}

async function loadBrowseChips() {
  const box = $("#browse-source-chips");
  let rows;
  try { rows = await api("/api/status"); } catch (_) { return; }
  SOURCE_NAMES = rows.map((r) => r.name);
  updateNavSources(rows);
  box.innerHTML = "";
  BROWSE_SOURCES.forEach((name) => {
    if (!rows.some((r) => r.name === name)) BROWSE_SOURCES.delete(name);
  });
  rows.forEach((s) => {
    const chip = el("button", {
      type: "button",
      className: "chip" + (BROWSE_SOURCES.has(s.name) ? " on" : ""),
      textContent: s.name,
    });
    chip.setAttribute("aria-pressed", BROWSE_SOURCES.has(s.name) ? "true" : "false");
    chip.addEventListener("click", () => {
      if (BROWSE_SOURCES.has(s.name)) BROWSE_SOURCES.delete(s.name);
      else BROWSE_SOURCES.add(s.name);
      chip.classList.toggle("on", BROWSE_SOURCES.has(s.name));
      chip.setAttribute("aria-pressed", BROWSE_SOURCES.has(s.name) ? "true" : "false");
      browseOffset = 0;
      loadBrowse();
    });
    box.append(chip);
  });
}

async function loadBrowseMetrics() {
  const box = $("#browse-metrics");
  box.innerHTML = "";
  let m;
  try { m = await api("/api/metrics"); } catch (e) { toast(e.message, "err"); return; }
  const totals = m.by_source_kind.reduce(
    (acc, r) => ({ total: acc.total + r.total, live: acc.live + r.live, deleted: acc.deleted + r.deleted }),
    { total: 0, live: 0, deleted: 0 },
  );
  $("#nav-item-count").textContent = totals.live ? num(totals.live) : "";
  box.append(el("div", { className: "metrics-strip" },
    statTile(num(totals.live), "live items"),
    statTile(num(totals.deleted), "deleted"),
    statTile(num(m.revision_count), "revisions"),
    statTile(num(m.media_count), "media files"),
    statTile(fmtBytes(m.media_bytes), "media stored"),
  ));
  if (m.by_source_kind.length) {
    const tbody = el("tbody");
    m.by_source_kind.forEach((r) => tbody.append(el("tr", {},
      el("td", { className: "mono", textContent: r.source }),
      el("td", {}, el("span", { className: "badge neutral", textContent: r.kind })),
      el("td", { className: "mono num", textContent: num(r.live) }),
      el("td", { className: "mono num", textContent: num(r.deleted) }),
    )));
    // Collapsed by default so the items themselves stay above the fold.
    box.append(el("details", { className: "metrics-details" },
      el("summary", { textContent: "Breakdown by source & kind" }),
      el("div", { className: "card table-wrap metrics-table-wrap" },
        el("table", {},
          el("thead", {}, el("tr", {},
            el("th", { textContent: "Source" }), el("th", { textContent: "Kind" }),
            el("th", { className: "num", textContent: "Live" }), el("th", { className: "num", textContent: "Deleted" }))),
          tbody,
        ))));
  }
}

function browseFilterValues() {
  return {
    sources: [...BROWSE_SOURCES],
    types: $("#browse-type").value.split(",").map((s) => s.trim()).filter(Boolean),
    q: $("#browse-q").value.trim(),
    since: $("#browse-since").value.trim(),
    until: $("#browse-until").value.trim(),
    deleted: $("#browse-deleted").classList.contains("on"),
  };
}

function browseParams({ source = null, limit = BROWSE_LIMIT, offset = browseOffset } = {}) {
  const f = browseFilterValues();
  const qs = new URLSearchParams();
  if (source) qs.append("source", source);
  else f.sources.forEach((v) => qs.append("source", v));
  f.types.forEach((v) => qs.append("type", v));
  if (f.q) qs.set("q", f.q);
  if (f.since) qs.set("since", f.since);
  if (f.until) qs.set("until", f.until);
  if (f.deleted) qs.set("include_deleted", "true");
  qs.set("limit", limit);
  qs.set("offset", offset);
  return qs;
}

// The first youtube tag is the list the video came from (watch-later, liked,
// playlist:<name>); other connectors' first tag is similarly the most useful.
function listTag(it) {
  const t = (it.tags || [])[0];
  return t && t !== it.item_kind ? t : null;
}

// Thumbnails are served from the server's local cache (/api/thumb) rather
// than hotlinked — reddit 403s cross-origin browser requests, and cached
// copies survive link rot. YouTube has no image media rows, but the server
// derives its thumbnail from the video id.
function thumbUrl(it) {
  const derivable = it.type === "youtube" && it.url && /[?&]v=[\w-]{11}/.test(it.url);
  return it.thumbnail || derivable ? `/api/thumb/${it.id}` : null;
}

function itemCard(it) {
  const card = el("div", { className: "item-card" + (it.deleted ? " deleted" : "") });
  const thumb = el("div", { className: "item-thumb" });
  const src = thumbUrl(it);
  if (src) {
    const img = el("img", { src, alt: "", loading: "lazy" });
    img.referrerPolicy = "no-referrer";
    img.addEventListener("error", () => { img.remove(); thumb.classList.add("empty"); });
    thumb.append(img);
  } else {
    thumb.classList.add("empty");
  }
  thumb.append(el("span", { className: "thumb-kind", textContent: it.item_kind }));
  card.append(thumb);
  const body = el("div", { className: "item-card-body" });
  body.append(el("div", { className: "item-title", textContent: it.title || "(untitled)" }));
  const meta = el("div", { className: "item-meta" });
  meta.append(el("span", { className: "mono", textContent: it.source }));
  const tag = listTag(it);
  if (tag) meta.append(el("span", { className: "badge neutral", textContent: tag }));
  if (it.created_at) meta.append(el("span", { className: "mono", textContent: fmtStamp(it.created_at).slice(0, 10) }));
  body.append(meta);
  card.append(body);
  card.addEventListener("click", () => openItemDrawer(it.id));
  return card;
}

function cardGrid(items) {
  const grid = el("div", { className: "item-grid" });
  items.forEach((it) => grid.append(itemCard(it)));
  return grid;
}

function setLibView(view) {
  LIB_VIEW = view;
  localStorage.setItem("dbs-lib-view", view);
  $$("#browse-view-toggle button").forEach((b) =>
    b.classList.toggle("on", b.dataset.view === view));
  loadBrowse();
}

async function loadBrowse() {
  $$("#browse-view-toggle button").forEach((b) =>
    b.classList.toggle("on", b.dataset.view === LIB_VIEW));
  const grouped = LIB_VIEW === "cards" && BROWSE_SOURCES.size === 0;
  $("#browse-cards").classList.toggle("hidden", LIB_VIEW !== "cards");
  $("#browse-table-wrap").classList.toggle("hidden", LIB_VIEW !== "table");
  $("#browse-pager").classList.toggle("hidden", grouped);
  if (grouped) return loadBrowseGrouped();
  if (LIB_VIEW === "cards") return loadBrowseCardsFlat();
  return loadBrowseTable();
}

// One card section per source, fetched concurrently.
async function loadBrowseGrouped() {
  const box = $("#browse-cards");
  box.innerHTML = "";
  if (!SOURCE_NAMES.length) await loadBrowseChips();
  const sections = await Promise.all(SOURCE_NAMES.map(async (name) => {
    try {
      const data = await api("/api/items?" + browseParams({ source: name, limit: BROWSE_GROUP_LIMIT, offset: 0 }));
      return { name, data };
    } catch (_) { return { name, data: null }; }
  }));
  let any = false;
  sections.forEach(({ name, data }) => {
    if (!data || !data.items.length) return;
    any = true;
    const head = el("div", { className: "lib-section-head" });
    head.append(el("h3", { textContent: name }));
    head.append(el("span", { className: "aux mono", textContent: `${num(data.total)} items` }));
    if (data.total > data.items.length) {
      const all = el("button", { className: "btn ghost small", textContent: "View all →" });
      all.addEventListener("click", () => openSourcePage(name));
      head.append(all);
    }
    box.append(el("section", { className: "lib-section" }, head, cardGrid(data.items)));
  });
  if (!any) box.append(el("div", { className: "empty-row", textContent: "No items match these filters." }));
}

// Flat card grid (a source filter is active) with the normal pager.
async function loadBrowseCardsFlat() {
  const box = $("#browse-cards");
  box.innerHTML = "";
  let data;
  try { data = await api("/api/items?" + browseParams()); }
  catch (e) { toast(e.message, "err"); return; }
  if (!data.items.length) {
    box.append(el("div", { className: "empty-row", textContent: "No items match these filters." }));
  } else {
    box.append(cardGrid(data.items));
  }
  updateBrowsePager(data);
}

async function loadBrowseTable() {
  const tbody = $("#browse-table tbody");
  tbody.innerHTML = "";
  let data;
  try { data = await api("/api/items?" + browseParams()); }
  catch (e) { toast(e.message, "err"); return; }
  if (!data.items.length) {
    tbody.append(el("tr", {}, el("td", { colSpan: 7, className: "muted", textContent: "No items match these filters." })));
  } else {
    data.items.forEach((it) => {
      const row = el("tr", { className: "rowlink" + (it.deleted ? " deleted" : "") },
        el("td", {}, el("span", { className: "title-cell", textContent: it.title || "(untitled)" })),
        el("td", { className: "mono", textContent: it.source }),
        el("td", {}, el("span", { className: "badge neutral", textContent: listTag(it) || it.item_kind })),
        el("td", { className: "mono", textContent: fmtStamp(it.created_at) }),
        el("td", { className: "mono", textContent: fmtStamp(it.updated_at) }),
        el("td", { className: "mono num", textContent: it.revision }),
        el("td", { className: "mono num", textContent: it.media_count || "" }),
      );
      row.addEventListener("click", () => openItemDrawer(it.id));
      tbody.append(row);
    });
  }
  updateBrowsePager(data);
}

function updateBrowsePager(data) {
  $("#browse-count").textContent = data.total
    ? `${data.offset + 1}–${Math.min(data.offset + data.items.length, data.total)} of ${num(data.total)}`
    : "0 results";
  $("#browse-prev").disabled = data.offset <= 0;
  $("#browse-next").disabled = data.offset + data.items.length >= data.total;
}
LOADERS.browse = async () => {
  await loadBrowseChips(); // grouped view needs the source list first
  loadBrowseMetrics();
  loadBrowse();
};
$$("#browse-view-toggle button").forEach((b) =>
  b.addEventListener("click", () => setLibView(b.dataset.view)));
$("#refresh-browse").addEventListener("click", () => { loadBrowseChips(); loadBrowseMetrics(); loadBrowse(); });
$("#browse-filters").addEventListener("submit", (e) => { e.preventDefault(); browseOffset = 0; loadBrowse(); });
$("#browse-deleted").addEventListener("click", (e) => {
  const chip = e.currentTarget;
  chip.classList.toggle("on");
  chip.setAttribute("aria-pressed", chip.classList.contains("on") ? "true" : "false");
  browseOffset = 0;
  loadBrowse();
});
$("#browse-prev").addEventListener("click", () => { browseOffset = Math.max(0, browseOffset - BROWSE_LIMIT); loadBrowse(); });
$("#browse-next").addEventListener("click", () => { browseOffset += BROWSE_LIMIT; loadBrowse(); });

// "Export this view" carries the Library filters into the Export form, so a
// filter only ever has to be defined once.
$("#browse-export").addEventListener("click", () => {
  const f = browseFilterValues();
  $("#export-source").value = f.sources.join(", ");
  $("#export-type").value = f.types.join(", ");
  $("#export-since").value = f.since;
  $("#export-until").value = f.until;
  $("#export-deleted").checked = f.deleted;
  switchTab("export");
});

// --- item detail drawer ------------------------------------------------------

function closeDrawer() {
  const drawer = $("#item-drawer");
  drawer.classList.remove("open");
  drawer.setAttribute("aria-hidden", "true");
}

async function openItemDrawer(id) {
  const drawer = $("#item-drawer");
  const body = $("#item-drawer-body");
  body.innerHTML = "Loading…";
  drawer.classList.add("open");
  drawer.setAttribute("aria-hidden", "false");
  let item;
  try { item = await api(`/api/items/${id}`); }
  catch (e) { body.textContent = e.message; return; }
  $("#item-drawer-title").textContent = item.title || item.external_id;
  body.innerHTML = "";

  body.append(el("div", { className: "row wrap" },
    el("span", { className: "badge neutral", textContent: item.item_kind }),
    item.deleted ? badge("failed", "deleted") : badge("success", "live"),
  ));

  const kv = el("dl", { className: "kv" });
  const pair = (k, v) => { if (v != null && v !== "") kv.append(el("dt", { textContent: k }), el("dd", { textContent: v })); };
  pair("Source", item.source);
  pair("External ID", item.external_id);
  pair("Created", fmtStamp(item.created_at));
  pair("Updated", fmtStamp(item.updated_at));
  pair("Revision", item.revision);
  body.append(kv);

  if (item.url) {
    body.append(el("div", {}, el("a", { href: item.url, target: "_blank", rel: "noopener", textContent: item.url })));
  }
  if (item.body) {
    // Plain text, not innerHTML: `body` (`Storage::row_to_item`) comes
    // straight from the external source (RSS/Reddit/etc.) with no
    // sanitization, so rendering it as live HTML would let a hostile
    // feed run script in this page's origin. Still a major readability
    // win over the old "only visible inside the raw JSON blob" state
    // (closes #284) - `white-space: pre-wrap` (.item-body) keeps its
    // line breaks without interpreting embedded markup.
    body.append(el("div", { className: "item-body", textContent: item.body }));
  }
  if (item.media && item.media.length) {
    const mediaBox = el("div", { className: "media-list" });
    item.media.forEach((m) => {
      const isImage = m.has_data && (m.mime || "").startsWith("image/");
      if (isImage) {
        mediaBox.append(el("img", { src: `/api/media/${m.id}`, alt: m.filename || "", className: "media-thumb" }));
      } else {
        const label = `${m.filename || m.kind} (${m.byte_size != null ? fmtBytes(m.byte_size) : "not stored"})`;
        mediaBox.append(m.has_data
          ? el("a", { href: `/api/media/${m.id}`, textContent: label })
          : el("span", { className: "tag", textContent: label }));
      }
    });
    body.append(mediaBox);
  }
  body.append(el("pre", { className: "log tall", textContent: JSON.stringify(item.raw, null, 2) }));
}
$("#item-drawer-close").addEventListener("click", closeDrawer);
document.addEventListener("keydown", (e) => { if (e.key === "Escape") closeDrawer(); });

// --- source pages (Library sub-pages, one per source) ------------------------
// Each configured source gets its own page — all of its metadata (status,
// config, per-kind counts, recent runs) plus a paginated card view of its
// items. Reached via the dynamic sub-links rendered under Library in the nav.

// `tag`: the list/category picked in the source page's filter panel
// (null = all items); `tags`: that source's tag counts, for the panel.
const SOURCE_PAGE = { name: null, offset: 0, tag: null, tags: [], expanded: new Set() };
const SRC_LIMIT = 50;

function updateNavSources(rows) {
  const box = $("#nav-lib-sub");
  box.innerHTML = "";
  const onSourceTab = !$("#tab-source").classList.contains("hidden");
  rows.forEach((s) => {
    const btn = el("button", {
      className: "nav-item sub" + (onSourceTab && SOURCE_PAGE.name === s.name ? " active" : ""),
      dataset: { tab: "source", source: s.name },
    });
    btn.append(el("span", { className: "sub-name", textContent: s.name }));
    if (s.live_items) btn.append(el("span", { className: "count", textContent: num(s.live_items) }));
    btn.addEventListener("click", () => openSourcePage(s.name));
    box.append(btn);
  });
}

function openSourcePage(name) {
  if (SOURCE_PAGE.name !== name) {
    SOURCE_PAGE.name = name;
    SOURCE_PAGE.offset = 0;
    SOURCE_PAGE.tag = null;
    SOURCE_PAGE.tags = [];
    SOURCE_PAGE.expanded = new Set();
    $("#src-q").value = "";
    $("#src-tag-q").value = "";
    const del = $("#src-deleted");
    del.classList.remove("on");
    del.setAttribute("aria-pressed", "false");
  }
  switchTab("source");
}

async function loadSourcePage() {
  const name = SOURCE_PAGE.name;
  if (!name) { switchTab("browse"); return; }
  let status, metrics, sources, runs;
  try {
    [status, metrics, sources, runs] = await Promise.all([
      api("/api/status?source=" + encodeURIComponent(name)),
      api("/api/metrics"),
      api("/api/sources"),
      api(`/api/history?source=${encodeURIComponent(name)}&limit=8`),
    ]);
  } catch (e) { toast(e.message, "err"); return; }
  const s = status[0] || {};
  const cfg = sources.find((r) => r.name === name) || {};

  $("#src-title").textContent = name;
  $("#src-desc").textContent = `${s.type || "?"} source` + (s.enabled ? "" : " · disabled");

  const run = $("#src-run");
  run.disabled = !s.enabled;
  if (s.enabled) delete run.dataset.srcDisabled; else run.dataset.srcDisabled = "1";
  if (s.requires_vpn) run.dataset.vpn = "1"; else delete run.dataset.vpn;
  refreshVpn([s]);

  const tiles = $("#src-tiles");
  tiles.innerHTML = "";
  tiles.append(
    tile("Live items", num(s.live_items ?? 0), s.deleted_items ? `${num(s.deleted_items)} deleted` : "", "flat"),
    tile("Runs", num(s.run_count ?? 0), s.last_mode ? `last mode: ${s.last_mode}` : "", "flat"),
    tile("Last run", s.last_run_at ? fmtWhen(s.last_run_at) : "never",
      s.last_run_status || "run a backup to get started",
      s.last_run_status === "success" ? "up" : s.last_run_status ? "warn" : "flat"),
  );

  const kv = $("#src-kv");
  kv.innerHTML = "";
  const pair = (k, v) => { if (v != null && v !== "") kv.append(el("dt", { textContent: k }), el("dd", { textContent: v })); };
  pair("Connector", s.type);
  pair("Enabled", s.enabled ? "yes" : "no");
  pair("Schedule", cfg.schedule);
  pair("VPN", s.requires_vpn ? "runs through the VPN tunnel" : null);
  pair("Total items", num(s.total_items ?? 0));
  pair("Deleted", num(s.deleted_items ?? 0));
  pair("Watermark", s.watermark);
  if (s.has_interrupted_runs) pair("Note", "has interrupted runs");

  // Per-kind breakdown for just this source.
  const kindsBox = $("#src-kinds");
  kindsBox.innerHTML = "";
  const kinds = metrics.by_source_kind.filter((r) => r.source === name);
  if (kinds.length) {
    const tbody = el("tbody");
    kinds.forEach((r) => tbody.append(el("tr", {},
      el("td", {}, el("span", { className: "badge neutral", textContent: r.kind })),
      el("td", { className: "mono num", textContent: num(r.live) }),
      el("td", { className: "mono num", textContent: num(r.deleted) }),
    )));
    kindsBox.append(el("div", { className: "card table-wrap" },
      el("table", {},
        el("thead", {}, el("tr", {},
          el("th", { textContent: "Kind" }),
          el("th", { className: "num", textContent: "Live" }),
          el("th", { className: "num", textContent: "Deleted" }))),
        tbody,
      )));
  }

  const feed = $("#src-feed");
  feed.innerHTML = "";
  if (!runs.length) feed.append(el("div", { className: "empty-row", textContent: "No runs yet." }));
  else runs.forEach((r) => feed.append(feedItem(r)));

  loadSourceTags();
  loadSourceItems();
}
LOADERS.source = loadSourcePage;

// --- source page: filter panel (lists / categories) ------------------------
// Connectors tag items with where they came from: a YouTube playlist
// ("playlist:Claude"), a subreddit, a Skool community, a Raindrop tag.
// Tags written "<kind>:<name>" are grouped under that kind (Playlists),
// listed first; plain tags go under "Tags".

const TAG_GROUP_PREVIEW = 12;   // entries shown per group before "Show all"
const TAG_SEARCH_LIMIT = 200;   // matches shown while searching

async function loadSourceTags() {
  const name = SOURCE_PAGE.name;
  let data;
  try { data = await api(`/api/sources/${encodeURIComponent(name)}/tags`); }
  catch (e) { toast(e.message, "err"); return; }
  if (SOURCE_PAGE.name !== name) return;  // the person moved on meanwhile
  SOURCE_PAGE.tags = data.tags || [];
  // A tag picked earlier that no longer exists would filter to nothing.
  if (SOURCE_PAGE.tag && !SOURCE_PAGE.tags.some((t) => t.tag === SOURCE_PAGE.tag)) {
    SOURCE_PAGE.tag = null;
  }
  $("#src-tag-panel").classList.toggle("hidden", !SOURCE_PAGE.tags.length);
  renderSourceTags();
}

// "playlist:Claude" -> { group: "playlist", label: "Claude" }.
function splitTag(tag) {
  const i = tag.indexOf(":");
  if (i > 0 && i < tag.length - 1 && !/\s/.test(tag.slice(0, i))) {
    return { group: tag.slice(0, i), label: tag.slice(i + 1) };
  }
  return { group: "", label: tag };
}

function groupTitle(group) {
  if (!group) return "Tags";
  const word = humanize(group);
  return word.endsWith("s") ? word : word + "s";
}

function groupTags(tags) {
  const groups = new Map();
  tags.forEach((t) => {
    const { group, label } = splitTag(t.tag);
    if (!groups.has(group)) groups.set(group, []);
    groups.get(group).push({ ...t, label });
  });
  // Named kinds (Playlists, ...) first, biggest first; plain tags last.
  return [...groups.entries()].sort(([a, ea], [b, eb]) => {
    if (!a !== !b) return a ? -1 : 1;
    return eb.length - ea.length;
  });
}

function tagButton(t) {
  const on = SOURCE_PAGE.tag === t.tag;
  const btn = el("button", {
    type: "button",
    className: "tag-row" + (on ? " on" : ""),
    title: t.tag,
  },
    el("span", { className: "tag-name", textContent: t.label }),
    el("span", { className: "tag-count mono", textContent: num(t.count) }),
  );
  btn.setAttribute("aria-pressed", on ? "true" : "false");
  btn.addEventListener("click", () => pickSourceTag(on ? null : t.tag));
  return btn;
}

function renderSourceTags() {
  const list = $("#src-tag-list");
  list.innerHTML = "";
  const all = el("button", { type: "button", className: "tag-row all" + (SOURCE_PAGE.tag ? "" : " on") },
    el("span", { className: "tag-name", textContent: "All items" }));
  all.addEventListener("click", () => pickSourceTag(null));
  list.append(all);

  const needle = $("#src-tag-q").value.trim().toLowerCase();
  if (needle) {
    const hits = SOURCE_PAGE.tags
      .filter((t) => t.tag.toLowerCase().includes(needle))
      .slice(0, TAG_SEARCH_LIMIT)
      .map((t) => ({ ...t, label: t.tag }));
    if (!hits.length) list.append(el("div", { className: "tag-empty muted", textContent: "No match." }));
    hits.forEach((t) => list.append(tagButton(t)));
    return;
  }

  groupTags(SOURCE_PAGE.tags).forEach(([group, entries]) => {
    const section = el("div", { className: "tag-group" });
    section.append(el("div", { className: "tag-group-title" },
      el("span", { textContent: groupTitle(group) }),
      el("span", { className: "mono muted", textContent: num(entries.length) })));
    const expanded = SOURCE_PAGE.expanded.has(group);
    const shown = expanded ? entries : entries.slice(0, TAG_GROUP_PREVIEW);
    // Keep the picked tag visible even when its group is collapsed.
    const picked = entries.find((t) => t.tag === SOURCE_PAGE.tag);
    if (picked && !shown.includes(picked)) shown.push(picked);
    shown.forEach((t) => section.append(tagButton(t)));
    if (entries.length > TAG_GROUP_PREVIEW) {
      const more = el("button", { type: "button", className: "btn ghost small tag-more",
        textContent: expanded ? "Show fewer" : `Show all ${num(entries.length)}` });
      more.addEventListener("click", () => {
        if (expanded) SOURCE_PAGE.expanded.delete(group); else SOURCE_PAGE.expanded.add(group);
        renderSourceTags();
      });
      section.append(more);
    }
    list.append(section);
  });
}

function pickSourceTag(tag) {
  SOURCE_PAGE.tag = tag;
  SOURCE_PAGE.offset = 0;
  renderSourceTags();
  loadSourceItems();
}

$("#src-tag-q").addEventListener("input", renderSourceTags);

function srcParams() {
  const qs = new URLSearchParams();
  qs.append("source", SOURCE_PAGE.name);
  const q = $("#src-q").value.trim();
  if (q) qs.set("q", q);
  if (SOURCE_PAGE.tag) qs.set("tag", SOURCE_PAGE.tag);
  if ($("#src-deleted").classList.contains("on")) qs.set("include_deleted", "true");
  qs.set("limit", SRC_LIMIT);
  qs.set("offset", SOURCE_PAGE.offset);
  return qs;
}

async function loadSourceItems() {
  const box = $("#src-cards");
  box.innerHTML = "";
  let data;
  try { data = await api("/api/items?" + srcParams()); }
  catch (e) { toast(e.message, "err"); return; }
  if (!data.items.length) {
    box.append(el("div", { className: "empty-row", textContent: "No items match these filters." }));
  } else {
    box.append(cardGrid(data.items));
  }
  $("#src-count").textContent = data.total
    ? `${data.offset + 1}–${Math.min(data.offset + data.items.length, data.total)} of ${num(data.total)}`
    : "0 results";
  $("#src-prev").disabled = data.offset <= 0;
  $("#src-next").disabled = data.offset + data.items.length >= data.total;
}

$("#src-refresh").addEventListener("click", loadSourcePage);
$("#src-run").addEventListener("click", () => startBackup({ source: SOURCE_PAGE.name }));
$("#src-filters").addEventListener("submit", (e) => { e.preventDefault(); SOURCE_PAGE.offset = 0; loadSourceItems(); });
$("#src-deleted").addEventListener("click", (e) => {
  const chip = e.currentTarget;
  chip.classList.toggle("on");
  chip.setAttribute("aria-pressed", chip.classList.contains("on") ? "true" : "false");
  SOURCE_PAGE.offset = 0;
  loadSourceItems();
});
$("#src-prev").addEventListener("click", () => { SOURCE_PAGE.offset = Math.max(0, SOURCE_PAGE.offset - SRC_LIMIT); loadSourceItems(); });
$("#src-next").addEventListener("click", () => { SOURCE_PAGE.offset += SRC_LIMIT; loadSourceItems(); });
$("#src-export").addEventListener("click", () => {
  $("#export-source").value = SOURCE_PAGE.name;
  switchTab("export");
});

// --- connectors ------------------------------------------------------------

async function loadConnectors() {
  const box = $("#connectors-list");
  box.innerHTML = "";
  try {
    const items = await api("/api/connectors");
    if (!items.length) {
      box.append(el("div", { className: "muted hint-line", textContent:
        "No connectors discovered. Connector binaries (dbs-connector-<type>) must be on PATH, or dbs.toml's [dbs] connectors_dir must point at the directory that holds them — see `dbs connectors list -v` for load failures." }));
      return;
    }
    items.forEach((c) => {
      const caps = el("div", { className: "caps" });
      Object.entries(c.capabilities).forEach(([k, v]) => {
        if (v === true) caps.append(el("span", { className: "pill", textContent: k.replace(/^supports_/, "") }));
      });

      const ready = el("span", { className: "pill " + (c.needs_install ? "st-partial" : "st-success"),
        textContent: c.needs_install ? "needs Python packages" : "nothing to install" });

      const actions = el("div", { className: "conn-actions" });
      const addBtn = el("button", { className: "btn small", textContent: "Add source" });
      addBtn.addEventListener("click", () => startAddSource(c.type));
      actions.append(addBtn);
      if (c.needs_install) {
        if (META.setup_enabled) {
          const install = el("button", { className: "btn small", textContent: "Install" });
          install.addEventListener("click", () => installConnector(c.type, install));
          actions.append(install);
        } else {
          actions.append(el("span", { className: "tag", textContent: "needs: " + c.install_requirements.join(", ") }));
        }
      }
      // per_source captures need a configured source -> use the Sources-row
      // button, not this connector-level one.
      if (c.auth_capture && !c.auth_capture.per_source && META.setup_enabled) {
        const cap = el("button", { className: "btn small", textContent: c.auth_capture.label });
        cap.title = "Opens a browser inside this page so you can log in; only the session cookies are saved";
        cap.addEventListener("click", () => captureConnector(c.type, cap));
        actions.append(cap);
        actions.append(importControl(`/api/connectors/${encodeURIComponent(c.type)}/import`));
      }
      if (c.docs_url) actions.append(el("a", { href: c.docs_url, target: "_blank", rel: "noopener", textContent: "docs ↗" }));

      const card = el("div", { className: "connector" },
        el("div", { className: "row wrap", style: "gap:0.5rem;align-items:baseline;" },
          el("h3", { textContent: `${c.display_name} (${c.type})` }), ready),
        el("div", { className: "muted", textContent: c.description || "" }),
        el("div", { className: "tag", textContent: `${c.is_builtin ? "built-in" : c.dist_name} · secrets: ${c.secret_keys.join(", ") || "none"} · kinds: ${c.item_kinds.map((k) => k.name).join(", ")}` }),
        c.setup_hint ? el("div", { className: "hint", textContent: c.setup_hint }) : document.createTextNode(""),
        caps,
        actions,
      );
      if (c.type === "youtube") {
        card.append(el("div", { className: "tag", style: "margin-top:0.4rem;",
          textContent: "Tip: instead of a cookies file you can set cookies_from_browser (e.g. chrome) in the source config to read your logged-in browser's cookies." }));
      }
      box.append(card);
    });
  } catch (e) { toast(e.message, "err"); }
}
LOADERS.connectors = loadConnectors;
$("#refresh-connectors").addEventListener("click", loadConnectors);
$("#setup-log-hide").addEventListener("click", () => $("#setup-log-card").classList.add("hidden"));

// --- setup actions (install / login) ---------------------------------------

let setupES = null;

async function installConnector(type, btn) {
  if (btn) btn.disabled = true;
  try {
    const job = await api(`/api/connectors/${encodeURIComponent(type)}/install`, { method: "POST" });
    streamSetup(job.id, `Installing ${type}…`);
  } catch (e) { toast(e.message, "err"); if (btn) btn.disabled = false; }
}

async function captureConnector(type, btn) {
  if (btn) btn.disabled = true;
  try {
    const job = await api(`/api/connectors/${encodeURIComponent(type)}/capture?remote=true`, { method: "POST" });
    streamSetup(job.id, `${type}: login capture`);
    openCaptureView();
  } catch (e) { toast(e.message, "err"); if (btn) btn.disabled = false; }
}

async function sourceCapture(name, label, btn) {
  if (btn) btn.disabled = true;
  try {
    const job = await api(`/api/sources/${encodeURIComponent(name)}/capture?remote=true`, { method: "POST" });
    streamSetup(job.id, `${label}`);
    openCaptureView();
  } catch (e) { toast(e.message, "err"); if (btn) btn.disabled = false; }
}

// --- in-app login capture ---------------------------------------------------
// The server runs the login browser headless and streams JPEG frames; clicks,
// keys, scroll and paste go back as small JSON commands (sent in order).

let captureView = null; // { since, pending, sending, seen }

// Commands queue while a request is in flight and go out together in the
// next one, so a burst of typing or scrolling costs one round trip. Order is
// kept: if a request fails, nothing queued behind it is sent (it could
// overtake the failed commands), and nothing is ever resent automatically,
// because a failure other than an explicit refusal may have been delivered.
function sendCapture(cmd) {
  const view = captureView;
  if (!view) return;
  view.pending.push(cmd);
  if (!view.sending) flushCapture(view);
}

async function flushCapture(view) {
  view.sending = true;
  while (view.pending.length && captureView === view) {
    const batch = view.pending.splice(0, 64);
    try {
      await api("/api/capture/input", { method: "POST", body: JSON.stringify(batch) });
    } catch (e) {
      const dropped = view.pending.splice(0);
      if (captureView === view) reportCaptureFailure(batch, dropped, e);
      break;
    }
  }
  view.sending = false;
}

// Save/Cancel stay disabled once sent (so they cannot be sent twice); a
// failure makes them usable again and says what to do. 429 is an explicit
// "not delivered" (the browser is still starting); anything else is unknown.
// `dropped` are commands that were queued behind the failed `batch` and so
// were never sent; a Save/Cancel among them must be pressable again too.
function reportCaptureFailure(batch, dropped, e) {
  const isTerminal = (c) => c.t === "done" || c.t === "cancel";
  const terminal = batch.some(isTerminal);
  const unsent = dropped.some(isTerminal);
  if (terminal || unsent) setCaptureButtons(false);
  const refused = e && e.status === 429;
  if (!terminal && unsent) {
    toast("Save/Cancel was waiting behind input that failed, so it was not sent. Try again.", "err");
    return;
  }
  toast(
    terminal
      ? refused
        ? "The sign-in browser is still starting, so that was not sent. Try again in a moment."
        : "Could not confirm that reached the sign-in browser. Check the view, then try again."
      : refused
        ? "The sign-in browser is still starting; that input was not sent."
        : "Some input may not have reached the sign-in browser.",
    "err");
}

function setCaptureButtons(disabled) {
  $("#capture-save").disabled = disabled;
  $("#capture-cancel").disabled = disabled;
}

function sendTerminal(t) {
  if (!captureView) return;
  setCaptureButtons(true);
  sendCapture({ t });
}

function closeCaptureView() {
  if (!captureView) return;
  captureView = null;
  $("#capture-view").classList.add("hidden");
  $("#capture-frame").removeAttribute("src");
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Long-polls for frames: the server answers as soon as a new one exists, so
// there is no fixed polling delay (and no polling at all while the page is
// idle). While no browser runs yet, it backs off to a short sleep.
async function pollCaptureView(view) {
  while (captureView === view) {
    let pause = 0;
    try {
      const r = await api(`/api/capture/view?since=${view.since}&wait=20`);
      if (captureView !== view) return;
      view.seen = view.seen || r.active;
      if (!r.active) {
        pause = 250;
        // The view also goes inactive while Chromium installs and retries,
        // so only a finished job closes the panel (a reload has no stream).
        if (view.seen) {
          const job = await api("/api/backup/current").catch(() => null);
          if (captureView === view && (!job || job.status !== "running")) return closeCaptureView();
        }
      } else if (r.jpeg) {
        view.since = r.seq;
        $("#capture-frame").src = "data:image/jpeg;base64," + r.jpeg;
      }
    } catch (_) { pause = 1000; /* transient; retry */ }
    if (pause) await sleep(pause);
  }
}

function openCaptureView() {
  closeCaptureView();
  const view = (captureView = { since: 0, pending: [], sending: false, seen: false });
  $("#capture-view").classList.remove("hidden");
  setCaptureButtons(false);
  pollCaptureView(view);
}

(function wireCaptureView() {
  const img = $("#capture-frame");
  // Frame pixels -> the 1024x720 browser viewport.
  const at = (e) => {
    const r = img.getBoundingClientRect();
    return { x: Math.round((e.clientX - r.left) * (img.naturalWidth / r.width)),
             y: Math.round((e.clientY - r.top) * (img.naturalHeight / r.height)) };
  };
  img.addEventListener("pointerdown", (e) => { img.focus(); sendCapture({ t: "down", ...at(e) }); });
  img.addEventListener("pointerup", (e) => sendCapture({ t: "up", ...at(e) }));
  img.addEventListener("wheel", (e) => {
    e.preventDefault();
    sendCapture({ t: "wheel", ...at(e), dy: Math.max(-2000, Math.min(2000, Math.round(e.deltaY))) });
  }, { passive: false });
  img.addEventListener("keydown", (e) => {
    if (e.metaKey || (e.ctrlKey && e.key.toLowerCase() === "v")) return; // paste has its own event
    e.preventDefault();
    if (e.key.length === 1 && !e.ctrlKey && !e.altKey) return sendCapture({ t: "text", text: e.key });
    if (!/^[A-Za-z0-9]+$/.test(e.key)) return;
    const mods = [e.ctrlKey && "Control", e.altKey && "Alt", e.shiftKey && e.key.length > 1 && "Shift"].filter(Boolean);
    sendCapture({ t: "key", key: [...mods, e.key.length === 1 ? e.key.toLowerCase() : e.key].join("+") });
  });
  img.addEventListener("paste", (e) => {
    e.preventDefault();
    const text = (e.clipboardData.getData("text") || "").slice(0, 512);
    if (text) sendCapture({ t: "text", text });
  });
  $("#capture-save").addEventListener("click", () => sendTerminal("done"));
  $("#capture-cancel").addEventListener("click", () => sendTerminal("cancel"));
  // A reload mid-sign-in: pick the running capture back up.
  api("/api/capture/view").then((r) => { if (r.active && !captureView) openCaptureView(); }).catch(() => {});
})();

// Counterpart to live capture for headless servers: `dbs capture <name>` on a
// machine with a display produces this file; upload it here instead.
async function apiUpload(path, file) {
  const headers = {};
  const t = localStorage.getItem(TOKEN_KEY);
  if (t) headers["Authorization"] = "Bearer " + t;
  const body = new FormData();
  body.append("file", file);
  const res = await fetch(path, { method: "POST", headers, body });
  if (!res.ok) {
    let detail = res.statusText;
    try { detail = (await res.json()).detail || detail; } catch (_) {}
    throw new Error(detail);
  }
  return res.status === 204 ? null : res.json();
}

async function importCapture(url, fileInput) {
  const file = fileInput.files && fileInput.files[0];
  if (!file) return;
  try {
    const res = await apiUpload(url, file);
    toast(res.note || "Import complete.", "ok");
    loadConnectors();
    loadSecrets();
  } catch (e) {
    toast(e.message, "err");
  } finally {
    fileInput.value = "";
  }
}

// A small "Import…" button + hidden file input, for uploading a `dbs capture`
// artifact captured on a machine with a display into this (possibly headless)
// server.
function importControl(url) {
  const input = el("input", { type: "file", className: "hidden" });
  input.addEventListener("change", () => importCapture(url, input));
  const btn = el("button", { className: "btn small", textContent: "Import…" });
  btn.title = "Import a session captured elsewhere with `dbs capture` (for headless servers)";
  btn.addEventListener("click", () => input.click());
  return el("span", {}, btn, input);
}

function streamSetup(jobId, title) {
  if (setupES) { setupES.close(); setupES = null; }
  const card = $("#setup-log-card");
  const log = $("#setup-log");
  $("#setup-log-title").textContent = title;
  log.textContent = "";
  card.classList.remove("hidden");
  setupES = new EventSource(`/api/setup/${jobId}/stream`);
  setupES.onmessage = (m) => {
    const { line } = JSON.parse(m.data);
    log.textContent += line + "\n";
    log.scrollTop = log.scrollHeight;
  };
  setupES.addEventListener("end", (m) => {
    closeCaptureView();
    if (setupES) { setupES.close(); setupES = null; }
    const snap = JSON.parse(m.data);
    const ok = snap.status === "done";
    // An install from the Connectors page doesn't create a source; say so,
    // since "Done" alone reads like setup is finished.
    const fromConnectors = !$("#tab-connectors").classList.contains("hidden") && title.startsWith("Installing");
    const isLogin = /login/i.test(title);
    const doneMsg = isLogin ? "Login saved. Backups can use it now."
      : fromConnectors ? "Installed. Next: add a source that uses it." : "Setup finished.";
    toast(ok ? doneMsg : `Setup failed: ${snap.error || "error"}`, ok ? "ok" : "err");
    loadConnectors();
    loadSecrets();
    refreshAddFormAfterSetup();
  });
  setupES.onerror = () => { /* 'end' handles teardown */ };
}

// An install or login just finished: if the Add-source form is open,
// re-read that connector so "needs install" / "saved" reflect reality,
// keeping whatever the user already typed.
async function refreshAddFormAfterSetup() {
  if ($("#tab-add").classList.contains("hidden") || $("#add-form").classList.contains("hidden")) return;
  const type = $("#add-type").value;
  try {
    const [items, secrets] = await Promise.all([api("/api/connectors"), api("/api/secrets")]);
    items.forEach((c) => { CONNECTORS[c.type] = c; });
    SAVED_SECRETS = new Set(secrets.saved || []);
  } catch (e) { toast(e.message, "err"); return; }
  const c = CONNECTORS[type];
  if (!c) return;
  renderInstallArea(c);
  renderCaptureArea(c);
}

// --- secrets / API keys ----------------------------------------------------

async function saveSecret(name, value, statusEl) {
  if (!value) { toast("Enter a value first.", "err"); return; }
  try {
    const r = await api("/api/secrets", { method: "POST", body: JSON.stringify({ name, value }) });
    toast(`Saved ${name}.`, "ok");
    if (r.shadowed_by_process_env) toast(`Note: ${name} is also set in the process environment, which overrides .env.`, "");
    loadSecrets();
  } catch (e) {
    if (statusEl) { statusEl.textContent = e.message; statusEl.className = "result st-failed"; }
    else toast(e.message, "err");
  }
}

async function clearSecret(name) {
  try {
    await api(`/api/secrets/${encodeURIComponent(name)}`, { method: "DELETE" });
    toast(`Cleared ${name}.`, "ok");
    loadSecrets();
  } catch (e) { toast(e.message, "err"); }
}

// Session-style keys (a cookies.txt or a captured profile) are not typed in:
// they are captured in the user's own browser and imported. The card shows
// how, an Import button, and whether a usable session is stored (never its
// contents).
const SESSION_HELP = {
  cookies: [
    "Easiest: click Sign in here and log in to the site in the browser shown on this page. Or, to use your own browser:",
    "Log in to the site in your normal desktop browser.",
    "Export its cookies as a Netscape cookies.txt with a browser extension (e.g. \"Get cookies.txt LOCALLY\"), for that site only.",
    "Click Import and choose the file. It is stored owner-only on the server.",
  ],
  session: [
    "Easiest: click Sign in here and log in to the site in the browser shown on this page. Or, to use your own computer:",
    "Run  dbs capture <source-name>  on a computer with a screen and log in when the browser opens.",
    "It writes a .zip of the login session.",
    "Click Import and choose that .zip. It is stored owner-only on the server.",
  ],
};
// No prebuilt binaries are published yet, so the link goes to the install docs.
const CLI_DOCS = "https://github.com/baileyrd/rusty_dbs#install-the-dbs-cli";
const cliLink = () => el("a", { href: CLI_DOCS, target: "_blank", rel: "noopener noreferrer", textContent: "Get the dbs CLI" });
const SESSION_BADGE = {
  ok: ["success", "valid"], unset: ["failed", "not set"], missing: ["failed", "file missing"],
  invalid: ["failed", "invalid"], expired: ["failed", "expired"],
};

function sessionCard(s) {
  const [cls, label] = SESSION_BADGE[s.session.state] || ["failed", s.session.state];
  const steps = el("ol", { className: "muted hint-line" },
    ...(SESSION_HELP[s.session.kind] || [])
      // The Sign in here hints only make sense when the button is shown.
      .filter((t) => s.capture_source || !t.startsWith("Easiest:"))
      .map((t) => el("li", { textContent: t },
        ...(t.includes("dbs capture") ? [" (", cliLink(), ")"] : []))));
  const row = el("div", { className: "row wrap", style: "gap:0.5rem;" },
    el("strong", { className: "mono", textContent: s.name }), badge(cls, label));
  if (s.capture_source) {
    const signIn = el("button", { className: "btn small", textContent: "Sign in here" });
    signIn.title = "Opens a browser inside this page on the server; only the session cookies are saved";
    signIn.addEventListener("click", () => sourceCapture(s.capture_source, `${s.name} login`, signIn));
    row.append(signIn);
  }
  if (META.setup_enabled) row.append(importControl(`/api/secrets/${encodeURIComponent(s.name)}/import`));
  if (s.in_env_file) {
    const clear = el("button", { className: "btn small", textContent: "Clear" });
    clear.addEventListener("click", () => clearSecret(s.name));
    row.append(clear);
  }
  const children = [row, el("div", { className: "tag", textContent: s.session.detail + " · used by: " + (s.sources.join(", ") || "—") })];
  if (META.setup_enabled) children.push(steps);
  else children.push(el("div", { className: "muted hint-line", textContent: "Importing is off. Restart the server with  dbs serve --allow-setup" }));
  return el("div", { className: "connector" }, ...children);
}

async function loadSecrets() {
  const box = $("#secrets-list");
  box.innerHTML = "";
  try {
    const data = await api("/api/secrets");
    $("#secrets-envpath").textContent = data.env_file;

    if (data.unresolved_source_types && data.unresolved_source_types.length) {
      box.append(el("div", { className: "tag st-partial", textContent:
        `Can't tell which keys ${data.unresolved_source_types.join(", ")} need — no matching connector is discovered ` +
        "(check PATH / dbs.toml's connectors_dir, and see the Connectors tab)." }));
    }
    if (!data.secrets.length && !(data.unresolved_source_types && data.unresolved_source_types.length)) {
      box.append(el("div", { className: "muted hint-line", textContent: "None of your configured sources require an API key." }));
    }
    data.secrets.forEach((s) => {
      if (s.session) { box.append(sessionCard(s)); return; }
      const status = s.set
        ? badge("success", s.in_env_file ? "set" : "set (process env)")
        : badge("failed", "not set");
      const input = el("input", { type: "password", placeholder: s.set ? "replace…" : "value", autocomplete: "new-password" });
      const result = el("span", { className: "result" });
      const save = el("button", { className: "btn primary small", textContent: "Save" });
      save.addEventListener("click", () => saveSecret(s.name, input.value, result));
      const row = el("div", { className: "row wrap", style: "gap:0.5rem;" },
        el("strong", { className: "mono", textContent: s.name }), status, input, save);
      if (s.in_env_file) {
        const clear = el("button", { className: "btn small", textContent: "Clear" });
        clear.addEventListener("click", () => clearSecret(s.name));
        row.append(clear);
      }
      const used = el("div", { className: "tag", textContent: "used by: " + (s.sources.join(", ") || "—") });
      const warn = s.in_process_env
        ? el("div", { className: "tag st-partial", textContent: "also set in the process environment (overrides .env at runtime)" })
        : document.createTextNode("");
      box.append(el("div", { className: "connector" }, row, used, warn, result));
    });

    // "Set another key": allowed names not already listed above.
    const listed = new Set(data.secrets.map((s) => s.name));
    const sel = $("#secret-other-name");
    sel.innerHTML = "";
    const others = data.allowed.filter((n) => !listed.has(n));
    if (!others.length) {
      sel.append(el("option", { value: "", textContent: "(no other keys)" }));
      $("#secret-other-form").querySelector("button").disabled = true;
    } else {
      $("#secret-other-form").querySelector("button").disabled = false;
      others.forEach((n) => sel.append(el("option", { value: n, textContent: n })));
    }
  } catch (e) { toast(e.message, "err"); }
}
LOADERS.secrets = loadSecrets;
$("#refresh-secrets").addEventListener("click", loadSecrets);
$("#secret-other-form").addEventListener("submit", (e) => {
  e.preventDefault();
  const name = $("#secret-other-name").value;
  if (!name) return;
  saveSecret(name, $("#secret-other-value").value);
  $("#secret-other-value").value = "";
});

// --- add source ------------------------------------------------------------
//
// One guided flow for everything a new source needs, so setup never means
// visiting Connectors, API keys and Sources separately:
//   1. pick a service from a grid (no internal type codes);
//   2. one form: install deps if missing, paste the API key (saved to .env),
//      log in if the service needs it, then the required options — the
//      rest folds under "More options";
//   3. a done panel with the obvious next step (log in, or back up now).

let CONNECTOR_SCHEMAS = {};
let CONNECTORS = {};           // full connector objects by type
let SAVED_SECRETS = new Set(); // secret keys that already have a value
let EXISTING_SOURCES = [];     // configured sources: [{name, type}]
let pendingAddType = null;     // a connector type to preselect on next load

async function loadAddForm() {
  try {
    const [items, secrets, status] = await Promise.all([
      api("/api/connectors"), api("/api/secrets"), api("/api/status"),
    ]);
    CONNECTOR_SCHEMAS = {};
    CONNECTORS = {};
    items.forEach((c) => {
      CONNECTOR_SCHEMAS[c.type] = c.config_schema || {};
      CONNECTORS[c.type] = c;
    });
    SAVED_SECRETS = new Set(secrets.saved || []);
    EXISTING_SOURCES = status.map((s) => ({ name: s.name, type: s.type }));
  } catch (e) { toast(e.message, "err"); return; }
  const type = pendingAddType;
  pendingAddType = null;
  if (type && CONNECTORS[type]) pickService(type);
  else showServicePicker();
}
LOADERS.add = loadAddForm;

function showAddStep(step) {
  $("#add-pick").classList.toggle("hidden", step !== "pick");
  $("#add-form").classList.toggle("hidden", step !== "form");
  $("#add-done").classList.toggle("hidden", step !== "done");
}

function showServicePicker() {
  showAddStep("pick");
  $("#add-desc").textContent = "Choose what to back up";
  const grid = $("#add-pick");
  grid.innerHTML = "";
  const all = Object.values(CONNECTORS).sort((a, b) => a.display_name.localeCompare(b.display_name));
  if (!all.length) {
    grid.append(el("div", { className: "muted hint-line", textContent:
      "No connectors found. Build them with `cargo build --workspace`, or point dbs.toml's [dbs] connectors_dir at the folder that holds the dbs-connector-* programs." }));
    return;
  }
  all.forEach((c) => {
    const card = el("button", { type: "button", className: "service-card" },
      el("span", { className: "service-name", textContent: c.display_name }),
      el("span", { className: "service-blurb", textContent: c.description || "" }));
    if (EXISTING_SOURCES.some((s) => s.type === c.type)) {
      card.append(el("span", { className: "pill st-success", textContent: "added" }));
    }
    card.addEventListener("click", () => pickService(c.type));
    grid.append(card);
  });
}

function defaultSourceName(type) {
  const taken = new Set(EXISTING_SOURCES.map((s) => s.name));
  if (!taken.has(type)) return type;
  for (let i = 2; ; i++) if (!taken.has(`${type}-${i}`)) return `${type}-${i}`;
}

function pickService(type) {
  const c = CONNECTORS[type];
  showAddStep("form");
  $("#add-desc").textContent = "Fill in what it needs, then add it";
  $("#add-type").value = type;
  $("#add-title").textContent = c.display_name;
  $("#add-blurb").textContent = c.description || "";
  $("#add-name").value = defaultSourceName(type);
  $("#add-result").textContent = "";
  $("#add-options").value = "";
  $("#add-more").open = false;
  renderInstallArea(c);
  renderSecretFields(c);
  renderCaptureArea(c);
  renderSchemaFields(type);
}
$("#add-change").addEventListener("click", showServicePicker);

// Jump to Add source with a connector already chosen.
function startAddSource(type) {
  pendingAddType = type;
  switchTab("add");  // triggers loadAddForm(), which honors pendingAddType
}

// Missing dependencies: offer Install right here instead of on Connectors.
function renderInstallArea(c) {
  const box = $("#add-install");
  box.innerHTML = "";
  if (!c.needs_install) return;
  // The server knows what a connector needs, not whether it's already
  // installed, so say so rather than claim it's missing.
  const wrap = el("div", { className: "notice" },
    el("strong", { textContent: `${c.display_name} needs a one-time install` }),
    el("div", { className: "muted", textContent:
      `Python packages: ${c.install_requirements.map(pkgName).join(", ")}. Already installed them before? Skip this.` }));
  if (META.setup_enabled) {
    const btn = el("button", { type: "button", className: "btn small", textContent: "Install" });
    btn.addEventListener("click", () => installConnector(c.type, btn));
    wrap.append(btn);
  } else {
    wrap.append(el("div", { className: "tag",
      textContent: "Installing from the browser is off. Restart with  dbs serve --allow-setup  to enable it." }));
  }
  box.append(wrap);
}

// One field per secret the connector declares. The handshake doesn't say
// which keys are optional, so infer it from the connector's shape:
//  * a login-capture connector's other keys are extras (e.g. Skool's
//    cookies for embedded YouTube videos) -> folded under More options;
//  * a key named *_FILE / *_DIR is a path, not something to paste;
//  * a connector with a single typed key needs it (Raindrop, Pinboard...).
// The key the login capture fills in is handled by the capture area.
function renderSecretFields(c) {
  const box = $("#add-secrets");
  const extras = $("#add-secrets-optional");
  box.innerHTML = "";
  extras.innerHTML = "";
  const captured = c.auth_capture && c.auth_capture.secret_key;
  const keys = c.secret_keys.filter((k) => k !== captured);
  const optional = Boolean(captured);
  keys.forEach((key) => {
    const saved = SAVED_SECRETS.has(key);
    const isPath = /_(FILE|DIR)$/.test(key);
    const input = el("input", {
      type: isPath ? "text" : "password", autocomplete: "new-password",
      placeholder: saved ? "Already saved — leave blank to keep it" : (isPath ? "Full path" : "Paste your key"),
      dataset: { secret: key },
    });
    if (!saved && !optional && keys.length === 1) input.required = true;
    const name = keys.length === 1 && !isPath && !optional ? "API key" : humanize(key);
    const label = el("label", {},
      el("span", { className: "label-row" },
        document.createTextNode(name + (optional ? " (optional)" : "")),
        saved ? el("span", { className: "pill st-success", textContent: "saved" }) : document.createTextNode("")),
      input,
      el("span", { className: "tag", textContent: `Saved to .env as ${key}, never in the config file.` }));
    if (c.docs_url && !isPath) {
      label.append(el("a", { href: c.docs_url, target: "_blank", rel: "noopener", className: "tag", textContent: "Where do I get this? ↗" }));
    }
    (optional ? extras : box).append(label);
  });
}

// Login-based services. Connector-wide logins can be captured right away;
// per-source ones need the source to exist first, so the done panel
// offers that button instead.
function renderCaptureArea(c) {
  const box = $("#add-capture");
  box.innerHTML = "";
  if (c.setup_hint) box.append(el("div", { className: "hint", textContent: c.setup_hint }));
  if (!c.auth_capture) return;
  const ac = c.auth_capture;
  const saved = SAVED_SECRETS.has(ac.secret_key);
  const wrap = el("div", { className: "capture-box" });
  if (ac.per_source) {
    wrap.append(el("div", { className: "muted", textContent:
      `This service needs you to log in. After you add the source, a “${ac.label}” button opens a browser so you can sign in once.` }));
    box.append(wrap);
    return;
  }
  wrap.append(el("div", { className: "muted", textContent: saved
    ? "Login already captured. Capture again only if backups start failing with an auth error."
    : "This service needs you to log in once: a browser opens on this machine, you sign in, and the session is saved." }));
  if (META.setup_enabled) {
    const btn = el("button", { type: "button", className: "btn small" + (saved ? "" : " primary"), textContent: `${ac.label} (opens a browser)` });
    btn.addEventListener("click", () => captureConnector(c.type, btn));
    wrap.append(btn);
    wrap.append(importControl(`/api/connectors/${encodeURIComponent(c.type)}/import`));
    wrap.append(el("div", { className: "hint",
      textContent: "Prefer your own browser? Run `dbs capture " + c.type + "` on your desktop, then Import the file it produces. " }, cliLink()));
  } else {
    wrap.append(el("div", { className: "tag st-partial",
      textContent: "Login capture is off. Restart the server with  dbs serve --allow-setup" }));
  }
  box.append(wrap);
}

// "yt-dlp[default]>=2026.1" -> "yt-dlp": the name is what a person needs.
const pkgName = (req) => req.replace(/[\[<>=!~;].*$/, "").trim();

// "collection_id" -> "Collection id"; "RAINDROP_TOKEN" -> "Raindrop token".
function humanize(key) {
  const s = key.replace(/_/g, " ").toLowerCase();
  return s.charAt(0).toUpperCase() + s.slice(1);
}

// Required options up front; everything optional (with defaults) folds
// under "More options" so the first screen stays short.
function renderSchemaFields(type) {
  const req = $("#add-schema");
  const opt = $("#add-schema-optional");
  req.innerHTML = "";
  opt.innerHTML = "";
  const schema = CONNECTOR_SCHEMAS[type] || {};
  const props = schema.properties || {};
  const required = new Set(schema.required || []);
  Object.entries(props).forEach(([key, spec]) => {
    const box = required.has(key) ? req : opt;
    const kind = Array.isArray(spec.type) ? spec.type[0] : spec.type;
    const labelTxt = humanize(key) + (required.has(key) ? " *" : "");
    const help = spec.description ? el("span", { className: "tag", textContent: spec.description }) : document.createTextNode("");
    if (kind === "boolean") {
      const input = el("input", { type: "checkbox", dataset: { key, kind: "boolean" } });
      if (spec.default === true) input.checked = true;
      box.append(el("label", { className: "check" }, input, document.createTextNode(" " + labelTxt), help));
      return;
    }
    let input;
    if (kind === "integer" || kind === "number") {
      input = el("input", { type: "number", dataset: { key, kind } });
      if (spec.default != null) input.value = spec.default;
    } else if (kind === "array") {
      // Left blank so the connector's own default applies; the default
      // is shown as the placeholder.
      input = el("input", { type: "text", placeholder: "comma, separated", dataset: { key, kind: "array" } });
      if (Array.isArray(spec.default)) input.placeholder = spec.default.join(", ");
    } else {
      input = el("input", { type: "text", dataset: { key, kind: "string" } });
      if (spec.default != null) input.value = spec.default;
    }
    if (required.has(key)) input.required = true;
    box.append(el("label", {}, document.createTextNode(labelTxt), input, help));
  });
}

function collectOptions() {
  const options = {};
  $$("#add-form [data-key]").forEach((input) => {
    const { key, kind } = input.dataset;
    if (kind === "boolean") { options[key] = input.checked; return; }
    const v = input.value.trim();
    if (v === "") return; // let the connector default apply
    if (kind === "integer") options[key] = parseInt(v, 10);
    else if (kind === "number") options[key] = parseFloat(v);
    else if (kind === "array") options[key] = v.split(",").map((s) => s.trim()).filter(Boolean);
    else options[key] = v;
  });
  const advanced = $("#add-options").value.trim();
  if (advanced) {
    let parsed;
    try { parsed = JSON.parse(advanced); }
    catch (e) { throw new Error("Extra options is not valid JSON: " + e.message); }
    Object.assign(options, parsed); // explicit JSON wins
  }
  return options;
}

$("#add-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const result = $("#add-result");
  const submit = $("#add-submit");
  result.textContent = "";
  submit.disabled = true;
  try {
    const body = JSON.stringify({
      name: $("#add-name").value.trim(),
      type: $("#add-type").value,
      options: collectOptions(),
      store_media: $("#add-store-media").checked,
      max_media_mb: parseInt($("#add-max-media").value || "0", 10),
      requires_vpn: $("#add-requires-vpn").checked,
    });
    // Save keys first: a source whose key failed to save would just fail
    // its first backup with the same "secret not set" error as before.
    for (const input of $$("#add-secrets [data-secret]")) {
      const value = input.value.trim();
      if (!value) continue;
      await api("/api/secrets", { method: "POST", body: JSON.stringify({ name: input.dataset.secret, value }) });
      SAVED_SECRETS.add(input.dataset.secret);
      input.value = "";
    }
    const sc = await api("/api/sources", { method: "POST", body });
    EXISTING_SOURCES.push({ name: sc.name, type: sc.type });
    showAddDone(sc);
  } catch (err) {
    result.textContent = err.message;
    result.className = "result st-failed";
  } finally {
    submit.disabled = false;
  }
});

function showAddDone(sc) {
  const c = CONNECTORS[sc.type] || {};
  const ac = c.auth_capture;
  const needsLogin = Boolean(ac && ac.per_source && META.setup_enabled);
  const box = $("#add-done");
  box.innerHTML = "";
  showAddStep("done");
  $("#add-desc").textContent = "";
  box.append(el("h3", { className: "add-title", textContent: `✓ ${sc.name} added` }));
  const actions = el("div", { className: "row wrap done-actions" });
  if (needsLogin) {
    box.append(el("p", { className: "muted", textContent: `One more step: sign in to ${c.display_name || sc.type} so backups can reach your account.` }));
    const login = el("button", { className: "btn primary", textContent: `${ac.label} (opens a browser)` });
    login.addEventListener("click", () => sourceCapture(sc.name, ac.label, login));
    actions.append(login, importControl(`/api/sources/${encodeURIComponent(sc.name)}/import`));
  } else {
    box.append(el("p", { className: "muted", textContent: "Ready to go. Run its first backup now, or let the schedule pick it up." }));
  }
  const run = el("button", { className: "btn" + (needsLogin ? "" : " primary"), textContent: "Back up now" });
  // Only leave this panel once the backup actually started; on a refusal
  // the error stays visible here instead of vanishing behind a page switch.
  run.addEventListener("click", async () => {
    if (await startBackup({ source: sc.name })) switchTab("dashboard");
  });
  const another = el("button", { className: "btn ghost", textContent: "Add another" });
  another.addEventListener("click", showServicePicker);
  const view = el("button", { className: "btn ghost", textContent: "View sources" });
  view.addEventListener("click", () => switchTab("sources"));
  actions.append(run, another, view);
  box.append(actions);
  toast(`Source “${sc.name}” added.`, "ok");
}

// --- export ----------------------------------------------------------------

$("#export-form").addEventListener("submit", (e) => {
  e.preventDefault();
  const since = $("#export-since").value.trim();
  const until = $("#export-until").value.trim();
  // `type="date"` values are YYYY-MM-DD, so plain string comparison sorts
  // correctly - catch an inverted range before navigating away (the
  // server rejects it too, but that'd show as a raw error page instead
  // of a toast, since this submit navigates via location.assign).
  if (since && until && since > until) {
    toast("Since is after Until — the date range is inverted.", "err");
    return;
  }
  const qs = new URLSearchParams();
  qs.set("format", $("#export-format").value);
  const csv = (id, key) => $(id).value.split(",").map((s) => s.trim()).filter(Boolean).forEach((v) => qs.append(key, v));
  csv("#export-source", "source");
  csv("#export-type", "type");
  if (since) qs.set("since", since);
  if (until) qs.set("until", until);
  if ($("#export-deleted").checked) qs.set("include_deleted", "true");
  if ($("#export-revisions").checked) qs.set("include_revisions", "true");
  if ($("#export-noraw").checked) qs.set("no_raw", "true");
  window.location.assign("/api/export?" + qs.toString());
});

$("#notes-export-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const result = $("#notes-export-result");
  result.textContent = "";
  const csvList = (id) => $(id).value.split(",").map((s) => s.trim()).filter(Boolean);
  try {
    const body = JSON.stringify({
      out_dir: $("#notes-export-dir").value.trim(),
      source: csvList("#notes-export-source"),
      type: csvList("#notes-export-type"),
      since: $("#notes-export-since").value.trim() || null,
      full: $("#notes-export-full").checked,
    });
    const res = await api("/api/export-notes", { method: "POST", body });
    const sinceDesc = res.since || "the beginning";
    result.textContent = `Wrote ${res.item_count} note(s) to ${res.path} (since ${sinceDesc}).`;
    result.className = "result st-success";
    toast(`Wrote ${res.item_count} note(s).`, "ok");
  } catch (err) {
    result.textContent = err.message;
    result.className = "result st-failed";
  }
});

// --- research (YouTube -> NotebookLM -> report) ------------------------------

let researchES = null;
let RESEARCH_META = null;

async function loadResearch() {
  const setup = $("#research-setup");
  setup.innerHTML = "";
  setup.classList.add("hidden");
  try {
    RESEARCH_META = await api("/api/research/meta");
  } catch (e) { toast(e.message, "err"); return; }
  const m = RESEARCH_META;

  // Missing deps → install strip.
  if (!m.ready) {
    setup.classList.remove("hidden");
    setup.append(el("div", { className: "muted",
      textContent: `The research pipeline needs: ${m.pip_requirements.join(", ")} (missing: ${m.missing.join(", ")}).` }));
    if (META.setup_enabled) {
      const btn = el("button", { className: "btn primary small", textContent: "Install research deps" });
      btn.addEventListener("click", async () => {
        btn.disabled = true;
        try {
          const job = await api("/api/research/install", { method: "POST" });
          streamSetup(job.id, "Installing research dependencies…");
        } catch (e) { toast(e.message, "err"); btn.disabled = false; }
      });
      setup.append(btn);
    } else {
      setup.append(el("code", { textContent: `pip install ${m.pip_requirements.join(" ")}` }));
    }
  }

  // Auth status + login capture. Same Google account the YouTube connector
  // uses; the capture writes the storageState file notebooklm-py reads.
  const note = $("#research-auth-note");
  if (m.auth.configured) {
    note.textContent = "NotebookLM: logged in";
    note.className = "tag st-success";
  } else {
    note.textContent = "NotebookLM: not logged in";
    note.className = "tag st-partial";
    setup.classList.remove("hidden");
    setup.append(el("div", { className: "muted",
      textContent: "NotebookLM needs a Google login (the same account as YouTube). Capture it once — the session is saved server-side and reused." }));
    if (META.setup_enabled) {
      const btn = el("button", { className: "btn primary small", textContent: "NotebookLM login (open browser)" });
      btn.addEventListener("click", async () => {
        btn.disabled = true;
        try {
          const job = await api("/api/research/login", { method: "POST" });
          streamSetup(job.id, "NotebookLM login — check the server host for a browser window");
        } catch (e) { toast(e.message, "err"); btn.disabled = false; }
      });
      setup.append(btn);
      setup.append(el("div", { className: "tag",
        textContent: "If Google blocks sign-in in the automated browser, run `notebooklm login` on the host instead — it produces the same file." }));
    } else {
      setup.append(el("div", { className: "tag st-partial",
        textContent: "Login capture is disabled — restart with: dbs serve --allow-setup, or run `notebooklm login` on the host." }));
    }
  }

  // Backup-mode source picker.
  const sel = $("#research-source");
  sel.innerHTML = "";
  sel.append(el("option", { value: "", textContent: "(all youtube sources)" }));
  m.youtube_sources.forEach((s) => sel.append(el("option", { value: s, textContent: s })));
  $("#research-questions").placeholder = m.default_questions.join("\n");
  updateYoutubeWarning();
}
LOADERS.research = loadResearch;
$("#refresh-research").addEventListener("click", loadResearch);

// Warns upfront (closes #276) instead of only after a wasted round trip
// through a job that fails with "no videos to research from backed-up
// youtube sources" - `RESEARCH_META.youtube_sources` (set by
// `loadResearch`) is empty exactly when that failure is guaranteed.
function updateYoutubeWarning() {
  const backup = $("#research-mode").value === "backup";
  const noSources = backup && (!RESEARCH_META || RESEARCH_META.youtube_sources.length === 0);
  $("#research-no-youtube-warning").classList.toggle("hidden", !noSources);
  $("#research-run").disabled = noSources;
}

$("#research-mode").addEventListener("change", (e) => {
  const backup = e.target.value === "backup";
  $("#research-search-fields").classList.toggle("hidden", backup);
  $("#research-backup-fields").classList.toggle("hidden", !backup);
  updateYoutubeWarning();
});

const lines = (v) => v.split("\n").map((s) => s.trim()).filter(Boolean);
const csvList = (v) => v.split(",").map((s) => s.trim()).filter(Boolean);

$("#research-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  if (researchES) { toast("A research run is already in progress.", "err"); return; }
  const mode = $("#research-mode").value;
  if (mode === "backup" && (!RESEARCH_META || RESEARCH_META.youtube_sources.length === 0)) {
    toast("No YouTube-type source is configured — nothing to research from.", "err");
    return;
  }
  const body = {
    mode,
    topic: $("#research-topic").value.trim(),
    queries: mode === "search" ? lines($("#research-queries").value) : [],
    sources: mode === "backup" && $("#research-source").value ? [$("#research-source").value] : [],
    lists: mode === "backup" ? csvList($("#research-lists").value) : [],
    questions: lines($("#research-questions").value),
    count: parseInt($("#research-count").value || "10", 10),
    per_query_count: parseInt($("#research-per-query").value || "10", 10),
    months: parseInt($("#research-months").value || "6", 10),
    infographic: $("#research-infographic").checked,
    notebook_name: $("#research-notebook").value.trim(),
  };
  try {
    const job = await api("/api/research", { method: "POST", body: JSON.stringify(body) });
    openResearchProgress(job);
  } catch (err) { toast(err.message, "err"); }
});

function openResearchProgress(job) {
  $("#research-run").disabled = true;
  $("#research-result").classList.add("hidden");
  const panel = $("#research-progress");
  const log = $("#research-log");
  $("#research-progress-title").textContent = `Researching: ${job.connector}`;
  log.textContent = "";
  panel.classList.remove("hidden");

  researchES = new EventSource(`/api/research/${job.id}/stream`);
  researchES.onmessage = (m) => {
    const { line } = JSON.parse(m.data);
    log.textContent += line + "\n";
    log.scrollTop = log.scrollHeight;
  };
  researchES.addEventListener("end", (m) => {
    if (researchES) { researchES.close(); researchES = null; }
    $("#research-run").disabled = false;
    const snap = JSON.parse(m.data);
    if (snap.status === "done" && snap.result) {
      $("#research-report").textContent = snap.result.report;
      $("#research-download").href = `/api/research/${snap.id}/report`;
      $("#research-result").classList.remove("hidden");
      toast(`Research complete — ${snap.result.indexed}/${snap.result.total} videos indexed.`, "ok");
    } else {
      toast(`Research failed: ${snap.error || "error"}`, "err");
    }
  });
  researchES.onerror = () => { /* 'end' handles teardown */ };
}
$("#research-log-hide").addEventListener("click", () => $("#research-progress").classList.add("hidden"));

// On load, if a research run is already going (e.g. page refresh), reattach.
async function resumeResearchIfRunning() {
  try {
    const cur = await api("/api/research/current");
    if (cur && cur.status === "running") { switchTab("research"); openResearchProgress(cur); }
  } catch (_) {}
}

// --- verify ----------------------------------------------------------------

async function runVerify() {
  const box = $("#verify-result");
  box.innerHTML = "Running…";
  try {
    const r = await api("/api/verify");
    if (r.ok) {
      box.innerHTML = "";
      box.append(el("div", {}, badge("success", "OK — no issues found")));
      return;
    }
    box.innerHTML = "";
    box.append(el("div", {}, badge("failed", `${r.issues.length} issue(s)`)));
    r.issues.forEach((i) => box.append(el("div", { className: "mono", textContent: `[${i.kind}] ${i.source}: ${i.detail}` })));
  } catch (e) { toast(e.message, "err"); }
}
$("#run-verify").addEventListener("click", runVerify);

// --- backup progress (SSE) -------------------------------------------------

let activeES = null;
let activeJobId = null;
let progressHadFailure = false;
let progressWasStopped = false;
// True from the moment `startBackup` fires until its POST resolves (or
// fails) - `activeES` alone doesn't cover this window (it's only set once
// `openProgress` opens the SSE stream), so a second click during the
// network round-trip could otherwise slip through and only get rejected
// server-side (closes #279).
let backupStarting = false;

function setBackupButtons(disabled) {
  // While a backup runs, lock the triggers. On finish, the source lists are
  // re-rendered with each button's correct enabled/disabled state anyway.
  $("#backup-all").disabled = disabled;
  if (disabled) $$(".run-btn").forEach((b) => { b.disabled = true; });
}

// Resolves true once the job has started, false if it was refused (the
// error is already toasted), so callers can stay put on failure.
async function startBackup(spec) {
  if (activeES || backupStarting) { toast("A backup is already running.", "err"); return false; }
  backupStarting = true;
  setBackupButtons(true);
  try {
    const job = await api("/api/backup", { method: "POST", body: JSON.stringify(spec) });
    openProgress(job);
    return true;
  } catch (e) {
    setBackupButtons(false);
    toast(e.message, "err");
    return false;
  } finally {
    backupStarting = false;
  }
}

// Ticks once a second while a backup runs, so the panel visibly moves
// even when a slow connector hasn't reported its first page yet.
let progressTicker = null;
let progressStartedMs = 0;
let progressLastEventMs = 0;
let progressFetched = 0;

function fmtElapsed(ms) {
  const s = Math.max(0, Math.floor(ms / 1000));
  return s < 60 ? `${s}s` : `${Math.floor(s / 60)}m ${String(s % 60).padStart(2, "0")}s`;
}

function renderProgressClock() {
  const now = Date.now();
  let text = `running ${fmtElapsed(now - progressStartedMs)}`;
  if (progressFetched === 0) {
    text += " · waiting for the first page…";
  } else if (now - progressLastEventMs > 15000) {
    // Still alive, just between pages (large page, or the service is
    // rate-limiting us); say so rather than look frozen.
    text += ` · last update ${fmtElapsed(now - progressLastEventMs)} ago`;
  }
  $("#progress-pct").textContent = text;
}

function stopProgressClock() {
  clearInterval(progressTicker);
  progressTicker = null;
}

function openProgress(job) {
  const panel = $("#progress");
  panel.classList.remove("hidden");
  $("#progress-title").textContent = job.spec.all ? "Backing up all sources" : `Backing up ${job.spec.source}`;
  $("#progress-sub").textContent = "";
  $("#progress-pct").textContent = "";
  $("#progress-results").innerHTML = "";
  $("#progress-line").textContent = "";
  progressHadFailure = false;
  progressWasStopped = false;
  const bar = $("#progress-bar");
  bar.style.width = "0%";
  bar.classList.add("indeterminate");
  setBackupButtons(true);

  // Arm the Stop button for this job (graceful early stop).
  activeJobId = job.id;
  const stop = $("#progress-stop");
  stop.classList.remove("hidden");
  stop.disabled = false;
  stop.textContent = "Stop";
  if (job.stopping) { stop.disabled = true; stop.textContent = "Stopping…"; }

  let doneCount = 0;
  let total = job.spec.all ? null : 1;

  const startedSec = Number(job.started_at);
  progressStartedMs = Number.isFinite(startedSec) && startedSec > 0 ? startedSec * 1000 : Date.now();
  progressLastEventMs = Date.now();
  progressFetched = 0;
  stopProgressClock();
  renderProgressClock();
  progressTicker = setInterval(renderProgressClock, 1000);

  activeES = new EventSource(`/api/backup/${job.id}/stream`);
  activeES.onmessage = (m) => {
    const ev = JSON.parse(m.data);
    if (ev.source_total) total = ev.source_total;
    const pos = ev.source_total ? `[${ev.source_index}/${ev.source_total}] ${ev.source}` : ev.source;
    if (ev.phase === "log") {
      // VPN-wrapped subprocess run: raw output lines instead of engine stats.
      $("#progress-sub").textContent = `${pos} · via VPN`;
      if (ev.note) $("#progress-line").textContent = ev.note;
    } else {
      $("#progress-sub").textContent = pos;
      const stats = `+${ev.created} ~${ev.updated} =${ev.unchanged}` + (ev.deleted ? ` ✕${ev.deleted}` : "");
      const where = ev.phase === "checkpoint" && ev.note ? ` · ${ev.note}` : "";
      $("#progress-line").textContent = `${ev.source} [${ev.mode}] ${(ev.fetched ?? 0).toLocaleString()} fetched (${stats})${where}`;
      if (ev.phase === "checkpoint") progressFetched = Math.max(progressFetched, ev.fetched || 0);
    }
    progressLastEventMs = Date.now();
    if (ev.phase === "source_done" && ev.result) {
      doneCount++;
      addResult(ev.result);
    }
    // Item totals are unknown up front, so a single source has no real
    // fraction to show: keep the bar moving instead of a frozen 0%. With
    // several sources, show how many have finished.
    if (total && total > 1 && doneCount > 0) {
      bar.classList.remove("indeterminate");
      bar.style.width = Math.round((doneCount / total) * 100) + "%";
    } else {
      bar.classList.add("indeterminate");
    }
  };
  activeES.addEventListener("end", (m) => finishProgress(JSON.parse(m.data)));
  activeES.onerror = () => { /* server closed; the 'end' event handles teardown */ };
}

function addResult(r) {
  if (r.status === "failed") progressHadFailure = true;
  if (r.status === "interrupted") progressWasStopped = true;
  const line = `${r.source}: ${r.status} [${r.mode}] +${r.created} ~${r.updated} =${r.unchanged} ✕${r.deleted} (fetched ${r.fetched})`;
  const notes = [r.error, ...(r.warnings || [])].filter(Boolean);
  $("#progress-results").append(el("div", { className: "mono " + statusClass(r.status), textContent: line + (notes.length ? `  — ${notes.join(" — ")}` : "") }));
}

let progressHideTimer = null;

async function stopBackup() {
  if (activeJobId == null) return;
  const stop = $("#progress-stop");
  stop.disabled = true;
  stop.textContent = "Stopping…";
  try {
    await api(`/api/backup/${activeJobId}/cancel`, { method: "POST" });
    toast("Stopping — the current source will finish, then it halts.", "ok");
  } catch (e) {
    // Re-arm so the user can retry if the request itself failed.
    stop.disabled = false;
    stop.textContent = "Stop";
    toast(e.message, "err");
  }
}
$("#progress-stop").addEventListener("click", stopBackup);

function finishProgress(snap) {
  stopProgressClock();
  if (activeES) { activeES.close(); activeES = null; }
  activeJobId = null;
  const stop = $("#progress-stop");
  stop.classList.add("hidden");
  stop.disabled = false;
  stop.textContent = "Stop";
  const bar = $("#progress-bar");
  bar.classList.remove("indeterminate");
  bar.style.width = "100%";
  $("#progress-pct").textContent = progressStartedMs ? `done in ${fmtElapsed(Date.now() - progressStartedMs)}` : "";
  if (snap.status === "error") {
    $("#progress-results").append(el("div", { className: "st-failed mono", textContent: snap.error || "error" }));
  } else if (snap.results && $("#progress-results").childElementCount === 0) {
    snap.results.forEach(addResult); // fallback if we missed live events
  }
  // The job "succeeding" only means it ran to completion — surface per-source
  // failures in the headline rather than calling a failed run "complete".
  const failed = snap.status === "error" || progressHadFailure;
  $("#progress-title").textContent = snap.status === "error" ? "Backup failed"
    : progressHadFailure ? "Backup finished with errors"
    : progressWasStopped ? "Backup stopped" : "Backup complete";
  setBackupButtons(false);
  loadSources();
  loadDashboard();
  toast(failed ? "Backup finished with errors."
    : progressWasStopped ? "Backup stopped." : "Backup complete.",
    failed ? "err" : "ok");
  // Clean runs dismiss themselves; anything with a failure stays until dismissed.
  clearTimeout(progressHideTimer);
  if (!failed) {
    progressHideTimer = setTimeout(() => $("#progress").classList.add("hidden"), 10000);
  }
}
$("#progress-hide").addEventListener("click", () => {
  clearTimeout(progressHideTimer);
  $("#progress").classList.add("hidden");
});

// On load, if a backup is already running (e.g. page refresh), reattach.
async function resumeIfRunning() {
  try {
    const cur = await api("/api/backup/current");
    if (!cur || cur.status !== "running") return;
    // Install and login-capture jobs share the registry but have no
    // source/stats: reattach them to the setup log, not the backup panel.
    const kind = cur.spec && cur.spec.kind;
    if (kind === "capture") streamSetup(cur.id, `${cur.spec.target}: login capture`);
    else if (kind) streamSetup(cur.id, `Installing ${cur.spec.type || ""}…`);
    else openProgress(cur);
  } catch (_) {}
}

// --- boot ------------------------------------------------------------------

loginReady.then(() => {
  loadMeta();
  loadDashboard();
  resumeIfRunning();
  resumeResearchIfRunning();
});
