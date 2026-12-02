const DOMAIN = { OFFICIAL: "www.binance.com", MIRROR: "www.bsmkweb.cc" };
function addCommas(n) {
  const s = String(n).trim();
  const parts = s.split(".");
  parts[0] = parts[0].replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  return parts.join(".");
}
const state = {
  currentUrl: null,
  discoveredMarket: null,
  discoveredSymbol: null,
  discoveredActivityEnd: null,
  discoveredActivityStart: null,
  discoveredTop: 1000,
  pollTimer: null,
  eventSource: null,
  fallbackTimer: null,
  runningIds: null,
  editingJobId: null,
  page: 1,
  perPage: 20,
  total: 0,
  totalPages: 1,
  filterMarket: "",
  filterSearch: "",
  filterActive: true,
};

const TOP_DEFAULTS = { um: 400, spot: 1000, saving: 1500 };

const TIER_PRESETS = [
  {
    name: "标准4档",
    tiers: [
      { rankMin: 6, rankMax: 20 },
      { rankMin: 21, rankMax: 50 },
      { rankMin: 51, rankMax: 200 },
      { rankMin: 201, rankMax: 1000 },
    ],
  },
  {
    name: "标准5档",
    tiers: [
      { rankMin: 6, rankMax: 20 },
      { rankMin: 21, rankMax: 50 },
      { rankMin: 51, rankMax: 200 },
      { rankMin: 201, rankMax: 1000 },
      { rankMin: 1001, rankMax: 5000 },
    ],
  },
];

const $ = (selector) => document.querySelector(selector);

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, (char) => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    "\"": "&quot;",
    "'": "&#39;",
  }[char]));
}

function fmtNumber(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) return "—";
  return number.toLocaleString("en-US", { maximumFractionDigits: 2 });
}

function fmtTime(value) {
  if (!value) return "—";
  return new Date(value).toLocaleString("zh-CN", { hour12: false });
}

function fmtSnapshotTs(ts) {
  if (!ts) return "—";
  const m = String(ts).match(/^(\d{4}-\d{2}-\d{2})T(\d{2})(\d{2})(\d{2})$/);
  return m ? `${m[1]} ${m[2]}:${m[3]}:${m[4]}` : ts;
}

async function api(path, options) {
  const response = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  if (!response.ok) {
    let errorText;
    try {
      const payload = await response.json();
      errorText = payload.error || response.statusText;
    } catch {
      const body = await response.text().catch(() => "");
      errorText = `HTTP ${response.status}: ${body.slice(0, 200)}`;
    }
    throw new Error(errorText);
  }
  return await response.json();
}

function inferFromUrl(rawUrl) {
  const url = String(rawUrl || "").trim();
  let path = url;
  try {
    path = new URL(url).pathname;
  } catch {
    path = url;
  }
  const segments = path.split("/").filter(Boolean);
  const slug = segments[segments.length - 1] || "";
  const lowerPath = path.toLowerCase();
  const market = /saving|earn|stak|locked|flexi/.test(lowerPath) ? "saving"
    : lowerPath.includes("spot") ? "spot" : "um";

  state.discoveredTop = TOP_DEFAULTS[market] || 1000;

  const core = slug.replace(/-(?:round|wave|series|r|w)-?\d+$/i, "");
  const patterns = [
    /^([a-z0-9]+)-(?:usdt|usdc|try|fdusd)-(?:futures|spot)-/i,
    /^([a-z0-9]+)-spot-/i,
    /^([a-z0-9]+)-futures-/i,
    /(?:^|-)futures-([a-z0-9]+)(?:-|$)/i,
    /(?:^|-)wave-([a-z0-9]+)(?:-|$)/i,
    /(?:^|-)spot-[a-z0-9-]*-([a-z0-9]+)$/i,
    /(?:^|-)reward-?([a-z0-9]+)(?:-|$)/i,
  ];
  const roundish = (t) => /^[rw]\d+$|^(round|wave|series)\d+$|^\d+[km]?(?:usdt)?$/i.test(t);
  for (const s of core !== slug ? [core, slug] : [core]) {
    for (const pattern of patterns) {
      const match = s.match(pattern);
      if (match?.[1] && !roundish(match[1])) return { market, symbol: match[1].toUpperCase() };
    }
  }

  const tokens = core.split(/[^a-z0-9]+/i).filter(Boolean);
  const ignored = new Set(["spot", "futures", "trading", "competition", "challenge", "activity", "reward", "main", "sprint", "wave", "round", "series", "earn", "saving", "usdt"]);
  const token = tokens.reverse().find((item) => /^[a-z0-9]{2,24}$/i.test(item) && !/^\d+[km]?$/i.test(item) && !roundish(item) && !ignored.has(item.toLowerCase()));
  if (!token) throw new Error("无法从 URL 识别 symbol。");
  return { market, symbol: token.toUpperCase() };
}

function normalizeTaskUrl(value) {
  const raw = String(value || "").trim();
  if (!raw) return "";
  try {
    const url = new URL(raw);
    url.hash = "";
    url.searchParams.delete("ref");
    return `${url.origin}${url.pathname.replace(/\/+$/, "")}${url.search}`;
  } catch {
    return raw.replace(/\/+$/, "");
  }
}

function withDomain(value, host) {
  const raw = String(value || "").trim();
  if (!raw) return raw;
  try {
    const url = new URL(raw);
    url.host = host;
    return url.toString();
  } catch {
    return raw;
  }
}

async function discoverResourceIds() {
  const url = String($("#urlInput")?.value || "").trim();
  if (!url) return;
  state.currentUrl = url;
  const discoverBtn = $("#discoverBtn");
  const resultsEl = $("#discoveryResults");
  discoverBtn.disabled = true;
  discoverBtn.textContent = "发现中...";
  resultsEl.innerHTML = `<div class="empty box">正在打开浏览器发现 resourceId...</div>`;
  try {
    const inferred = inferFromUrl(url);
    state.discoveredMarket = inferred.market;
    state.discoveredSymbol = inferred.symbol;
    const result = await api("/api/discover", {
      method: "POST",
      body: JSON.stringify({ url, proxy: "auto", browserWaitMs: 30000, force: true }),
    });
    state.discoveredActivityEnd = result.activityEnd || null;
    state.discoveredActivityStart = result.activityStart || null;
    renderDiscoveryCards(result, inferred);
  } catch (error) {
    resultsEl.innerHTML = `<div class="err">${escapeHtml(error.message)}</div>`;
  } finally {
    discoverBtn.disabled = false;
    discoverBtn.textContent = "发现 resourceId";
  }
}

function renderDiscoveryCards(result, inferred) {
  const candidates = result.candidates || [];
  const title = result.title || "";
  const el = $("#discoveryResults");
  if (!candidates.length) {
    el.innerHTML = `<div class="empty box">未发现 resourceId。</div>`;
    return;
  }
  el.innerHTML = `
    <div class="discovery-meta">
      <strong>${escapeHtml(inferred.market.toUpperCase())}</strong>
      <span>${escapeHtml(inferred.symbol)}</span>
      ${title ? `<code>${escapeHtml(title)}</code>` : ""}
    </div>
    <div class="discovery-grid">
      ${candidates.map((c) => {
        const rid = c.resourceId;
        const cls = c.hasJob ? "discovery-card used" : "discovery-card fresh";
        const nameText = c.hasJob ? escapeHtml(c.jobName) : "未绑定任务";
        const stateText = c.hasJob ? "已建任务" : "未启动";
        return `
          <button class="${cls}" data-rid="${escapeHtml(String(rid))}">
            <span class="dc-top"><span class="dc-name">${nameText}</span><span class="dc-state">${stateText}</span></span>
            <span class="dc-id">${escapeHtml(String(rid))}</span>
            <span class="dc-meta">${escapeHtml(inferred.market.toUpperCase())} · ${escapeHtml(inferred.symbol)}</span>
          </button>
        `;
      }).join("")}
    </div>
  `;
  el.querySelectorAll(".discovery-card").forEach((btn) => {
    btn.addEventListener("click", () => {
      const rid = btn.dataset.rid;
      startScrapeJob(rid, inferred.market, inferred.symbol, state.currentUrl, state.discoveredActivityEnd, state.discoveredActivityStart, state.discoveredTop, false);
    });
  });
}

async function startScrapeJob(resourceId, market, symbol, url, activityEnd, activityStart, top, queue = true, reloadPage = 1) {
  try {
    await api("/api/scrape/jobs", {
      method: "POST",
      body: JSON.stringify({
        resourceId,
        market,
        symbol,
        url,
        proxy: "auto",
        mode: "scrape",
        activityEnd,
        activityStart,
        top: top != null ? top : (TOP_DEFAULTS[market] || 1000),
        queue,
      }),
    });
    await loadJobs(reloadPage);
  } catch (error) {
    alert(`抓取失败：${error.message}`);
  }
}

let _editJobId = null;
let _editSprintTimes = null;
let _editSprintTiers = null;
let _editIsSprintChild = false;
let _editResourceId = "";

function _sprintFrom(obj) {
  if (!obj) return null;
  if (!obj.sprint1Start && !obj.sprint1End && !obj.sprint2Start && !obj.sprint2End) return null;
  return {
    s1s: obj.sprint1Start || "", s1e: obj.sprint1End || "",
    s2s: obj.sprint2Start || "", s2e: obj.sprint2End || "",
  };
}

function normSprintTime(v) {
  const s = String(v || "").replace("T", " ").slice(0, 19);
  return /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$/.test(s) ? s + ":00" : s;
}

function _sprintTiersFrom(obj) {
  if (!obj) return null;
  const t1 = Array.isArray(obj.sprint1Tiers) ? obj.sprint1Tiers : [];
  const t2 = Array.isArray(obj.sprint2Tiers) ? obj.sprint2Tiers : [];
  if (!t1.length && !t2.length) return null;
  return { t1, t2 };
}

function renderSprintSection() {
  const toLocal = (s) => String(s || "").slice(0, 16).replace(" ", "T");
  const t = _editSprintTimes;
  const setV = (fid, v) => { const el = document.getElementById(fid); if (el) el.value = v ? toLocal(v) : ""; };
  setV("editSprint1Start", t && t.s1s);
  setV("editSprint1End", t && t.s1e);
  setV("editSprint2Start", t && t.s2s);
  setV("editSprint2End", t && t.s2e);
  const base = parseInt(_editResourceId, 10);
  const i1 = document.getElementById("editSprint1ResourceId");
  const i2 = document.getElementById("editSprint2ResourceId");
  if (i1 && !i1.value.trim() && Number.isFinite(base)) i1.value = String(base + 2);
  if (i2 && !i2.value.trim() && Number.isFinite(base)) i2.value = String(base + 4);
}

function renderSprintTiersPreview() {
  const el = document.getElementById("sprintTiersPreview");
  if (!el) return;
  const fmt = (arr) => (arr && arr.length) ? arr.map((t) => `${t.rankMin === t.rankMax ? t.rankMin + "名" : t.rankMin + "-" + t.rankMax + "名"} ${t.amount}`).join(" · ") : "";
  const t = _editSprintTiers || {};
  const segs = [];
  if (fmt(t.t1)) segs.push("S1: " + fmt(t.t1));
  if (fmt(t.t2)) segs.push("S2: " + fmt(t.t2));
  el.textContent = segs.length ? "轮次奖励（提取自公告，可在子任务配置中编辑） " + segs.join("　/　") : "";
}

function openEditModal(job) {
  _editJobId = job.id;
  const p = job.payload || {};
  _editIsSprintChild = !!(p.sprintIndex || p.parentJobId);
  const pickRow = document.getElementById("articlePickRow");
  const extractStatus = document.getElementById("articleExtractStatus");
  const sprintBox = document.getElementById("sprintSection");
  if (_editIsSprintChild) {
    _editSprintTimes = null;
    _editSprintTiers = null;
    if (pickRow) pickRow.style.display = "none";
    if (extractStatus) { extractStatus.textContent = ""; extractStatus.style.display = "none"; }
    if (sprintBox) sprintBox.style.display = "none";
  } else {
    if (pickRow) pickRow.style.display = "";
    if (extractStatus) extractStatus.style.display = "";
    if (sprintBox) sprintBox.style.display = "";
    _editSprintTimes = _sprintFrom(p);
    _editSprintTiers = _sprintTiersFrom(p);
    renderSprintTiersPreview();
  }
  _editResourceId = String(p.resourceId || "");
  const sr1 = document.getElementById("editSprint1ResourceId");
  const sr2 = document.getElementById("editSprint2ResourceId");
  if (sr1) sr1.value = p.sprint1ResourceId != null ? String(p.sprint1ResourceId) : "";
  if (sr2) sr2.value = p.sprint2ResourceId != null ? String(p.sprint2ResourceId) : "";
  renderSprintSection();
  const hintEl = document.getElementById("syncSprintsHint");
  if (hintEl) {
    const link = p.sprintJobIds || {};
    const parts = [];
    if (link.sprint1) parts.push("S1");
    if (link.sprint2) parts.push("S2");
    hintEl.textContent = parts.length ? "已建轮次：" + parts.join("/") : "";
  }
  document.getElementById("editMarket").value = (p.market || "um").toLowerCase();
  const symVal = Array.isArray(p.symbol) ? p.symbol[0] : (p.symbol || "");
  const lbtEl = document.getElementById("editLeaderboardType");
  const lbt = String(p.leaderboardType || "USER").toUpperCase();
  lbtEl.value = [...lbtEl.options].some((o) => o.value === lbt) ? lbt : "USER";
  document.getElementById("editToken").value = (p.token || symVal.replace(/USDT$/i, "") || "").toUpperCase();
  document.getElementById("editSymbol").value = (Array.isArray(p.symbol) ? p.symbol.join(", ") : p.symbol || "").toUpperCase();
  document.getElementById("editName").value = job.name || p.name || "";
  document.getElementById("editRewardToken").value = p.rewardToken || document.getElementById("editToken").value || "";
  const rewardMode = p.rewardMode || "rank";
  document.getElementById("editRewardMode").value = rewardMode;
  const isRankLike = rewardMode === "rank" || rewardMode === "rank_last_volume";
  document.getElementById("rewardRankFields").style.display = isRankLike ? "" : "none";
  document.getElementById("rewardTotalFields").style.display = rewardMode === "total" ? "" : "none";
  const capField = document.getElementById("lastTierCapField");
  if (rewardMode === "rank_last_volume") {
    capField.style.display = "flex";
    document.getElementById("editLastTierCap").value = p.lastTierCap != null ? String(p.lastTierCap) : "";
  } else {
    capField.style.display = "none";
    document.getElementById("editLastTierCap").value = "";
  }
  const rowsEl = document.getElementById("editTierRows");
  rowsEl.innerHTML = "";
  _tierRowCount = 0;
  const tiers = p.rewardTiers && p.rewardTiers.length ? p.rewardTiers : [{ rankMin: 6, rankMax: 20, amount: "0" }];
  for (const t of tiers) addTierRow(t);
  document.getElementById("editTotalReward").value = addCommas(p.totalReward || "");
  document.getElementById("editEligibleUsers").value = p.eligibleUsers != null ? addCommas(String(p.eligibleUsers)) : "";
  const rid = p.resourceId || "";
  const displayName = escapeHtml(job.name || p.name || rid || "");
  const ridHtml = rid ? `<code>${escapeHtml(rid)}</code>` : "";
  document.getElementById("editModalTitle").innerHTML = `— ${displayName} ${ridHtml}`;
  document.getElementById("editActivityStart").value = (p.activityStart || "").replace(" ", "T");
  document.getElementById("editActivityEnd").value = (p.activityEnd || "").replace(" ", "T");
  document.getElementById("editTop").value = p.top != null ? p.top : (TOP_DEFAULTS[p.market] || 1000);
  document.getElementById("editModal").style.display = "";
  setupArticlePicker(document.getElementById("editToken").value);
}

let _tierRowCount = 0;

function addTierRow(tier) {
  const rowsEl = document.getElementById("editTierRows");
  if (!rowsEl) return;
  _tierRowCount++;
  const t = tier || {};
  const row = document.createElement("div");
  row.className = "tier-row";
  row.innerHTML =
    `<span class="tier-label">第${_tierRowCount}档</span>` +
    `<input class="tier-min" type="number" min="1" value="${t.rankMin != null ? t.rankMin : ""}" />` +
    `<span class="tier-sep">~</span>` +
    `<input class="tier-max" type="number" min="1" value="${t.rankMax != null ? t.rankMax : ""}" />` +
    `<span class="tier-arrow">奖励</span>` +
    `<input class="tier-amt" type="text" inputmode="numeric" placeholder="0" value="${t.amount != null ? addCommas(t.amount) : ""}" />` +
    `<button type="button" class="tier-del-btn" title="删除档位" aria-label="删除档位"><svg class="i i-sm" aria-hidden="true"><use href="#i-x"/></svg></button>`;
  const amtEl = row.querySelector(".tier-amt");
  amtEl.addEventListener("blur", () => { const v = amtEl.value.trim(); if (v) amtEl.value = addCommas(v.replace(/,/g, "")); });
  row.querySelector(".tier-del-btn").addEventListener("click", () => {
    const remaining = rowsEl.querySelectorAll(".tier-row").length;
    if (remaining <= 1) return;
    row.remove();
    renumberTierRows();
  });
  rowsEl.appendChild(row);
}

function renumberTierRows() {
  const rowsEl = document.getElementById("editTierRows");
  rowsEl.querySelectorAll(".tier-row .tier-label").forEach((label, i) => {
    label.textContent = `第${i + 1}档`;
  });
}

function populateTierPresets() {
  const select = document.getElementById("tierPresetSelect");
  if (!select) return;
  select.innerHTML = '<option value="">选择预设...</option>' + TIER_PRESETS.map((p, i) =>
    `<option value="${i}">${escapeHtml(p.name)}</option>`
  ).join("");
  select.addEventListener("change", () => {
    const idx = parseInt(select.value, 10);
    if (!Number.isFinite(idx) || !TIER_PRESETS[idx]) return;
    const rowsEl = document.getElementById("editTierRows");
    rowsEl.innerHTML = "";
    _tierRowCount = 0;
    for (const t of TIER_PRESETS[idx].tiers) addTierRow({ ...t, amount: "0" });
    select.value = "";
  });
}

populateTierPresets();

document.getElementById("addTierBtn").addEventListener("click", () => addTierRow({}));

document.getElementById("editCancelBtn").addEventListener("click", () => {
  document.getElementById("editModal").style.display = "none";
  _editJobId = null;
  _editSprintTimes = null;
  _editSprintTiers = null;
  _editIsSprintChild = false;
});

document.getElementById("syncSprintsBtn").addEventListener("click", async () => {
  if (!_editJobId) { alert("任务尚未保存，请先保存后再同步轮次"); return; }
  if (_editIsSprintChild) return;
  const btn = document.getElementById("syncSprintsBtn");
  const hint = document.getElementById("syncSprintsHint");
  btn.disabled = true;
  hint.textContent = "同步中…";
  const val = (id) => String(document.getElementById(id)?.value || "").trim();
  try {
    const data = await api("/api/jobs/sprints", {
      method: "POST",
      body: JSON.stringify({
        jobId: _editJobId,
        sprint1Start: normSprintTime(val("editSprint1Start")),
        sprint1End: normSprintTime(val("editSprint1End")),
        sprint2Start: normSprintTime(val("editSprint2Start")),
        sprint2End: normSprintTime(val("editSprint2End")),
        sprint1ResourceId: val("editSprint1ResourceId"),
        sprint2ResourceId: val("editSprint2ResourceId"),
        sprint1Tiers: (_editSprintTiers && _editSprintTiers.t1) || [],
        sprint2Tiers: (_editSprintTiers && _editSprintTiers.t2) || [],
      }),
    });
    if (data.error) throw new Error(data.error);
    const ok = (data.jobs || []).map((j) => `S${j.sprintIndex}已建`).join(" ");
    const errs = (data.errors || []).join("; ");
    hint.textContent = (ok || "无可建轮次") + (errs ? "；" + errs : "");
    await loadJobs(state.page);
  } catch (e) {
    hint.textContent = "同步失败：" + e.message;
  } finally {
    btn.disabled = false;
  }
});

// blur handlers to format comma-separated number inputs
document.querySelectorAll("#editTotalReward, #editEligibleUsers").forEach(el => {
  el.addEventListener("blur", () => { const v = el.value.trim(); if (v) el.value = addCommas(v.replace(/,/g, "")); });
});

document.getElementById("editRewardMode").addEventListener("change", () => {
  const mode = document.getElementById("editRewardMode").value;
  document.getElementById("rewardRankFields").style.display = (mode === "rank" || mode === "rank_last_volume") ? "" : "none";
  document.getElementById("rewardTotalFields").style.display = mode === "total" ? "" : "none";
  const capField = document.getElementById("lastTierCapField");
  if (mode === "rank_last_volume") {
    capField.style.display = "flex";
  } else {
    capField.style.display = "none";
    document.getElementById("editLastTierCap").value = "";
  }
});

// —— 公告提取回填 ——
function setModalRewardFromArticle(data) {
  if (data.rewardToken) document.getElementById("editRewardToken").value = data.rewardToken;
  const tierRowsEl = document.getElementById("editTierRows");
  if (data.rewardMode === "rank" || data.rewardMode === "rank_last_volume") {
    document.getElementById("editRewardMode").value = data.rewardMode;
    document.getElementById("rewardRankFields").style.display = "";
    document.getElementById("rewardTotalFields").style.display = "none";
    const capField = document.getElementById("lastTierCapField");
    if (data.rewardMode === "rank_last_volume") {
      capField.style.display = "flex";
      document.getElementById("editLastTierCap").value = data.lastTierCap != null ? String(data.lastTierCap) : "";
    } else {
      capField.style.display = "none";
      document.getElementById("editLastTierCap").value = "";
    }
    tierRowsEl.innerHTML = "";
    _tierRowCount = 0;
    const tiers = (data.rewardTiers && data.rewardTiers.length) ? data.rewardTiers : [{ rankMin: 1, rankMax: 1, amount: "0" }];
    for (const t of tiers) addTierRow(t);
  } else if (data.rewardMode === "total" && data.totalReward != null && data.totalReward !== "") {
    document.getElementById("editRewardMode").value = "total";
    document.getElementById("rewardRankFields").style.display = "none";
    document.getElementById("rewardTotalFields").style.display = "";
    document.getElementById("editTotalReward").value = addCommas(String(data.totalReward).replace(/,/g, ""));
    document.getElementById("editEligibleUsers").value = data.eligibleUsers != null ? addCommas(String(data.eligibleUsers)) : "";
  }
}

function articleExtractSummary(data) {
  const parts = [];
  if (data.rewardMode === "rank") parts.push(`按排名 ${(data.rewardTiers || []).length} 档（完整档，含前5名）`);
  else if (data.rewardMode === "rank_last_volume") {
    const tiers = data.rewardTiers || [];
    const last = tiers[tiers.length - 1];
    parts.push(`按排名 ${tiers.length} 档（完整档，含前5名）`);
    if (last) parts.push(`末档按量 池 ${last.amount}`);
    if (data.lastTierCap) parts.push(`人均上限 ${data.lastTierCap}`);
  } else if (data.rewardMode === "total") {
    parts.push(`按总量 池 ${data.totalReward}`);
    if (data.eligibleUsers != null) parts.push(`${data.eligibleUsers} 人`);
  } else {
    parts.push("未识别奖励结构");
  }
  if (data.rewardToken) parts.push(`币种 ${data.rewardToken}`);
  if (data.start && data.end) parts.push(`${data.start} ~ ${data.end}`);
  if (data.sprint1Start || data.sprint1End || data.sprint2Start || data.sprint2End) {
    const sh = (s) => String(s || "").slice(5, 16);
    const seg = [];
    if (data.sprint1Start || data.sprint1End) seg.push(`S1 ${sh(data.sprint1Start)}~${sh(data.sprint1End)}`);
    if (data.sprint2Start || data.sprint2End) seg.push(`S2 ${sh(data.sprint2Start)}~${sh(data.sprint2End)}`);
    parts.push("限时池 " + seg.join(" / "));
  }
  if (data.market) parts.push(data.market.toUpperCase());
  if (data.pairs && data.pairs.length) parts.push(`${data.pairs.length} 交易对`);
  return parts.join(" · ");
}

function _coinsFromPairs(pairs) {
  const quotes = ["USDT", "USDC", "FDUSD", "BUSD", "DAI", "TUSD", "BTC", "ETH", "BNB", "EUR", "TRY", "BRL", "XRP", "SOL", "DOGE"];
  const out = [];
  const seen = new Set();
  for (const p of pairs || []) {
    let base = String(p || "").toUpperCase().trim();
    if (!base) continue;
    for (const q of quotes) {
      if (base.length > q.length && base.endsWith(q)) {
        base = base.slice(0, -q.length);
        break;
      }
    }
    if (base && !seen.has(base)) {
      seen.add(base);
      out.push(base);
    }
  }
  return out;
}

function _nameWithCoinSuffix(title, pairs) {
  const coins = _coinsFromPairs(pairs);
  if (!coins.length) return title;
  const shown = coins.slice(0, 2).join("|");
  return `${title}（${shown}${coins.length > 2 ? "…" : ""}）`;
}

function fillFromArticle(data) {
  const title = (data.title || "").split(/[：:]/)[0].trim();
  if (title) document.getElementById("editName").value = _nameWithCoinSuffix(title, data.pairs);
  if (data.token) document.getElementById("editToken").value = data.token;
  if (data.market) document.getElementById("editMarket").value = data.market;
  if (data.pairs && data.pairs.length) document.getElementById("editSymbol").value = data.pairs.join(", ");
  if (data.start && data.end) {
    document.getElementById("editActivityStart").value = data.start.replace(" ", "T");
    document.getElementById("editActivityEnd").value = data.end.replace(" ", "T");
  }
  if (data.rewardMode === "rank" || data.rewardMode === "rank_last_volume") {
    _editSprintTimes = _sprintFrom(data);
    _editSprintTiers = _sprintTiersFrom(data);
  } else if (data.rewardMode === "total") {
    _editSprintTimes = null;
    _editSprintTiers = null;
  }
  renderSprintSection();
  renderSprintTiersPreview();
  setModalRewardFromArticle(data);
}

let _activitiesCache = null;
const ACTIVITIES_CACHE_TTL = 5 * 60 * 1000;

async function loadActivityOptions() {
  if (_activitiesCache && Date.now() - _activitiesCache.fetchedAt < ACTIVITIES_CACHE_TTL) {
    return _activitiesCache.articles;
  }
  const data = await api("/api/activities");
  _activitiesCache = { fetchedAt: Date.now(), articles: data.articles || [] };
  return _activitiesCache.articles;
}

function fmtArticleDate(ms) {
  if (!ms) return "";
  const d = new Date(Number(ms));
  const pad = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

function renderArticleOptions(selectCode) {
  const select = document.getElementById("articlePick");
  const articles = (_activitiesCache && _activitiesCache.articles) || [];
  select.innerHTML = '<option value="">选择公告…</option>' + articles.map((a) =>
    `<option value="${escapeHtml(a.code)}">${escapeHtml(a.title)}（${fmtArticleDate(a.releaseDate)}）</option>`
  ).join("");
  if (selectCode && articles.some((a) => String(a.code) === selectCode)) select.value = selectCode;
}

function crossQueryAnnouncement(token) {
  const articles = (_activitiesCache && _activitiesCache.articles) || [];
  const t = (token || "").trim().toUpperCase();
  if (!t) return [];
  return articles.filter((a) => {
    const title = String(a.title || "").toUpperCase();
    const tokens = (a.tags && Array.isArray(a.tags.tokens) ? a.tags.tokens : []).map((x) => String(x).toUpperCase());
    return title.includes(t) || tokens.includes(t);
  });
}

function setupArticlePicker(token) {
  const statusEl = document.getElementById("articleExtractStatus");
  document.getElementById("articlePick").innerHTML = '<option value="">选择公告…</option>';
  statusEl.className = "article-extract-status";
  statusEl.textContent = "正在加载最新活动公告…";
  loadActivityOptions()
    .then(() => {
      const matches = crossQueryAnnouncement(token);
      if (token && matches.length === 1) {
        const m = matches[0];
        renderArticleOptions(m.code);
        statusEl.textContent = `已自动预选：${m.title}（${fmtArticleDate(m.releaseDate)}）· 点击「提取」回填`;
      } else if (token && matches.length > 1) {
        renderArticleOptions("");
        statusEl.textContent = `${token} 相关公告 ${matches.length} 条，请在下拉框中选择`;
      } else {
        renderArticleOptions("");
        statusEl.textContent = token ? `未匹配到 ${token} 相关公告，请在下拉框中选择` : "";
      }
      return null;
    })
    .catch((err) => {
      statusEl.className = "article-extract-status err";
      statusEl.textContent = "加载公告列表失败：" + err.message;
    });
}

document.getElementById("articlePick").addEventListener("change", () => {
  const statusEl = document.getElementById("articleExtractStatus");
  const select = document.getElementById("articlePick");
  const code = select.value;
  if (!code) {
    statusEl.className = "article-extract-status";
    statusEl.textContent = "";
    return;
  }
  const a = ((_activitiesCache && _activitiesCache.articles) || []).find((x) => String(x.code) === code);
  statusEl.className = "article-extract-status";
  statusEl.textContent = a
    ? `已选择：${a.title}（${fmtArticleDate(a.releaseDate)}）· 点击「提取」回填`
    : "已选择该公告，点击「提取」回填";
});

document.getElementById("extractArticleBtn").addEventListener("click", async () => {
  const statusEl = document.getElementById("articleExtractStatus");
  const btn = document.getElementById("extractArticleBtn");
  const picked = document.getElementById("articlePick").value;
  if (!picked) {
    statusEl.className = "article-extract-status err";
    statusEl.textContent = "请先在下拉框中选择一条最新公告。";
    return;
  }
  btn.disabled = true;
  btn.textContent = "提取中...";
  statusEl.className = "article-extract-status";
  statusEl.textContent = "正在读取公告并解析…";
  try {
    const data = await api("/api/activities/article?articleCode=" + encodeURIComponent(picked));
    fillFromArticle(data);
    statusEl.className = "article-extract-status ok";
    statusEl.textContent = "已提取：" + articleExtractSummary(data) + " · 已回填表单（请核对后保存）";
  } catch (error) {
    statusEl.className = "article-extract-status err";
    statusEl.textContent = "提取失败：" + error.message;
  } finally {
    btn.disabled = false;
    btn.textContent = "提取";
  }
});

document.querySelectorAll(".modal-tab").forEach((tab) => {
  tab.addEventListener("click", () => {
    document.querySelectorAll(".modal-tab").forEach((t) => t.classList.remove("active"));
    tab.classList.add("active");
    document.querySelectorAll(".tab-content").forEach((c) => c.style.display = "none");
    document.getElementById("tab" + tab.dataset.tab.charAt(0).toUpperCase() + tab.dataset.tab.slice(1)).style.display = "";
  });
});

document.getElementById("editSaveBtn").addEventListener("click", async () => {
  const jobId = _editJobId;
  if (!jobId) return;
  const market = document.getElementById("editMarket").value;
  const token = document.getElementById("editToken").value.trim().toUpperCase();
  const symbol = document.getElementById("editSymbol").value.trim().toUpperCase();
  const name = document.getElementById("editName").value.trim();
  const rewardToken = document.getElementById("editRewardToken").value.trim().toUpperCase();
  const activityStart = (document.getElementById("editActivityStart").value || "").replace("T", " ") || undefined;
  const activityEnd = (document.getElementById("editActivityEnd").value || "").replace("T", " ") || undefined;
  if (!token || !symbol) { alert("Token 和 Symbol 不能为空"); return; }
  const rewardMode = document.getElementById("editRewardMode").value;
  const topVal = parseInt(document.getElementById("editTop").value, 10);
  const leaderboardType = document.getElementById("editLeaderboardType").value || "USER";
  const body = { market, token, symbol, leaderboardType, name: name || undefined, rewardToken: rewardToken || undefined, rewardMode, activityStart, activityEnd, top: topVal > 0 ? topVal : undefined };
  if (rewardMode === "rank" || rewardMode === "rank_last_volume") {
    const rewardTiers = [];
    document.querySelectorAll("#editTierRows .tier-row").forEach(row => {
      const minEl = row.querySelector(".tier-min");
      const maxEl = row.querySelector(".tier-max");
      const amtEl = row.querySelector(".tier-amt");
      const rmin = parseInt(minEl?.value);
      const rmax = parseInt(maxEl?.value);
      const amt = (amtEl?.value || "").replace(/,/g, "").trim() || "0";
      if (rmin >= 1 && rmax >= rmin) {
        rewardTiers.push({ rankMin: rmin, rankMax: rmax, amount: amt || "0" });
      }
    });
    if (rewardTiers.length) body.rewardTiers = rewardTiers;
    if (rewardMode === "rank_last_volume") {
      const capVal = (document.getElementById("editLastTierCap").value || "").replace(/,/g, "").trim();
      if (capVal !== "") body.lastTierCap = capVal;
    }
  } else {
    body.totalReward = (document.getElementById("editTotalReward").value || "").replace(/,/g, "") || undefined;
    body.eligibleUsers = parseInt((document.getElementById("editEligibleUsers").value || "").replace(/,/g, ""), 10) || undefined;
  }
  if (!_editIsSprintChild) {
    const st = _editSprintTimes || {};
    body.sprint1Start = st.s1s || "";
    body.sprint1End = st.s1e || "";
    body.sprint2Start = st.s2s || "";
    body.sprint2End = st.s2e || "";
    body.sprint1ResourceId = (document.getElementById("editSprint1ResourceId")?.value || "").trim();
    body.sprint2ResourceId = (document.getElementById("editSprint2ResourceId")?.value || "").trim();
    body.sprint1Tiers = (_editSprintTiers && _editSprintTiers.t1) || [];
    body.sprint2Tiers = (_editSprintTiers && _editSprintTiers.t2) || [];
  }
  try {
    await api(`/api/jobs/${jobId}/params`, {
      method: "PUT",
      body: JSON.stringify(body),
    });
    document.getElementById("editModal").style.display = "none";
    _editJobId = null;
    await loadJobs(state.page);
  } catch (error) {
    alert(`保存失败：${error.message}`);
  }
});

function lastLine(text) {
  if (!text) return "";
  const lines = text.trim().split("\n");
  return lines[lines.length - 1] || "";
}

function applyJobSnapshot(jobs) {
  const now = Date.now();
  const cur = new Set();
  let needRefresh = false;
  for (const job of (jobs || [])) {
    cur.add(job.id);
    const card = document.querySelector(`.job[data-job-id="${CSS.escape(job.id)}"]`);
    if (card) {
      const oldToggle = card.querySelector(".sprint-toggle");
      const sprint = oldToggle
        ? { count: Number(oldToggle.dataset.kids || 0), open: oldToggle.getAttribute("aria-expanded") === "true" }
        : null;
      const tmp = document.createElement("div");
      tmp.innerHTML = renderJobCard(job, now, sprint).trim();
      const fresh = tmp.firstElementChild;
      if (fresh) card.replaceWith(fresh);
    } else {
      needRefresh = true;
    }
  }
  if (state.runningIds) {
    for (const id of state.runningIds) {
      if (!cur.has(id)) { needRefresh = true; break; }
    }
  }
  state.runningIds = cur;
  if (needRefresh) loadJobs(state.page);
}

function renderJobCard(job, now, sprint) {
  const payload = job.payload || {};
  const progress = job.progress || {};
  const percent = Math.max(0, Math.min(100, Number(progress.percent || 0)));
  const topValue = payload.top || 1000;
  const rowsText = progress.rowsFetched ? ` · ${progress.rowsFetched}/${topValue} rows` : "";
  const pagesText = progress.totalPages ? ` · page ${progress.currentPage}/${progress.totalPages}` : "";
  const statusClass = job.status === "completed" ? "ok" : job.status === "failed" ? "fail" : job.status === "waiting" ? "pending" : "run";
  const errorReason = job.status === "failed" && job.stderr ? lastLine(job.stderr) : "";
  const url = normalizeTaskUrl(payload.url);
  const officialUrl = withDomain(url, DOMAIN.OFFICIAL);
  const mirrorUrl = withDomain(url, DOMAIN.MIRROR);
  const jobName = job.name || payload.name || payload.resourceId || job.id;
  const rid = payload.resourceId ? String(payload.resourceId) : "";
  const activityEnd = payload.activityEnd;
  const activityStart = payload.activityStart;
  const sprintChild = !!payload.sprintIndex && !!payload.parentJobId;
  const endDate = activityEnd ? new Date(String(activityEnd).replace(" ", "T") + "+08:00") : null;
  const isExpired = endDate && endDate <= new Date(now - 86400000);
  const expiredClass = isExpired ? " expired" : "";
  const startDate = activityStart ? new Date(String(activityStart).replace(" ", "T") + "+08:00") : null;
  const notStarted = !!startDate && startDate.getTime() > now;
  const preStartLabel = notStarted && job.status !== "running" && job.status !== "queued";
  const statusZh = preStartLabel ? "未开始" : ({ completed: "执行成功", running: "运行中", queued: "排队中", waiting: "待抓取", failed: "失败" }[job.status] || job.status);
  const snapshotTs = job.latestSnapshot;
  const actRange = activityStart || activityEnd ? `${activityStart || "—"} ~ ${activityEnd || "—"}` : "";
  const actLabel = sprintChild ? "轮次" : "活动";
  const showProgress = job.status === "running" || job.status === "queued" || job.status === "waiting";
  let countdownText = "", countdownCls = "job-countdown";
  if (notStarted && startDate) {
    const dt = startDate - now;
    const d = Math.floor(dt / 864e5);
    const h = Math.floor((dt % 864e5) / 36e5);
    const m = Math.floor((dt % 36e5) / 6e4);
    countdownText = d > 0 ? `距开始 ${d}d ${h}h` : h > 0 ? `距开始 ${h}h ${m}m` : `距开始 ${m}m`;
    countdownCls += " pre";
  } else if (endDate) {
    const diff = endDate - now;
    if (diff > 0) {
      if (diff <= 864e5) countdownCls += " urgent";
      const d = Math.floor(diff / 864e5);
      const h = Math.floor((diff % 864e5) / 36e5);
      const m = Math.floor((diff % 36e5) / 6e4);
      countdownText = d > 0 ? `剩余 ${d}d ${h}h` : h > 0 ? `剩余 ${h}h ${m}m` : `剩余 ${m}m`;
    } else if (diff > -864e5) {
      countdownText = "已结束";
      countdownCls += " ended";
    }
  }
  const sprintToggle = sprint && sprint.count
    ? `<div class="job-sprint"><button class="sprint-toggle" type="button" title="展开/收起轮次任务" aria-expanded="${sprint.open ? "true" : "false"}" aria-controls="sprint-kids-${escapeHtml(job.id)}" data-kids="${sprint.count}"><span class="st-action"><span class="st-arrow${sprint.open ? " open" : ""}"><svg class="i i-xs" aria-hidden="true"><use href="#i-chevron-right"/></svg></span><span class="st-text"><span class="st-label">${sprint.open ? "收起" : "展开"}</span> <span class="sprint-count">${sprint.count}</span> 个轮次</span></span></button></div>`
    : "";
  return `
      <article class="job ${statusClass}${expiredClass}" data-job-id="${escapeHtml(job.id)}">
        <div class="job-main">
          <div class="job-title-row">
            <span class="job-name" data-preview="${escapeHtml(job.id)}">${escapeHtml(String(jobName))}</span>
            ${payload.sprintIndex ? `<span class="sprint-badge" title="轮次任务">S${escapeHtml(String(payload.sprintIndex))}</span>` : ""}
            ${rid ? `<span class="job-rid">#${escapeHtml(rid)}</span>` : ""}
          </div>
          <div class="job-meta">
            ${actRange ? `<span class="job-time"><svg class="i" aria-hidden="true"><use href="#i-clock"/></svg>${escapeHtml(actLabel)} ${escapeHtml(actRange)}</span>` : ""}
            ${countdownText ? `<span class="${countdownCls}">${escapeHtml(countdownText)}</span>` : ""}
            ${isExpired ? `<span class="job-expired-tag">已到期</span>` : ""}
            ${sprintChild ? "" : `<span class="job-urls">${url ? `<a class="job-link" href="${escapeHtml(officialUrl)}" target="_blank" rel="noopener">官网<svg class="i i-xs" aria-hidden="true"><use href="#i-external"/></svg></a><a class="job-link" href="${escapeHtml(mirrorUrl)}" target="_blank" rel="noopener">国内<svg class="i i-xs" aria-hidden="true"><use href="#i-external"/></svg></a>` : `<span class="muted">无 URL</span>`}</span>`}
          </div>
          <div class="job-state">
            <span class="job-status"><span class="st-dot" aria-hidden="true"></span>${escapeHtml(statusZh)}</span>
            ${job.finishedAt && !preStartLabel ? `<span class="job-finished">${escapeHtml(fmtTime(job.finishedAt))}</span>` : ""}
            ${snapshotTs ? `<span class="job-snapshot">数据时间 <b>${escapeHtml(fmtSnapshotTs(snapshotTs))}</b> 北京时间</span>` : ""}
          </div>
        </div>
        <div class="job-actions">
          ${job.status === "running" || job.status === "queued"
            ? `<button class="danger" type="button" data-kill="${escapeHtml(job.id)}">终止</button>`
            : `<button class="act-run" type="button" data-rerun="${escapeHtml(job.id)}">执行</button>`
          }
          <button type="button" data-rename="${escapeHtml(job.id)}">配置</button>
          <button class="danger" type="button" data-delete="${escapeHtml(job.id)}">删除</button>
        </div>
        ${showProgress ? `<div class="job-progress">
          <div class="jp-line">
            <span>${escapeHtml(progress.label || "等待进度")}${escapeHtml(pagesText)}${escapeHtml(rowsText)}</span>
            <b>${escapeHtml(percent)}%</b>
          </div>
          <div class="jp-track"><i style="width:${percent}%"></i></div>
        </div>` : ""}
        ${errorReason ? `<div class="job-error">${escapeHtml(errorReason)}</div>` : ""}
        ${job.stderr ? `<details class="stderr"><summary>详情</summary><pre>${escapeHtml(job.stderr.slice(-900))}</pre></details>` : ""}
        ${sprintToggle}
      </article>
    `;
}

function renderJobs(jobs) {
  const { total } = state;
  $("#jobCount").textContent = `${total}`;
  const jl = $("#jobList");
  const now = Date.now();
  if (!state._sprintOpen) state._sprintOpen = new Set();
  jl.innerHTML = jobs.map((job) => {
    const kids = Array.isArray(job.sprintChildren) ? job.sprintChildren : [];
    if (!kids.length) return renderJobCard(job, now);
    const anyActive = kids.some((k) => k.status === "running" || k.status === "queued");
    const open = state._sprintOpen.has(job.id) || anyActive;
    const card = renderJobCard(job, now, { count: kids.length, open });
    return `<div class="sprint-group" data-parent="${escapeHtml(job.id)}">${card}<div class="sprint-kids" id="sprint-kids-${escapeHtml(job.id)}"${open ? "" : " hidden"}>${kids.map((k) => renderJobCard(k, now)).join("")}</div></div>`;
  }).join("") || `<div class="empty box">没有任务。</div>`;

  renderPagination();
}

$("#jobList").addEventListener("click", (event) => {
  const btn = event.target.closest(".sprint-toggle");
  if (!btn) return;
  const group = btn.closest(".sprint-group");
  const kids = group ? group.querySelector(".sprint-kids") : null;
  if (!kids) return;
  if (!state._sprintOpen) state._sprintOpen = new Set();
  const pid = group.dataset.parent || "";
  const nextOpen = kids.hasAttribute("hidden");
  kids.toggleAttribute("hidden", !nextOpen);
  btn.setAttribute("aria-expanded", nextOpen ? "true" : "false");
  const arrow = btn.querySelector(".st-arrow");
  if (arrow) arrow.classList.toggle("open", nextOpen);
  const label = btn.querySelector(".st-label");
  if (label) label.textContent = nextOpen ? "收起" : "展开";
  if (pid) {
    if (nextOpen) state._sprintOpen.add(pid);
    else state._sprintOpen.delete(pid);
  }
});

function renderPagination() {
  const { page, totalPages, total } = state;
  let existing = $("#pagination");
  if (!existing) {
    existing = document.createElement("div");
    existing.id = "pagination";
    existing.className = "pagination";
    $("#jobList").after(existing);
  }

  if (totalPages <= 1 && total <= state.perPage) {
    existing.innerHTML = `<span class="page-info">共 ${total} 条</span>`;
    return;
  }

  const pages = paginationRange(page, totalPages, 2);
  const iconButton = (target, icon, label, disabled) =>
    `<button data-page="${target}" title="${label}" aria-label="${label}" ${disabled ? "disabled" : ""}><svg class="i" aria-hidden="true"><use href="#${icon}"/></svg></button>`;
  let html = `<span class="page-info">共 ${total} 条 · 第 ${page}/${totalPages} 页</span><div class="page-buttons">`;
  html += iconButton(1, "i-chevrons-left", "第一页", page <= 1);
  html += iconButton(page - 1, "i-chevron-left", "上一页", page <= 1);
  for (const p of pages) {
    if (p === null) {
      html += `<span class="page-ellipsis">…</span>`;
    } else {
      const active = p === page;
      html += `<button class="${active ? "active" : ""}" data-page="${p}" ${active ? 'aria-current="page"' : ""}>${p}</button>`;
    }
  }
  html += iconButton(page + 1, "i-chevron-right", "下一页", page >= totalPages);
  html += iconButton(totalPages, "i-chevrons-right", "最后一页", page >= totalPages);
  html += "</div>";
  existing.innerHTML = html;

  existing.querySelectorAll("[data-page]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const p = parseInt(btn.dataset.page, 10);
      if (p && p !== state.page) goToPage(p);
    });
  });
}

function paginationRange(current, total, around) {
  if (total <= 7) {
    return Array.from({ length: total }, (_, i) => i + 1);
  }
  const set = new Set();
  set.add(1);
  for (let i = Math.max(2, current - around); i <= Math.min(total - 1, current + around); i++) {
    set.add(i);
  }
  set.add(total);
  const sorted = [...set].sort((a, b) => a - b);
  const result = [];
  let prev = 0;
  for (const p of sorted) {
    if (p - prev > 1) result.push(null);
    result.push(p);
    prev = p;
  }
  return result;
}

async function goToPage(page) {
  if (page < 1 || page > state.totalPages) return;
  state.page = page;
  await loadJobs(page);
}

function buildSuggestions(entries) {
  state._cacheMap = {};
  const el = $("#urlSuggestions");
  if (!entries.length) { el.innerHTML = ""; return; }
  el.innerHTML = entries.map((e) => {
    const url = e.url || "";
    state._cacheMap[url] = e;
    const ids = (e.candidates || []).map((c) => String(typeof c === "object" ? (c.resourceId || c) : c)).join(", ");
    const title = e.title || "";
    const label = `${title ? title + " — " : ""}${ids}`;
    return `<div class="suggestion-row">
      <button class="suggestion-item" type="button" data-url="${escapeHtml(url)}">
        <span class="si-label">${escapeHtml(label)}</span>
        <span class="si-url">${escapeHtml(url)}</span>
      </button>
      <button class="suggestion-del" type="button" data-key="${escapeHtml(e.key || url)}" title="删除" aria-label="删除"><svg class="i i-sm" aria-hidden="true"><use href="#i-x"/></svg></button>
    </div>`;
  }).join("");
  el.querySelectorAll(".suggestion-item").forEach((btn) => {
    btn.addEventListener("click", () => {
      const url = btn.dataset.url;
      $("#urlInput").value = url;
      el.style.display = "none";
      showCachedDiscovery(url);
    });
  });
  el.querySelectorAll(".suggestion-del").forEach((btn) => {
    btn.addEventListener("click", async (e) => {
      e.stopPropagation();
      const key = btn.dataset.key;
      try {
        await api(`/api/discover/cache/${encodeURIComponent(key)}`, { method: "DELETE" });
        const row = btn.closest(".suggestion-row");
        if (row) row.remove();
        if (!el.children.length) el.style.display = "none";
      } catch (err) {
        alert("删除失败: " + err.message);
      }
    });
  });
}

function showCachedDiscovery(url) {
  const entry = state._cacheMap?.[url];
  const el = $("#discoveryResults");
  if (!entry) {
    el.innerHTML = `<div class="empty box">没有缓存的发现结果，请点击"发现 resourceId"。</div>`;
    return;
  }
  state.currentUrl = url;
  state.discoveredActivityEnd = entry.activityEnd || null;
  state.discoveredActivityStart = entry.activityStart || null;
  const inferred = inferFromUrl(url);
  state.discoveredMarket = inferred.market;
  state.discoveredSymbol = inferred.symbol;
  const rawCandidates = entry.candidates || [];
  const jobs = state._jobs || [];
  const existingJobs = new Map();
  for (const job of jobs) {
    const rid = job.payload?.resourceId;
    if (rid) existingJobs.set(String(rid).trim(), job.name || job.payload?.name || "");
  }
  const candidates = rawCandidates.map((c) => {
    const rid = String(typeof c === "object" ? (c.resourceId || c) : c);
    const jobName = existingJobs.get(rid);
    return { resourceId: rid, hasJob: jobName !== undefined, jobName: jobName || "" };
  });
  renderDiscoveryCards({ candidates, title: entry.title }, inferred);
}

async function loadSuggestions() {
  try {
    const data = await api("/api/discover/cache");
    buildSuggestions(data.entries || []);
  } catch {
    // silently ignore
  }
}

async function loadJobs(page) {
  const params = new URLSearchParams();
  if (page) params.set("page", page);
  if (state.filterMarket) params.set("market", state.filterMarket);
  if (state.filterSearch) params.set("search", state.filterSearch);
  if (state.filterActive) params.set("active", "true");
  const payload = await api(`/api/jobs?${params}`);
  state._jobs = payload.jobs || [];
  state.page = payload.pagination?.page ?? 1;
  state.totalPages = payload.pagination?.totalPages ?? 1;
  state.total = payload.pagination?.total ?? 0;
  renderJobs(state._jobs);
}

function findJobById(id) {
  for (const j of state._jobs || []) {
    if (j.id === id) return j;
    for (const k of (j.sprintChildren || [])) { if (k.id === id) return k; }
  }
  return null;
}

function bind() {
  $("#discoverBtn").addEventListener("click", discoverResourceIds);
  $("#urlInput").addEventListener("keydown", (e) => {
    if (e.key === "Enter") {
      e.preventDefault();
      discoverResourceIds();
    }
  });
  $("#urlInput").addEventListener("focus", () => {
    const suggestions = $("#urlSuggestions");
    if (suggestions.children.length) suggestions.style.display = "flex";
  });
  $("#urlInput").addEventListener("blur", () => {
    setTimeout(() => { $("#urlSuggestions").style.display = "none"; }, 200);
  });
  $("#urlInput").addEventListener("input", () => {
    const suggestions = $("#urlSuggestions");
    if (suggestions.children.length) suggestions.style.display = "flex";
  });

  // Filter: market
  document.querySelectorAll("#marketFilter .filter-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll("#marketFilter .filter-btn").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      state.filterMarket = btn.dataset.market;
      state.page = 1;
      loadJobs(state.page);
    });
  });

  // Filter: active (未到期)
  document.getElementById("activeFilter").addEventListener("change", () => {
    state.filterActive = document.getElementById("activeFilter").checked;
    state.page = 1;
    loadJobs(state.page);
  });

  // Filter: search on Enter
  $("#searchInput").addEventListener("keydown", (e) => {
    if (e.key === "Enter") {
      state.filterSearch = e.target.value.trim();
      state.page = 1;
      loadJobs(state.page);
    }
  });

  // Event delegation for job list actions
  
$("#jobList").addEventListener("click", (e) => {
    const btn = e.target.closest("[data-preview],[data-rerun],[data-kill],[data-rename],[data-delete]");
    if (!btn) return;
    const id = btn.dataset.preview || btn.dataset.rerun || btn.dataset.kill || btn.dataset.rename || btn.dataset.delete;
    if (btn.dataset.preview) {
      window.open(`/preview.html?job=${id}`, "_blank");
    } else if (btn.dataset.rerun) {
      const job = findJobById(id);
      if (!job) return;
      const p = job.payload || {};
      startScrapeJob(p.resourceId, p.market, p.symbol, p.url, p.activityEnd, p.activityStart, p.top, true, state.page);
    } else if (btn.dataset.kill) {
      if (!confirm("确认终止此任务？")) return;
      api(`/api/jobs/${id}/kill`, { method: "POST" }).catch(err => alert(`终止失败：${err.message}`));
    } else if (btn.dataset.rename) {
      const job = findJobById(id);
      if (!job) return;
      openEditModal(job);
    } else if (btn.dataset.delete) {
      if (!confirm("确认删除此任务？")) return;
      api(`/api/jobs/${id}`, { method: "DELETE" }).then(() => loadJobs(state.page)).catch(err => alert(`删除失败：${err.message}`));
    }
  });
}

async function boot() {
  bind();
  try {
    await loadJobs();
  } catch (error) {
    $("#jobList").innerHTML = `<div class="empty box">${escapeHtml(error.message)}</div>`;
  }
  loadSuggestions();

  function openEventStream() {
    if (state.eventSource) return;
    const es = new EventSource("/api/jobs/events");
    es.onmessage = (ev) => {
      try { applyJobSnapshot(JSON.parse(ev.data)); } catch (e) { console.warn("SSE parse error:", e); }
    };
    es.onerror = () => { /* browser auto-reconnects */ };
    state.eventSource = es;
  }
  function closeEventStream() {
    if (state.eventSource) { state.eventSource.close(); state.eventSource = null; }
  }
  function startFallback() {
    if (state.fallbackTimer) return;
    state.fallbackTimer = setInterval(() => { loadJobs(state.page).catch(() => {}); }, 30000);
  }
  function stopFallback() {
    if (state.fallbackTimer) { clearInterval(state.fallbackTimer); state.fallbackTimer = null; }
  }
  openEventStream();
  startFallback();

  document.addEventListener("visibilitychange", () => {
    if (document.hidden) {
      closeEventStream();
      stopFallback();
    } else {
      loadJobs(state.page).catch(err => console.warn("resume error:", err));
      openEventStream();
      startFallback();
    }
  });
}

boot().catch((error) => {
  document.body.innerHTML = `<pre style="padding:24px;color:#f8f2df;background:#151515;min-height:100vh">${escapeHtml(error.stack || error.message)}</pre>`;
});
