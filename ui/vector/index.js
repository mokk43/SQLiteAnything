// Qdrant 控制台：collection 列表、配置、点预览与相似检索。
import { api } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { bindDemo, demoButtons } from "../assets/demo.js";
import { esc, showError, spinner, toast } from "../assets/ui.js";

const state = {
  root: null, ctx: null, collections: [], name: "", detail: null,
  search: null, searching: false,
};

export async function render(root, ctx) {
  state.root = root;
  state.ctx = ctx;
  const data = await api.get("/api/vector/overview");
  state.collections = data.collections || [];
  if (!state.name || !state.collections.some((item) => item.name === state.name)) {
    state.name = state.collections[0]?.name || "";
  }
  drawFrame(data);
  if (state.name) {
    await loadCollection();
  } else {
    const holder = document.getElementById("vector-detail");
    if (holder) {
      holder.innerHTML = `<div class="card"><div class="empty">
        <div class="empty-icon">${icon("database", 24)}</div>
        <h3>还没有 collection</h3>
        <p>先 PUT /collections/{name} 建一个，或用 qdrant-client 写入。</p></div></div>`;
    }
  }
  return {
    refresh: () => render(root, ctx),
    title: "Qdrant",
    subtitle: "向量检索 · REST 兼容子集",
  };
}

// ---------------------------------------------------------------- 工具

function formatBytes(value) {
  const bytes = Number(value) || 0;
  if (bytes < 1024) return `${bytes} B`;
  const units = ["KB", "MB", "GB", "TB"];
  let size = bytes / 1024;
  let index = 0;
  while (size >= 1024 && index < units.length - 1) { size /= 1024; index += 1; }
  return `${size >= 10 ? size.toFixed(1) : size.toFixed(2)} ${units[index]}`;
}

function truncate(value, length = 120) {
  const text = String(value ?? "");
  return text.length > length ? `${text.slice(0, length)}…` : text;
}

function payloadText(payload) {
  if (!payload || Object.keys(payload).length === 0) return "—";
  try {
    return truncate(JSON.stringify(payload));
  } catch {
    return "—";
  }
}

function numberText(value) {
  const number = Number(value);
  return Number.isFinite(number) ? number.toLocaleString("zh-CN") : "0";
}

// ---------------------------------------------------------------- 骨架

function drawFrame(data) {
  const root = state.root;
  const totalPoints = (data.collections || []).reduce(
    (sum, item) => sum + (Number(item.points_count) || 0), 0);
  const dimensions = new Set((data.collections || []).map((item) => item.size));
  root.innerHTML = `
    <div class="page-head">
      <div><h1 class="page-title">Qdrant</h1>
        <p class="page-sub">collection / 点 / 相似检索 · 单文件暴力向量检索子集</p></div>
      <div class="actions">
        ${demoButtons()}
        <button class="btn" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
      </div>
    </div>
    <div class="stat-grid">
      <div class="stat"><div class="stat-top"><span class="stat-label">Collection</span><span class="stat-icon">${icon("database", 17)}</span></div>
        <div class="stat-value">${(data.collections || []).length}</div><div class="stat-hint">单文件命名空间</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">点数</span><span class="stat-icon">${icon("layers", 17)}</span></div>
        <div class="stat-value">${numberText(totalPoints)}</div><div class="stat-hint">全部 collection</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">维度</span><span class="stat-icon">${icon("hash", 17)}</span></div>
        <div class="stat-value" style="font-size:20px">${dimensions.size ? [...dimensions].sort((a, b) => a - b).join(" / ") : "—"}</div><div class="stat-hint">每个 collection 固定维度</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">数据文件</span><span class="stat-icon">${icon("hard-drive", 17)}</span></div>
        <div class="stat-value" style="font-size:18px">${formatBytes(data.dataSize)}</div><div class="stat-hint">${esc(data.dataFile || "vector.db")}</div></div>
    </div>
    <div class="split">
      <div class="card"><div class="card-head"><h2 class="card-title">Collections</h2>
        <span class="card-meta">${state.collections.length} 个</span></div>
        <div id="vector-collection-list" class="list"></div></div>
      <div id="vector-detail">${spinner("读取 collection…")}</div>
    </div>`;
  root.querySelector("[data-refresh]").addEventListener("click", () => render(state.root, state.ctx));
  drawCollectionList();
  bindDemo(root, "vector", { onChange: () => render(state.root, state.ctx) });
}

function drawCollectionList() {
  const holder = document.getElementById("vector-collection-list");
  if (!holder) return;
  holder.innerHTML = state.collections.map((item) => `
    <button class="list-item ${item.name === state.name ? "active" : ""}" data-collection="${esc(item.name)}">
      <span class="icon">${icon("database", 16)}</span>
      <span class="list-label">${esc(item.name)}</span>
      <span class="list-badge">${numberText(item.points_count)}</span></button>`).join("")
    || `<div class="list-empty">还没有 collection；用 Qdrant REST 或 qdrant-client 建一个。</div>`;
  holder.querySelectorAll("[data-collection]").forEach((node) => {
    node.addEventListener("click", async () => {
      state.name = node.dataset.collection;
      state.search = null;
      drawCollectionList();
      await loadCollection();
    });
  });
}

// ---------------------------------------------------------------- 详情

async function loadCollection() {
  const holder = document.getElementById("vector-detail");
  if (!holder) return;
  holder.innerHTML = spinner("读取 collection…");
  try {
    const detail = await api.get(
      `/api/vector/collection?name=${encodeURIComponent(state.name)}`);
    state.detail = detail;
    drawDetail();
  } catch (error) {
    holder.innerHTML = "";
    showError(error);
  }
}

function drawDetail() {
  const holder = document.getElementById("vector-detail");
  const detail = state.detail;
  if (!holder || !detail) return;
  const points = detail.points || [];
  const schemaKeys = Object.keys(detail.payload_schema || {});
  holder.innerHTML = `
    <div class="card">
      <div class="card-head"><div><h2 class="card-title">${esc(detail.name)}</h2>
        <p class="card-sub">距离 ${esc(detail.distance)} · ${numberText(detail.points_count)} 个点</p></div>
        <div class="actions"><span class="badge success">${icon("check", 13)} ${esc(detail.status || "green")}</span></div></div>
      <div class="card-body">
        <dl class="kv">
          <dt>向量维度</dt><dd class="mono">${detail.size}</dd>
          <dt>距离函数</dt><dd>${esc(detail.distance)}</dd>
          <dt>点数 / 向量数</dt><dd class="mono">${numberText(detail.points_count)} / ${numberText(detail.vectors_count)}</dd>
          <dt>索引向量</dt><dd class="mono">0（暴力扫描，无 HNSW）</dd>
          <dt>payload 字段</dt><dd>${schemaKeys.length
            ? schemaKeys.map((key) => `<span class="badge outline" style="margin:0 4px 4px 0">${esc(key)} · ${esc(detail.payload_schema[key].data_type)}</span>`).join("")
            : '<span class="muted">暂无</span>'}</dd>
        </dl>
      </div>
    </div>
    <div class="card">
      <div class="card-head"><div><h2 class="card-title" style="font-size:14px">点预览</h2>
        <p class="card-sub">按 id 升序，最多 100 个；向量只显示前 8 维</p></div>
        <span class="muted" style="font-size:12px">${points.length} / ${numberText(detail.points_count)}</span></div>
      <div class="table-wrap"><table class="table">
        <thead><tr><th>id</th><th>payload</th><th>向量（前 8 维）</th><th>版本</th></tr></thead>
        <tbody>${points.map((point) => `
          <tr><td class="mono">${esc(point.id)}</td>
            <td class="mono">${esc(payloadText(point.payload))}</td>
            <td class="mono">${esc((point.vectorPreview || []).map((value) => Number(value).toFixed(3)).join(", "))}
              <span class="muted">（${point.vectorSize} 维）</span></td>
            <td class="mono">${point.version}</td></tr>`).join("")}</tbody></table></div>
      ${points.length ? "" : `<div class="empty"><div class="empty-icon">${icon("database", 24)}</div>
        <h3>collection 里还没有点</h3><p>用 PUT /collections/${esc(detail.name)}/points 写入。</p></div>`}
    </div>
    <div class="card">
      <div class="card-head"><div><h2 class="card-title" style="font-size:14px">相似检索</h2>
        <p class="card-sub">POST /collections/${esc(detail.name)}/points/search 的同源实现</p></div></div>
      <div class="card-body">
        <div class="form-grid">
          <div class="field full"><label>查询向量（逗号或空格分隔，需要 ${detail.size} 维）</label>
            <input class="input mono" id="vector-query" placeholder="例如 0.1, 0.2, 0.3, 0.4"></div>
          <div class="field"><label>limit</label>
            <input class="input" id="vector-limit" type="number" min="1" max="10000" value="10"></div>
          <div class="field" style="justify-content:flex-end">
            <button class="btn btn-primary" id="vector-search">${icon("search", 15)} 检索</button></div>
        </div>
        <div id="vector-results"></div>
      </div>
    </div>`;
  holder.querySelector("#vector-search").addEventListener("click", runSearch);
  holder.querySelector("#vector-query").addEventListener("keydown", (event) => {
    if (event.key === "Enter") runSearch();
  });
  if (state.search) drawSearchResults();
}

function readQueryVector() {
  const input = document.getElementById("vector-query");
  const raw = input ? input.value.trim() : "";
  if (!raw) return { error: "请输入查询向量" };
  const values = raw.split(/[\s,，]+/).filter(Boolean).map(Number);
  if (values.some((value) => !Number.isFinite(value))) {
    return { error: "查询向量里含有非数字" };
  }
  const size = Number(state.detail?.size) || 0;
  if (values.length !== size) {
    return { error: `向量维度是 ${values.length}，collection 要求 ${size}` };
  }
  return { values };
}

async function runSearch() {
  if (state.searching) return;
  const parsed = readQueryVector();
  if (parsed.error) { toast(parsed.error, "error"); return; }
  const limitInput = document.getElementById("vector-limit");
  const limit = Math.max(1, Math.min(10000, Number(limitInput?.value) || 10));
  const holder = document.getElementById("vector-results");
  if (!holder) return;
  state.searching = true;
  holder.innerHTML = spinner("暴力扫描 collection…");
  try {
    const data = await api.post("/api/vector/search", {
      collection: state.name, vector: parsed.values, limit,
    });
    state.search = data;
    drawSearchResults();
    toast(`命中 ${data.results.length} 条`, "success");
  } catch (error) {
    holder.innerHTML = "";
    showError(error);
  } finally {
    state.searching = false;
  }
}

function drawSearchResults() {
  const holder = document.getElementById("vector-results");
  if (!holder) return;
  const data = state.search;
  if (!data) { holder.innerHTML = ""; return; }
  const results = data.results || [];
  holder.innerHTML = results.length
    ? `<div class="table-wrap" style="margin-top:14px"><table class="table">
        <thead><tr><th>id</th><th>score</th><th>payload</th></tr></thead>
        <tbody>${results.map((item) => `
          <tr><td class="mono">${esc(item.id)}</td>
            <td class="mono">${Number(item.score).toFixed(6)}</td>
            <td class="mono">${esc(payloadText(item.payload))}</td></tr>`).join("")}</tbody></table></div>`
    : `<div class="empty" style="margin-top:14px"><div class="empty-icon">${icon("search", 24)}</div>
        <h3>没有命中</h3><p>换个查询向量，或先把点写进这个 collection。</p></div>`;
}
