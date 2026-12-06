// Elasticsearch 控制台：索引、文档、q 检索与原始 query DSL。
// 文档列表支持分页；健康度来自后端 cluster_health（单节点 + 副本 > 0 时才是 yellow）。
import { api, qs } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { bindDemo, demoButtons } from "../assets/demo.js";
import {
  confirmDialog, emptyState, esc, formatNumber, openDrawer, openModal, showError,
  spinner, toast,
} from "../assets/ui.js";

const PAGE_SIZES = [10, 20, 50, 100];

const state = {
  root: null, ctx: null, indices: [], index: "", hits: [], total: 0, q: "",
  page: 0, pageSize: 20, loading: false,
};

export async function render(root, ctx) {
  state.root = root; state.ctx = ctx;
  const data = await api.get("/api/es/overview");
  state.indices = data.indexList || [];
  if (!state.index || !state.indices.some((item) => item.name === state.index)) {
    state.index = state.indices[0]?.name || "";
    state.page = 0;
  }
  drawFrame(data);
  await loadDocuments();
  return { refresh: () => render(root, ctx), title: "Elasticsearch" };
}

function healthMeta(overview) {
  const status = overview.health || "green";
  if (status === "green") {
    return { color: "var(--success)", label: "green", detail: overview.healthDetail || "主分片全部可用" };
  }
  if (status === "yellow") {
    return { color: "var(--warning)", label: "yellow", detail: overview.healthDetail || "存在未分配副本分片" };
  }
  return { color: "var(--danger)", label: status, detail: overview.healthDetail || "存在不可用主分片" };
}

function drawFrame(overview) {
  const root = state.root;
  const health = healthMeta(overview);
  root.innerHTML = `
    <div class="page-head">
      <div><h1 class="page-title">Elasticsearch</h1>
        <p class="page-sub">索引 / 文档 / 检索 · 单节点兼容子集</p></div>
      <div class="actions">
        ${demoButtons()}
        <button class="btn" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
        <button class="btn" data-dsl ${state.index ? "" : "disabled"}>${icon("file-code", 16)} DSL 查询</button>
        <button class="btn btn-primary" data-create>${icon("plus", 16)} 新建索引</button>
      </div>
    </div>
    <div class="stat-grid">
      <div class="stat"><div class="stat-top"><span class="stat-label">索引</span><span class="stat-icon">${icon("layers", 17)}</span></div>
        <div class="stat-value">${overview.indices}</div><div class="stat-hint">单节点</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">文档</span><span class="stat-icon">${icon("file-text", 17)}</span></div>
        <div class="stat-value">${formatNumber(overview.documents)}</div><div class="stat-hint">全部索引</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">占用</span><span class="stat-icon">${icon("hard-drive", 17)}</span></div>
        <div class="stat-value" style="font-size:18px">${formatSize(overview.size)}</div><div class="stat-hint">es.db</div></div>
      <div class="stat" title="${esc(health.detail)}"><div class="stat-top"><span class="stat-label">健康</span><span class="stat-icon">${icon("activity", 17)}</span></div>
        <div class="stat-value" style="color:${health.color};font-size:20px">${esc(health.label)}</div>
        <div class="stat-hint" style="white-space:normal">${esc(health.detail)}</div>
        ${overview.health === "green" ? "" : `<button class="btn btn-sm" data-fix-health style="margin-top:6px">${icon("zap", 14)} 改为 0 副本</button>`}
      </div>
    </div>
    <div class="split stretch">
      <div class="card"><div class="card-head"><h2 class="card-title">索引</h2>
        <span class="card-meta">${state.indices.length} 个</span></div>
        <div id="es-index-list" class="list"></div></div>
      <div class="card">
        <div class="card-head"><div><h2 class="card-title">${esc(state.index || "未选择索引")}</h2>
          <p class="card-sub">q 走 query_string；复杂查询用 DSL</p></div>
          <div class="actions">
            <button class="btn" data-new-doc ${state.index ? "" : "disabled"}>${icon("plus", 15)} 新建文档</button>
            <button class="btn btn-danger" data-drop ${state.index ? "" : "disabled"}>${icon("trash-2", 15)} 删除索引</button>
          </div></div>
        <div class="toolbar">
          <div class="search-box" style="max-width:none;flex:1">${icon("search", 15)}
            <input class="input" id="es-q" value="${esc(state.q)}" placeholder="全文检索，例如 higgs"></div>
          <button class="btn" data-search>${icon("play", 15)} 检索</button>
        </div>
        <div class="table-wrap"><table class="table">
          <thead><tr><th>_id</th><th>_source</th><th class="actions-cell">操作</th></tr></thead>
          <tbody id="es-rows"></tbody></table></div>
        <div id="es-empty"></div>
        <div class="pager" id="es-pager"></div>
      </div>
    </div>`;
  root.querySelector("[data-refresh]").addEventListener("click", () => render(state.root, state.ctx));
  root.querySelector("[data-create]").addEventListener("click", createIndex);
  root.querySelector("[data-dsl]").addEventListener("click", dslSearch);
  root.querySelector("[data-drop]").addEventListener("click", dropIndex);
  root.querySelector("[data-new-doc]").addEventListener("click", () => editDoc(null));
  root.querySelector("[data-search]").addEventListener("click", () => {
    state.q = root.querySelector("#es-q").value.trim();
    state.page = 0;
    loadDocuments();
  });
  root.querySelector("#es-q").addEventListener("keydown", (event) => {
    if (event.key === "Enter") {
      state.q = event.target.value.trim();
      state.page = 0;
      loadDocuments();
    }
  });
  drawIndexList();
  bindDemo(root, "es", { onChange: () => render(state.root, state.ctx) });
  const fixHealth = root.querySelector("[data-fix-health]");
  if (fixHealth) fixHealth.addEventListener("click", () => repairHealth(fixHealth));
}

async function repairHealth(button) {
  const targets = state.indices.filter((item) => item.health === "yellow");
  if (!targets.length) return;
  button.disabled = true;
  try {
    for (const item of targets) {
      await api.put("/api/es/index", {
        name: item.name,
        settings: { number_of_replicas: 0 },
      });
    }
    toast(`已把 ${targets.length} 个索引改为 0 副本`, "success");
    await render(state.root, state.ctx);
  } catch (error) {
    showError(error);
    button.disabled = false;
  }
}

function drawIndexList() {
  const holder = document.getElementById("es-index-list");
  if (!holder) return;
  holder.innerHTML = state.indices.map((item) => `
    <button class="list-item ${item.name === state.index ? "active" : ""}" data-index="${esc(item.name)}">
      <span class="icon">${icon("layers", 16)}</span><span class="list-label">${esc(item.name)}</span>
      <span class="list-badge">${item.docs ?? item["docs.count"] ?? 0}</span></button>`).join("")
    || `<div class="list-empty">没有索引</div>`;
  holder.querySelectorAll("[data-index]").forEach((node) => {
    node.addEventListener("click", async () => {
      state.index = node.dataset.index;
      state.page = 0;
      drawIndexList();
      await loadDocuments();
    });
  });
}

async function loadDocuments() {
  const rows = document.getElementById("es-rows");
  const empty = document.getElementById("es-empty");
  const pager = document.getElementById("es-pager");
  if (!rows) return;
  if (!state.index) {
    rows.innerHTML = "";
    if (pager) pager.innerHTML = "";
    if (empty) {
      empty.innerHTML = emptyState({
        iconName: "layers",
        title: "先新建一个索引",
        text: "控制台会直接建在 data/es.db 里；新建索引默认 0 副本，单节点健康度为 green。",
        action: `<button class="btn btn-primary" data-empty-create>${icon("plus", 15)} 新建索引</button>`,
      });
      const button = empty.querySelector("[data-empty-create]");
      if (button) button.addEventListener("click", createIndex);
    }
    return;
  }
  state.loading = true;
  rows.innerHTML = `<tr><td colspan="3">${spinner("检索中…")}</td></tr>`;
  if (pager) pager.innerHTML = "";
  try {
    const data = await api.get(`/api/es/documents${qs({
      index: state.index, q: state.q, from: state.page * state.pageSize,
      size: state.pageSize,
    })}`);
    state.hits = data.hits || [];
    state.total = Number(data.total) || 0;
    const pages = Math.max(1, Math.ceil(state.total / state.pageSize));
    if (state.page >= pages) {
      state.page = pages - 1;
      return loadDocuments();
    }
    rows.innerHTML = state.hits.map((hit, index) => `
      <tr class="row-click" data-hit="${index}">
        <td class="mono">${esc(hit._id)}</td>
        <td class="mono muted" style="max-width:620px;overflow:hidden;text-overflow:ellipsis">${esc(JSON.stringify(hit._source || {}))}</td>
        <td class="actions-cell">
          <button class="icon-btn" data-edit="${index}" title="编辑">${icon("pen-line", 16)}</button>
          <button class="icon-btn danger" data-del="${index}" title="删除">${icon("trash-2", 16)}</button>
        </td></tr>`).join("");
    rows.querySelectorAll("[data-hit]").forEach((row) => {
      row.addEventListener("click", (event) => {
        if (event.target.closest("button")) return;
        showDoc(state.hits[Number(row.dataset.hit)]);
      });
    });
    rows.querySelectorAll("[data-edit]").forEach((node) => {
      node.addEventListener("click", (event) => { event.stopPropagation(); editDoc(state.hits[Number(node.dataset.edit)]); });
    });
    rows.querySelectorAll("[data-del]").forEach((node) => {
      node.addEventListener("click", (event) => { event.stopPropagation(); deleteDoc(state.hits[Number(node.dataset.del)]); });
    });
    if (empty) empty.innerHTML = state.hits.length ? "" : emptyState({
      iconName: "search", title: "没有命中",
      text: state.q ? `关键词 ${state.q} 没有结果。` : "索引还是空的，点右上角新建文档或直接 PUT 一条。",
    });
    drawPager(pages);
  } catch (error) {
    rows.innerHTML = "";
    showError(error);
  } finally {
    state.loading = false;
  }
}

function drawPager(pages) {
  const pager = document.getElementById("es-pager");
  if (!pager) return;
  const total = state.total;
  const page = state.page;
  pager.innerHTML = `
    <div class="pager-info muted">
      共 ${formatNumber(total)} 条 · 第 ${page + 1} / ${pages} 页
    </div>
    <div class="pager-actions">
      <select class="select select-sm" id="es-page-size" title="每页条数">
        ${PAGE_SIZES.map((size) => `<option value="${size}" ${state.pageSize === size ? "selected" : ""}>${size} 条/页</option>`).join("")}
      </select>
      <button class="btn btn-sm" data-page="first" ${page <= 0 ? "disabled" : ""} title="第一页">${icon("chevron-left", 14)}${icon("chevron-left", 14)}</button>
      <button class="btn btn-sm" data-page="prev" ${page <= 0 ? "disabled" : ""}>${icon("chevron-left", 14)} 上一页</button>
      <button class="btn btn-sm" data-page="next" ${page >= pages - 1 ? "disabled" : ""}>下一页 ${icon("chevron-right", 14)}</button>
      <button class="btn btn-sm" data-page="last" ${page >= pages - 1 ? "disabled" : ""} title="最后一页">${icon("chevron-right", 14)}${icon("chevron-right", 14)}</button>
    </div>`;
  pager.querySelectorAll("[data-page]").forEach((node) => {
    node.addEventListener("click", () => {
      const action = node.dataset.page;
      if (action === "first") state.page = 0;
      else if (action === "prev") state.page = Math.max(0, state.page - 1);
      else if (action === "next") state.page = Math.min(pages - 1, state.page + 1);
      else if (action === "last") state.page = pages - 1;
      loadDocuments();
    });
  });
  const sizeSelect = pager.querySelector("#es-page-size");
  if (sizeSelect) {
    sizeSelect.addEventListener("change", () => {
      state.pageSize = Number(sizeSelect.value) || 20;
      state.page = 0;
      loadDocuments();
    });
  }
}

function showDoc(hit) {
  openDrawer({
    title: `_id ${hit._id}`, subtitle: state.index,
    body: `<pre class="preview-box" style="margin:0;white-space:pre-wrap">${esc(JSON.stringify(hit, null, 2))}</pre>`,
    footer: `<button class="btn" data-close>关闭</button>`,
  });
}

function editDoc(hit) {
  if (!state.index) {
    toast("请先在左侧选择或新建一个索引", "warning");
    createIndex();
    return;
  }
  const isEdit = Boolean(hit);
  const text = hit
    ? JSON.stringify(hit._source || {}, null, 2)
    : '{\n  "title": "示例标题",\n  "content": "这是一条示例文档",\n  "tags": ["demo"]\n}';
  const modal = openModal({
    title: isEdit ? "编辑文档" : "新建文档", wide: true,
    body: `<div class="form-grid">
      <div class="field"><label>索引</label><input class="input" value="${esc(state.index)}" disabled></div>
      <div class="field"><label>_id</label><input class="input" id="es-doc-id" value="${esc(hit?._id || "")}" ${isEdit ? "disabled" : ""} placeholder="留空自动生成"></div>
      <div class="field full"><label>_source JSON</label><textarea class="textarea" id="es-source" style="min-height:340px">${esc(text)}</textarea></div></div>`,
    footer: `<button class="btn" data-close>取消</button><button class="btn btn-primary" data-submit>${icon("save", 15)} 保存</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          const source = JSON.parse(m.body.querySelector("#es-source").value);
          await api.post("/api/es/documents", {
            index: state.index,
            id: m.body.querySelector("#es-doc-id").value.trim(),
            source,
          });
          modal.close();
          toast("已保存", "success");
          state.page = 0;
          await loadDocuments();
        } catch (error) { showError(error); }
      });
    },
  });
}

async function deleteDoc(hit) {
  if (!await confirmDialog({ title: "删除文档", message: `删除 ${state.index}/${hit._id}？`, confirmText: "删除", danger: true })) return;
  try {
    await api.del(`/api/es/document${qs({ index: state.index, id: hit._id })}`);
    toast("已删除", "success");
    await loadDocuments();
  } catch (error) { showError(error); }
}

function createIndex() {
  const modal = openModal({
    title: "新建索引",
    body: `<div class="form-grid">
      <div class="field full"><label>索引名</label><input class="input" id="es-name" placeholder="demo-notes" autocomplete="off">
        <span class="hint">小写字母/数字/连字符；控制台默认 0 副本，单节点下健康度为 green。</span></div></div>`,
    footer: `<button class="btn" data-close>取消</button><button class="btn btn-primary" data-submit>创建</button>`,
    onMount: (m) => {
      const submit = async () => {
        try {
          const name = m.body.querySelector("#es-name").value.trim();
          if (!name) { toast("请输入索引名", "warning"); return; }
          await api.post("/api/es/indices", { name });
          modal.close();
          state.index = name;
          state.page = 0;
          await render(state.root, state.ctx);
          toast("索引已创建", "success");
        } catch (error) { showError(error); }
      };
      m.footer.querySelector("[data-submit]").addEventListener("click", submit);
      const input = m.body.querySelector("#es-name");
      input.addEventListener("keydown", (event) => {
        if (event.key === "Enter") submit();
      });
      input.focus();
    },
  });
}

async function dropIndex() {
  if (!state.index) return;
  if (!await confirmDialog({ title: "删除索引", message: `删除 ${state.index} 及全部文档？`, confirmText: "删除", danger: true })) return;
  try {
    await api.del(`/api/es/indices${qs({ name: state.index })}`);
    state.index = "";
    await render(state.root, state.ctx);
    toast("索引已删除", "success");
  } catch (error) { showError(error); }
}

function dslSearch() {
  if (!state.index) {
    toast("请先在左侧选择或新建一个索引", "warning");
    return;
  }
  const modal = openModal({
    title: "DSL 查询", wide: true,
    body: `<div class="field"><label>索引</label><input class="input" value="${esc(state.index)}" disabled></div>
      <div class="field"><label>query DSL（JSON）</label>
      <textarea class="textarea" id="es-dsl" style="min-height:340px">${esc('{\n  "query": {"match_all": {}},\n  "size": 20\n}')}</textarea></div>`,
    footer: `<button class="btn" data-close>取消</button><button class="btn btn-primary" data-run>${icon("play", 15)} 执行</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-run]").addEventListener("click", async () => {
        try {
          const body = JSON.parse(m.body.querySelector("#es-dsl").value);
          const result = await api.post("/api/es/search", { index: state.index, body });
          modal.close();
          const hits = result.hits?.hits || [];
          openModal({
            title: `DSL 结果（${hits.length} 条）`, wide: true,
            body: `<pre class="preview-box" style="margin:0;white-space:pre-wrap;max-height:60vh">${esc(JSON.stringify(result, null, 2))}</pre>`,
            footer: `<button class="btn" data-close>关闭</button>`,
          });
        } catch (error) { showError(error); }
      });
    },
  });
}

function formatSize(bytes) {
  const value = Number(bytes) || 0;
  if (value < 1024) return `${value} B`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KB`;
  return `${(value / 1024 / 1024).toFixed(1)} MB`;
}
