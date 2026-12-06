// MongoDB 控制台：库/集合、文档查询与 JSON 增删改。
import { api, qs } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { bindDemo, demoButtons } from "../assets/demo.js";
import {
  confirmDialog, emptyState, esc, formatNumber, openDrawer, openModal, showError,
  spinner, toast,
} from "../assets/ui.js";

const PAGE_SIZES = [10, 20, 50, 100];

const state = {
  root: null, ctx: null, databases: [], db: "", collections: [], collection: "",
  documents: [], total: 0, filter: "{}", page: 0, pageSize: 20,
};

export async function render(root, ctx) {
  state.root = root; state.ctx = ctx;
  const data = await api.get("/api/mongo/overview");
  state.databases = data.databases || [];
  if (!state.db || !state.databases.some((item) => item.name === state.db)) {
    state.db = state.databases.find((item) => !item.empty && item.name !== "admin")?.name || "admin";
  }
  await loadCollections();
  drawFrame();
  await loadDocuments();
  return { refresh: () => render(root, ctx), title: "MongoDB" };
}

async function loadCollections() {
  const data = await api.get(`/api/mongo/collections${qs({ db: state.db })}`);
  state.collections = data.collections || [];
  if (!state.collections.some((item) => item.name === state.collection)) {
    state.collection = state.collections[0]?.name || "";
  }
}

function drawFrame() {
  const root = state.root;
  const dbOptions = state.databases.map((item) =>
    `<option value="${esc(item.name)}" ${item.name === state.db ? "selected" : ""}>${esc(item.name)}${item.empty ? "（空）" : ""}</option>`).join("");
  root.innerHTML = `
    <div class="page-head">
      <div><h1 class="page-title">MongoDB</h1>
        <p class="page-sub">库 / 集合 / 文档 · 直接读写 data/mongodb.db</p></div>
      <div class="actions">
        <select class="select" id="mongo-db" style="min-width:150px">${dbOptions}</select>
        ${demoButtons()}
        <button class="btn" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
        <button class="btn" data-new-collection>${icon("folder-plus", 16)} 新建集合</button>
        <button class="btn btn-primary" data-new-doc>${icon("plus", 16)} 新建文档</button>
      </div>
    </div>
    <div class="stat-grid">
      <div class="stat"><div class="stat-top"><span class="stat-label">数据库</span><span class="stat-icon">${icon("database", 17)}</span></div>
        <div class="stat-value">${state.databases.length}</div><div class="stat-hint">${esc(state.db)}</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">集合</span><span class="stat-icon">${icon("layers", 17)}</span></div>
        <div class="stat-value" id="mongo-collections">${state.collections.length}</div><div class="stat-hint">当前库</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">文档</span><span class="stat-icon">${icon("file-text", 17)}</span></div>
        <div class="stat-value" id="mongo-docs">—</div><div class="stat-hint">当前集合</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">数据文件</span><span class="stat-icon">${icon("hard-drive", 17)}</span></div>
        <div class="stat-value" style="font-size:18px">mongodb.db</div><div class="stat-hint">WAL 单文件</div></div>
    </div>
    <div class="split stretch">
      <div class="card">
        <div class="card-head"><h2 class="card-title">集合</h2>
          <span class="card-meta">${state.collections.length} 个</span></div>
        <div id="mongo-collection-list" class="list"></div>
      </div>
      <div class="card">
        <div class="card-head">
          <div><h2 class="card-title">${esc(state.collection || "未选择集合")}</h2>
            <p class="card-sub">filter 为 MongoDB 查询 JSON，例如 {"kind":"lepton"}</p></div>
          <div class="actions">
            <button class="btn btn-danger" data-drop-collection ${state.collection ? "" : "disabled"}>${icon("trash-2", 15)} 删除集合</button>
          </div>
        </div>
        <div class="toolbar">
          <div class="search-box" style="max-width:none;flex:1">${icon("search", 15)}
            <input class="input mono" id="mongo-filter" value="${esc(state.filter)}" placeholder='{"kind":"lepton"}'></div>
          <button class="btn" data-apply>${icon("play", 15)} 查询</button>
        </div>
        <div class="table-wrap">
          <table class="table">
            <thead><tr><th>_id</th><th>文档预览</th><th class="actions-cell">操作</th></tr></thead>
            <tbody id="mongo-rows"></tbody>
          </table>
        </div>
        <div id="mongo-empty"></div>
        <div class="pager" id="mongo-pager"></div>
      </div>
    </div>`;

  root.querySelector("#mongo-db").addEventListener("change", async (event) => {
    state.db = event.target.value; state.collection = ""; state.page = 0;
    await loadCollections(); drawFrame(); await loadDocuments();
  });
  root.querySelector("[data-refresh]").addEventListener("click", () => render(state.root, state.ctx));
  root.querySelector("[data-new-collection]").addEventListener("click", createCollection);
  root.querySelector("[data-new-doc]").addEventListener("click", () => editDocument(null));
  root.querySelector("[data-drop-collection]").addEventListener("click", dropCollection);
  root.querySelector("[data-apply]").addEventListener("click", () => {
    state.filter = root.querySelector("#mongo-filter").value.trim() || "{}";
    state.page = 0;
    loadDocuments();
  });
  drawCollectionList();
  bindDemo(root, "mongo", { onChange: () => render(state.root, state.ctx) });
}

function drawCollectionList() {
  const holder = document.getElementById("mongo-collection-list");
  if (!holder) return;
  holder.innerHTML = state.collections.map((item) => `
    <button class="list-item ${item.name === state.collection ? "active" : ""}" data-collection="${esc(item.name)}">
      <span class="icon">${icon("file-text", 16)}</span>
      <span class="list-label">${esc(item.name)}</span>
      <span class="list-badge">${item.count}</span>
    </button>`).join("") || `<div class="list-empty">没有集合</div>`;
  holder.querySelectorAll("[data-collection]").forEach((node) => {
    node.addEventListener("click", async () => {
      state.collection = node.dataset.collection;
      state.page = 0;
      drawCollectionList();
      await loadDocuments();
    });
  });
}

async function loadDocuments() {
  const rows = document.getElementById("mongo-rows");
  const empty = document.getElementById("mongo-empty");
  const pager = document.getElementById("mongo-pager");
  if (!rows) return;
  if (!state.collection) {
    rows.innerHTML = "";
    if (pager) pager.innerHTML = "";
    if (empty) empty.innerHTML = emptyState({ iconName: "layers", title: "先选择一个集合", text: "左侧列表选择集合，或新建一个。" });
    return;
  }
  rows.innerHTML = `<tr><td colspan="3">${spinner("查询文档…")}</td></tr>`;
  if (pager) pager.innerHTML = "";
  try {
    const data = await api.get(`/api/mongo/documents${qs({
      db: state.db, collection: state.collection, filter: state.filter,
      skip: state.page * state.pageSize, limit: state.pageSize,
    })}`);
    state.documents = data.documents || [];
    state.total = Number(data.total) || 0;
    const pages = Math.max(1, Math.ceil(state.total / state.pageSize));
    if (state.page >= pages) {
      state.page = pages - 1;
      return loadDocuments();
    }
    const docs = document.getElementById("mongo-docs");
    if (docs) docs.textContent = String(state.total);
    rows.innerHTML = state.documents.map((doc, index) => `
      <tr class="row-click" data-doc="${index}">
        <td class="mono" style="max-width:180px;overflow:hidden;text-overflow:ellipsis">${esc(JSON.stringify(doc._id))}</td>
        <td class="mono muted" style="max-width:560px;overflow:hidden;text-overflow:ellipsis">${esc(JSON.stringify(doc))}</td>
        <td class="actions-cell">
          <button class="icon-btn" data-edit="${index}" title="编辑">${icon("pen-line", 16)}</button>
          <button class="icon-btn danger" data-delete="${index}" title="删除">${icon("trash-2", 16)}</button>
        </td>
      </tr>`).join("");
    rows.querySelectorAll("[data-doc]").forEach((row) => {
      row.addEventListener("click", (event) => {
        if (event.target.closest("button")) return;
        showDocument(state.documents[Number(row.dataset.doc)]);
      });
    });
    rows.querySelectorAll("[data-edit]").forEach((node) => {
      node.addEventListener("click", (event) => { event.stopPropagation(); editDocument(state.documents[Number(node.dataset.edit)]); });
    });
    rows.querySelectorAll("[data-delete]").forEach((node) => {
      node.addEventListener("click", (event) => { event.stopPropagation(); deleteDocument(state.documents[Number(node.dataset.delete)]); });
    });
    if (empty) empty.innerHTML = state.documents.length ? "" : emptyState({
      iconName: "file-text", title: "没有文档",
      text: state.filter === "{}" ? "集合还是空的，新建一条试试。" : "换个 filter，或新建一条。",
    });
    drawPager(pages);
  } catch (error) {
    rows.innerHTML = "";
    showError(error);
  }
}

function drawPager(pages) {
  const pager = document.getElementById("mongo-pager");
  if (!pager) return;
  const total = state.total;
  const page = state.page;
  pager.innerHTML = `
    <div class="pager-info muted">共 ${formatNumber(total)} 条 · 第 ${page + 1} / ${pages} 页</div>
    <div class="pager-actions">
      <select class="select select-sm" id="mongo-page-size" title="每页条数">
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
  const sizeSelect = pager.querySelector("#mongo-page-size");
  if (sizeSelect) {
    sizeSelect.addEventListener("change", () => {
      state.pageSize = Number(sizeSelect.value) || 20;
      state.page = 0;
      loadDocuments();
    });
  }
}

function showDocument(doc) {
  openDrawer({
    title: "_id " + JSON.stringify(doc._id),
    subtitle: `${state.db}.${state.collection}`,
    body: `<pre class="preview-box" style="margin:0;white-space:pre-wrap">${esc(JSON.stringify(doc, null, 2))}</pre>`,
    footer: `<button class="btn btn-primary" data-close>关闭</button>`,
  });
}

function editDocument(doc) {
  const isEdit = Boolean(doc);
  const text = doc ? JSON.stringify(doc, null, 2) : '{\n  "name": "电子", "kind": "lepton"\n}';
  const modal = openModal({
    title: isEdit ? "编辑文档" : "新建文档",
    wide: true,
    body: `<div class="field"><label>文档 JSON${isEdit ? "（_id 不可修改）" : ""}</label>
      <textarea class="textarea" id="mongo-doc" style="min-height:360px">${esc(text)}</textarea>
      <div class="hint">支持 typedjson 标签，如 {"$oid":"..."} / {"$date":1700000000000}。</div></div>`,
    footer: `<button class="btn" data-close>取消</button><button class="btn btn-primary" data-submit>${icon("save", 15)} 保存</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          const value = JSON.parse(m.body.querySelector("#mongo-doc").value);
          if (isEdit) {
            await api.put("/api/mongo/documents", { db: state.db, collection: state.collection, id: doc._id, document: value });
          } else {
            await api.post("/api/mongo/documents", { db: state.db, collection: state.collection, document: value });
          }
          modal.close(); toast("已保存", "success"); await loadDocuments();
        } catch (error) { showError(error); }
      });
    },
  });
}

async function deleteDocument(doc) {
  if (!await confirmDialog({ title: "删除文档", message: `删除 _id=${JSON.stringify(doc._id)}？`, confirmText: "删除", danger: true })) return;
  try {
    await api.del("/api/mongo/documents", { db: state.db, collection: state.collection, id: doc._id });
    toast("已删除", "success"); await loadDocuments();
  } catch (error) { showError(error); }
}

function createCollection() {
  const modal = openModal({
    title: "新建集合",
    body: `<div class="field"><label>集合名</label><input class="input" id="mongo-new-coll" placeholder="particles"></div>`,
    footer: `<button class="btn" data-close>取消</button><button class="btn btn-primary" data-submit>创建</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          const name = m.body.querySelector("#mongo-new-coll").value.trim();
          await api.post("/api/mongo/collections", { db: state.db, name });
          modal.close(); state.collection = name; state.page = 0;
          await loadCollections(); drawFrame(); await loadDocuments();
          toast("集合已创建", "success");
        } catch (error) { showError(error); }
      });
    },
  });
}

async function dropCollection() {
  if (!state.collection) return;
  if (!await confirmDialog({ title: "删除集合", message: `删除 ${state.db}.${state.collection} 及全部文档？`, confirmText: "删除", danger: true })) return;
  try {
    await api.del(`/api/mongo/collections${qs({ db: state.db, collection: state.collection })}`);
    state.collection = ""; state.page = 0;
    await loadCollections(); drawFrame(); await loadDocuments();
    toast("集合已删除", "success");
  } catch (error) { showError(error); }
}
