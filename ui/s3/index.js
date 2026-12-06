// S3 / MinIO 风格的对象浏览器：桶列表 → 桶内目录/对象 → 详情抽屉。
import { api, s3ObjectUrl } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { bindDemo, demoButtons } from "../assets/demo.js";
import {
  confirmDialog, copyText, debounce, emptyState, esc, fileVisual, formatBytes,
  formatDate, formatRelative, openDrawer, openModal, showError, spinner, toast,
} from "../assets/ui.js";

const state = {
  root: null,
  ctx: null,
  bucket: null,
  prefix: "",
  bucketData: null,
  items: [],
  cursor: 0,
  truncated: false,
  nextCursor: null,
  filter: "",
  selected: new Set(),
  loading: false,
  buckets: [],
  bucketFilter: "",
};

export async function render(root, ctx) {
  state.root = root;
  state.ctx = ctx;
  const bucket = ctx.route.parts[0] || null;
  if (bucket) {
    state.bucket = bucket;
    state.prefix = ctx.route.params.get("prefix") || "";
    return renderBucket(root, ctx);
  }
  state.bucket = null;
  state.prefix = "";
  return renderBuckets(root, ctx);
}

// ---------------------------------------------------------------- 桶列表

async function renderBuckets(root, ctx) {
  root.innerHTML = spinner("正在读取桶列表…");
  const data = await api.get("/api/s3/buckets");
  state.buckets = data.buckets || [];
  root.innerHTML = `
    <div class="page-head">
      <div>
        <h1 class="page-title">对象存储</h1>
        <p class="page-sub">S3 / MinIO 兼容 · 直接浏览 data/s3.db 中的桶与对象</p>
      </div>
      <div class="actions">
        ${demoButtons()}
        <button class="btn" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
        <button class="btn btn-primary" data-create>${icon("plus", 16)} 新建桶</button>
      </div>
    </div>
    <div class="card">
      <div class="card-head">
        <div class="form-row" style="flex:1">
          <div class="search-box">
            ${icon("search", 15)}
            <input class="input" id="bucket-filter" placeholder="筛选桶名…" value="${esc(state.bucketFilter)}">
          </div>
        </div>
        <span class="muted" style="font-size:12px">${state.buckets.length} 个桶</span>
      </div>
      <div class="table-wrap">
        <table class="table">
          <thead><tr>
            <th>名称</th><th>对象数</th><th>大小</th><th>区域</th>
            <th class="hide-sm">创建时间</th><th class="actions-cell">操作</th>
          </tr></thead>
          <tbody id="bucket-rows"></tbody>
        </table>
      </div>
      <div id="bucket-empty"></div>
    </div>`;

  const draw = () => drawBucketRows();
  draw();
  root.querySelector("[data-create]").addEventListener("click", () => createBucket(ctx));
  root.querySelector("[data-refresh]").addEventListener("click", () => render(root, ctx));
  root.querySelector("#bucket-filter").addEventListener("input", debounce((event) => {
    state.bucketFilter = event.target.value.trim();
    draw();
  }, 120));
  bindDemo(root, "s3", { onChange: () => render(root, ctx) });
  return { refresh: () => render(root, ctx), title: "对象存储" };
}

function drawBucketRows() {
  const tbody = document.getElementById("bucket-rows");
  const empty = document.getElementById("bucket-empty");
  if (!tbody) return;
  const filter = state.bucketFilter.toLowerCase();
  const list = state.buckets.filter((item) => item.name.toLowerCase().includes(filter));
  tbody.innerHTML = list.map((item) => `
    <tr class="row-click" data-bucket="${esc(item.name)}">
      <td class="name-cell">${icon("database", 17)}<span>${esc(item.name)}</span></td>
      <td>${item.objectCount}</td>
      <td>${formatBytes(item.bytes)}</td>
      <td><span class="badge outline">${esc(item.region)}</span></td>
      <td class="hide-sm muted">${formatDate(item.created)}</td>
      <td class="actions-cell">
        <a class="btn btn-sm" href="#/s3/${encodeURIComponent(item.name)}">打开 ${icon("chevron-right", 13)}</a>
      </td>
    </tr>`).join("");
  tbody.querySelectorAll("[data-bucket]").forEach((row) => {
    row.addEventListener("click", (event) => {
      if (event.target.closest("a")) return;
      location.hash = `#/s3/${encodeURIComponent(row.dataset.bucket)}`;
    });
  });
  if (empty) {
    empty.innerHTML = list.length ? "" : emptyState({
      iconName: "hard-drive",
      title: state.buckets.length ? "没有匹配的桶" : "还没有桶",
      text: state.buckets.length ? "换个关键词试试。" : "创建第一个桶，然后上传文件。",
      action: state.buckets.length ? "" : `<button class="btn btn-primary" data-empty-create>${icon("plus", 16)} 新建桶</button>`,
    });
    const button = empty.querySelector("[data-empty-create]");
    if (button) button.addEventListener("click", () => createBucket(state.ctx));
  }
}

function createBucket(ctx) {
  const body = `
    <div class="field">
      <label>桶名</label>
      <input class="input" id="new-bucket-name" placeholder="demo" autocomplete="off">
      <div class="hint">3–63 位小写字母、数字、点或短横线，首尾必须是字母/数字。</div>
    </div>
    <div class="field">
      <label>区域</label>
      <input class="input" id="new-bucket-region" value="us-east-1">
      <div class="hint">仅用于 GetBucketLocation 回显，默认 us-east-1。</div>
    </div>`;
  const modal = openModal({
    title: "新建桶",
    body,
    footer: `<button class="btn" data-close>取消</button>
             <button class="btn btn-primary" data-submit>${icon("plus", 15)} 创建</button>`,
    onMount: (m) => {
      const name = m.body.querySelector("#new-bucket-name");
      const region = m.body.querySelector("#new-bucket-region");
      name.focus();
      const submit = async () => {
        const value = name.value.trim();
        if (!value) { toast("请输入桶名", "warning"); name.focus(); return; }
        const button = m.footer.querySelector("[data-submit]");
        button.disabled = true;
        try {
          await api.post("/api/s3/buckets", { name: value, region: region.value.trim() || "us-east-1" });
          modal.close();
          toast(`桶 ${value} 已创建`, "success");
          await render(state.root, state.ctx);
        } catch (error) {
          showError(error);
        } finally {
          button.disabled = false;
        }
      };
      m.footer.querySelector("[data-submit]").addEventListener("click", submit);
      name.addEventListener("keydown", (event) => { if (event.key === "Enter") submit(); });
    },
  });
}

// ---------------------------------------------------------------- 桶内

async function renderBucket(root, ctx) {
  root.innerHTML = spinner("正在读取对象列表…");
  const query = new URLSearchParams({ prefix: state.prefix, max: "500", cursor: "0" });
  const data = await api.get(`/api/s3/buckets/${encodeURIComponent(state.bucket)}/objects?${query}`);
  state.bucketData = data.bucket;
  state.items = data.items || [];
  state.cursor = Number(data.nextCursor || 0);
  state.truncated = Boolean(data.truncated);
  state.nextCursor = data.nextCursor;
  state.selected.clear();
  drawBucketView(root, ctx);
  return { refresh: () => render(root, ctx), title: state.bucket };
}

function drawBucketView(root, ctx) {
  const bucket = state.bucketData || {};
  const prefix = state.prefix;
  const crumbs = breadcrumb(prefix);
  root.innerHTML = `
    <div class="page-head" style="margin-bottom:12px">
      <div>
        <a class="btn btn-sm btn-ghost" href="#/s3" style="margin-bottom:10px">${icon("arrow-left", 15)} 对象存储</a>
        <h1 class="page-title">${esc(state.bucket)}</h1>
        <p class="page-sub">桶内对象浏览与管理</p>
      </div>
    </div>

    <div class="card">
      <div class="card-body" style="padding:16px 18px">
        <div class="bucket-head">
          <div class="bucket-icon">${icon("database", 22)}</div>
          <div style="min-width:0;flex:1">
            <div class="bucket-name">${esc(state.bucket)}</div>
            <div class="bucket-meta">
              <span>创建于 <b>${formatDate(bucket.created)}</b></span>
              <span>区域 <b>${esc(bucket.region || "us-east-1")}</b></span>
              <span>访问 <b>PRIVATE</b></span>
              <span>${formatNumberSafe(bucket.objectCount)} 个对象 · <b>${formatBytes(bucket.bytes || 0)}</b></span>
            </div>
          </div>
          <div class="actions">
            <button class="btn" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
            <button class="btn btn-danger" data-delete-bucket>${icon("trash-2", 16)} 删除桶</button>
            <button class="btn btn-primary" data-upload>${icon("upload", 16)} 上传</button>
          </div>
        </div>
      </div>

      <div class="breadcrumb">
        <button data-crumb="">${icon("database", 13)} ${esc(state.bucket)}</button>
        ${crumbs.map((crumb, index) => `<span class="sep">/</span>${crumb.prefix === prefix
          ? `<span class="current">${esc(crumb.name)}</span>`
          : `<button data-crumb="${esc(crumb.prefix)}">${esc(crumb.name)}</button>`}`).join("")}
        <span style="flex:1"></span>
        <button data-folder>${icon("folder-plus", 14)} 新建目录</button>
      </div>

      <div class="bucket-toolbar">
        <div class="search-box">
          ${icon("search", 15)}
          <input class="input" id="object-filter" placeholder="在当前目录筛选…" value="${esc(state.filter)}">
        </div>
        <span class="muted" style="font-size:12px" id="object-count">${state.items.length} 项</span>
        <span style="flex:1"></span>
        <div id="batch-actions" class="actions hidden">
          <span class="muted" id="selected-count">0 项已选</span>
          <button class="btn btn-sm btn-danger" data-batch-delete>${icon("trash-2", 14)} 批量删除</button>
        </div>
      </div>
      <div class="drop-hint" id="drop-hint">${icon("upload", 15)} 拖拽文件到页面即可上传到当前目录</div>
      <div class="table-wrap">
        <table class="table">
          <thead><tr>
            <th class="checkbox-cell"><input type="checkbox" id="select-all" aria-label="全选"></th>
            <th>名称</th><th>大小</th><th>修改时间</th><th class="hide-sm">ETag</th>
            <th class="actions-cell">操作</th>
          </tr></thead>
          <tbody id="object-rows"></tbody>
        </table>
      </div>
      <div id="object-empty"></div>
      <div style="padding:12px 16px;text-align:center" id="load-more"></div>
    </div>
    <input type="file" id="file-input" multiple hidden>`;

  drawObjectRows();
  root.querySelector("[data-refresh]").addEventListener("click", () => render(root, ctx));
  root.querySelector("[data-upload]").addEventListener("click", () => root.querySelector("#file-input").click());
  root.querySelector("#file-input").addEventListener("change", (event) => {
    uploadFiles([...event.target.files]);
    event.target.value = "";
  });
  root.querySelector("[data-folder]").addEventListener("click", () => createFolder(ctx));
  root.querySelector("[data-delete-bucket]").addEventListener("click", () => deleteBucket(ctx));
  root.querySelector("#object-filter").addEventListener("input", debounce((event) => {
    state.filter = event.target.value.trim();
    drawObjectRows();
  }, 100));
  root.querySelectorAll("[data-crumb]").forEach((node) => {
    node.addEventListener("click", () => {
      location.hash = `#/s3/${encodeURIComponent(state.bucket)}${node.dataset.crumb ? `?prefix=${encodeURIComponent(node.dataset.crumb)}` : ""}`;
    });
  });
  root.querySelector("#select-all").addEventListener("change", (event) => {
    const visible = visibleItems();
    if (event.target.checked) visible.forEach((item) => { if (!item.isFolder) state.selected.add(item.key); });
    else state.selected.clear();
    drawObjectRows();
  });
  root.querySelector("[data-batch-delete]").addEventListener("click", () => batchDelete(ctx));
  setupDropzone(ctx);
  if (state.truncated) {
    const more = document.createElement("button");
    more.className = "btn btn-sm";
    more.innerHTML = `${icon("chevron-down", 14)} 加载更多`;
    more.addEventListener("click", () => loadMore(ctx));
    root.querySelector("#load-more").appendChild(more);
  }
}

function breadcrumb(prefix) {
  const parts = prefix.split("/").filter(Boolean);
  let current = "";
  return parts.map((part) => {
    current += `${part}/`;
    return { name: part, prefix: current };
  });
}

function visibleItems() {
  const filter = state.filter.toLowerCase();
  return state.items.filter((item) => !filter || item.name.toLowerCase().includes(filter));
}

function drawObjectRows() {
  const tbody = document.getElementById("object-rows");
  const empty = document.getElementById("object-empty");
  if (!tbody) return;
  const visible = visibleItems();
  const count = document.getElementById("object-count");
  if (count) count.textContent = `${visible.length} 项`;
  tbody.innerHTML = visible.map((item) => {
    if (item.isFolder) {
      return `<tr class="row-click" data-folder-row="${esc(item.prefix)}">
        <td class="checkbox-cell"></td>
        <td class="name-cell">${icon("folder", 17, "file-icon folder")}<span>${esc(item.name)}/</span></td>
        <td class="muted">—</td><td class="muted">—</td>
        <td class="hide-sm muted">—</td>
        <td class="actions-cell"><button class="link-btn" data-open-folder="${esc(item.prefix)}">打开</button></td>
      </tr>`;
    }
    const visual = fileVisual(item.name, item.contentType);
    const selected = state.selected.has(item.key) ? "selected" : "";
    return `<tr class="row-click ${selected}" data-row-key="${esc(item.key)}">
      <td class="checkbox-cell"><input type="checkbox" data-check="${esc(item.key)}" ${state.selected.has(item.key) ? "checked" : ""} aria-label="选择"></td>
      <td class="name-cell">${icon(visual.icon, 17, `file-icon ${visual.css}`)}<span title="${esc(item.key)}">${esc(item.name)}</span></td>
      <td>${formatBytes(item.size)}</td>
      <td class="muted">${formatDate(item.modified)}</td>
      <td class="hide-sm mono muted" title="${esc(item.etag)}">${esc(item.etag.slice(0, 10))}…</td>
      <td class="actions-cell">
        <button class="icon-btn" data-download="${esc(item.key)}" title="下载">${icon("download", 16)}</button>
        <button class="icon-btn danger" data-delete="${esc(item.key)}" title="删除">${icon("trash-2", 16)}</button>
      </td>
    </tr>`;
  }).join("");

  tbody.querySelectorAll("[data-folder-row]").forEach((row) => {
    row.addEventListener("click", (event) => {
      if (event.target.closest("button")) return;
      openPrefix(row.dataset.folderRow);
    });
  });
  tbody.querySelectorAll("[data-open-folder]").forEach((node) => {
    node.addEventListener("click", () => openPrefix(node.dataset.openFolder));
  });
  tbody.querySelectorAll("[data-row-key]").forEach((row) => {
    row.addEventListener("click", (event) => {
      if (event.target.closest("input,button,a")) return;
      const item = state.items.find((entry) => entry.key === row.dataset.rowKey);
      if (item) openObject(item, state.ctx);
    });
  });
  tbody.querySelectorAll("[data-check]").forEach((node) => {
    node.addEventListener("change", () => {
      if (node.checked) state.selected.add(node.dataset.check);
      else state.selected.delete(node.dataset.check);
      updateSelection();
    });
  });
  tbody.querySelectorAll("[data-download]").forEach((node) => {
    node.addEventListener("click", () => downloadObject(node.dataset.download));
  });
  tbody.querySelectorAll("[data-delete]").forEach((node) => {
    node.addEventListener("click", () => deleteObject(node.dataset.delete, state.ctx));
  });
  updateSelection();
  if (empty) {
    empty.innerHTML = visible.length ? "" : emptyState({
      iconName: state.prefix ? "folder-open" : "hard-drive",
      title: state.items.length ? "没有匹配的对象" : (state.prefix ? "这个目录是空的" : "桶还是空的"),
      text: state.items.length ? "换个关键词试试。" : "上传文件，或新建一个目录。",
      action: state.items.length ? "" : `<button class="btn btn-primary" data-empty-upload>${icon("upload", 16)} 上传文件</button>`,
    });
    const button = empty.querySelector("[data-empty-upload]");
    if (button) button.addEventListener("click", () => document.getElementById("file-input").click());
  }
  const selectAll = document.getElementById("select-all");
  if (selectAll) {
    const fileItems = visible.filter((item) => !item.isFolder);
    selectAll.checked = fileItems.length > 0 && fileItems.every((item) => state.selected.has(item.key));
    selectAll.indeterminate = state.selected.size > 0 && !selectAll.checked;
  }
}

function updateSelection() {
  const box = document.getElementById("batch-actions");
  const label = document.getElementById("selected-count");
  if (box) box.classList.toggle("hidden", state.selected.size === 0);
  if (label) label.textContent = `${state.selected.size} 项已选`;
}

function openPrefix(prefix) {
  location.hash = `#/s3/${encodeURIComponent(state.bucket)}?prefix=${encodeURIComponent(prefix)}`;
}

async function loadMore(ctx) {
  const query = new URLSearchParams({
    prefix: state.prefix, max: "500", cursor: String(state.nextCursor || 0),
  });
  const data = await api.get(`/api/s3/buckets/${encodeURIComponent(state.bucket)}/objects?${query}`);
  state.items = state.items.concat(data.items || []);
  state.nextCursor = data.nextCursor;
  state.truncated = Boolean(data.truncated);
  state.bucketData = data.bucket;
  drawObjectRows();
  const holder = document.getElementById("load-more");
  if (holder) holder.innerHTML = "";
  if (state.truncated) {
    const more = document.createElement("button");
    more.className = "btn btn-sm";
    more.innerHTML = `${icon("chevron-down", 14)} 加载更多`;
    more.addEventListener("click", () => loadMore(ctx));
    holder.appendChild(more);
  }
}

// ---------------------------------------------------------------- 上传

function uploadKey(file) {
  return `${state.prefix}${file.name}`;
}

async function uploadFiles(files) {
  if (!files.length) return;
  let done = 0;
  const total = files.length;
  const toastNode = toast(`正在上传 0/${total}…`, "info", 60000);
  for (const file of files) {
    const key = uploadKey(file);
    const query = new URLSearchParams({ key, contentType: file.type || "binary/octet-stream" });
    try {
      await api.upload(`/api/s3/buckets/${encodeURIComponent(state.bucket)}/objects?${query}`, file, file.type || "application/octet-stream");
      done += 1;
      toastNode.querySelector(".toast-text").textContent = `正在上传 ${done}/${total}…`;
    } catch (error) {
      showError(error);
      break;
    }
  }
  toastNode.remove();
  if (done === total) toast(`已上传 ${done} 个文件`, "success");
  await render(state.root, state.ctx);
}

function setupDropzone(ctx) {
  const hint = document.getElementById("drop-hint");
  if (!hint) return;
  let depth = 0;
  const card = hint.closest(".card");
  card.addEventListener("dragenter", (event) => {
    event.preventDefault();
    depth += 1;
    hint.classList.add("active");
  });
  card.addEventListener("dragover", (event) => event.preventDefault());
  card.addEventListener("dragleave", () => {
    depth -= 1;
    if (depth <= 0) { depth = 0; hint.classList.remove("active"); }
  });
  card.addEventListener("drop", (event) => {
    event.preventDefault();
    depth = 0;
    hint.classList.remove("active");
    const files = [...(event.dataTransfer?.files || [])].filter((file) => file.size >= 0);
    if (files.length) uploadFiles(files);
  });
}

async function createFolder(ctx) {
  const modal = openModal({
    title: "新建目录",
    slim: true,
    body: `<div class="field">
      <label>目录名</label>
      <input class="input" id="folder-name" placeholder="docs" autocomplete="off">
      <div class="hint">会在当前目录下创建一个零字节的目录标记对象（以 / 结尾）。</div>
    </div>`,
    footer: `<button class="btn" data-close>取消</button>
             <button class="btn btn-primary" data-submit>${icon("folder-plus", 15)} 创建</button>`,
    onMount: (m) => {
      const input = m.body.querySelector("#folder-name");
      input.focus();
      const submit = async () => {
        const name = input.value.trim().replace(/^\/+|\/+$/g, "");
        if (!name) { toast("请输入目录名", "warning"); return; }
        const button = m.footer.querySelector("[data-submit]");
        button.disabled = true;
        try {
          await api.post(`/api/s3/buckets/${encodeURIComponent(state.bucket)}/folders`, {
            prefix: `${state.prefix}${name}`,
          });
          modal.close();
          toast("目录已创建", "success");
          await render(state.root, state.ctx);
        } catch (error) {
          showError(error);
        } finally { button.disabled = false; }
      };
      m.footer.querySelector("[data-submit]").addEventListener("click", submit);
      input.addEventListener("keydown", (event) => { if (event.key === "Enter") submit(); });
    },
  });
}

// ---------------------------------------------------------------- 对象操作

async function deleteObject(key, ctx) {
  const ok = await confirmDialog({
    title: "删除对象",
    message: `确定删除 ${key}？此操作不可撤销。`,
    confirmText: "删除",
    danger: true,
  });
  if (!ok) return;
  try {
    await api.del(`/api/s3/buckets/${encodeURIComponent(state.bucket)}/object?key=${encodeURIComponent(key)}`);
    toast("对象已删除", "success");
    state.selected.delete(key);
    await render(state.root, state.ctx);
  } catch (error) { showError(error); }
}

async function batchDelete(ctx) {
  const keys = [...state.selected];
  if (!keys.length) return;
  const ok = await confirmDialog({
    title: "批量删除",
    message: `确定删除选中的 ${keys.length} 个对象？此操作不可撤销。`,
    confirmText: "全部删除",
    danger: true,
  });
  if (!ok) return;
  try {
    await api.post(`/api/s3/buckets/${encodeURIComponent(state.bucket)}/delete`, { keys });
    toast(`已删除 ${keys.length} 个对象`, "success");
    state.selected.clear();
    await render(state.root, state.ctx);
  } catch (error) { showError(error); }
}

async function deleteBucket(ctx) {
  const ok = await confirmDialog({
    title: "删除桶",
    message: `确定删除桶 ${state.bucket}？桶必须为空（没有对象、没有未完成分片）。`,
    confirmText: "删除桶",
    danger: true,
  });
  if (!ok) return;
  try {
    await api.del(`/api/s3/buckets/${encodeURIComponent(state.bucket)}`);
    toast("桶已删除", "success");
    location.hash = "#/s3";
  } catch (error) { showError(error); }
}

function downloadObject(key) {
  const anchor = document.createElement("a");
  anchor.href = s3ObjectUrl(state.bucket, key, true);
  anchor.download = key.split("/").pop() || "object";
  document.body.appendChild(anchor);
  anchor.click();
  anchor.remove();
}

async function openObject(item, ctx) {
  const url = s3ObjectUrl(state.bucket, item.key, false);
  const visual = fileVisual(item.name, item.contentType);
  const isImage = (item.contentType || "").startsWith("image/");
  const isText = /^(text\/|application\/(json|xml|x-yaml|yaml|javascript|sql))/.test(item.contentType || "")
    || /\.(txt|md|json|ya?ml|xml|csv|log|properties|conf|ini|js|ts|py|java|go|css|html|sh|ps1)$/i.test(item.name);
  const body = `
    <div style="display:flex;align-items:center;gap:12px">
      <div class="mw-icon">${icon(visual.icon, 20, `file-icon ${visual.css}`)}</div>
      <div style="min-width:0">
        <div style="font-weight:650;word-break:break-all">${esc(item.name)}</div>
        <div class="muted" style="font-size:11.5px">${esc(item.contentType || "binary/octet-stream")}</div>
      </div>
    </div>
    <dl class="kv">
      <dt>Key</dt><dd class="mono">${esc(item.key)}</dd>
      <dt>大小</dt><dd>${formatBytes(item.size)}</dd>
      <dt>修改时间</dt><dd>${formatDate(item.modified)}（${formatRelative(item.modified)}）</dd>
      <dt>ETag</dt><dd class="mono" style="font-size:11px">${esc(item.etag)}</dd>
    </dl>
    <div>
      <div class="muted" style="font-size:12px;margin-bottom:6px">预览</div>
      <div class="preview-box" id="preview-box">${isImage
        ? `<img src="${url}" alt="${esc(item.name)}">`
        : isText ? `<div class="loading-line"><span class="spinner"></span> 读取中…</div>`
          : `<span class="muted" style="font-size:12.5px">该类型不支持内联预览，请下载后查看。</span>`}</div>
    </div>`;
  const drawer = openDrawer({
    title: "对象详情",
    subtitle: state.bucket,
    body,
    footer: `
      <a class="btn btn-primary" href="${s3ObjectUrl(state.bucket, item.key, true)}" download>${icon("download", 15)} 下载</a>
      <button class="btn" data-copy>${icon("link", 15)} 复制链接</button>
      <button class="btn btn-danger" data-delete>${icon("trash-2", 15)} 删除</button>`,
    onMount: (d) => {
      d.footer.querySelector("[data-copy]").addEventListener("click", async () => {
        await copyText(location.origin + s3ObjectUrl(state.bucket, item.key, true));
        toast("下载链接已复制", "success");
      });
      d.footer.querySelector("[data-delete]").addEventListener("click", async () => {
        d.close();
        await deleteObject(item.key, ctx);
      });
      if (isText && !isImage) loadTextPreview(item, url, d.body.querySelector("#preview-box"));
    },
  });
}

async function loadTextPreview(item, url, box) {
  try {
    if (item.size > 512 * 1024) {
      box.innerHTML = `<span class="muted" style="font-size:12.5px">文件超过 512 KB，请下载后查看。</span>`;
      return;
    }
    const response = await api.raw(url);
    const text = await response.text();
    box.innerHTML = `<pre>${esc(text)}</pre>`;
  } catch (error) {
    box.innerHTML = `<span class="muted" style="font-size:12.5px">预览失败：${esc(error.message)}</span>`;
  }
}

function formatNumberSafe(value) {
  return new Intl.NumberFormat("zh-CN").format(Number(value) || 0);
}
