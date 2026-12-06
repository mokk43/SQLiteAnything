// Redis 控制台：逻辑库、键空间、类型化值、TTL 与删除。
import { api, qs } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { bindDemo, demoButtons } from "../assets/demo.js";
import {
  confirmDialog, debounce, emptyState, esc, formatDate, openDrawer, openModal,
  showError, spinner, toast,
} from "../assets/ui.js";

const state = {
  root: null, ctx: null, dbs: 16, db: 0, pattern: "*", type: "",
  keys: [], loading: false,
};

export async function render(root, ctx) {
  state.root = root;
  state.ctx = ctx;
  const data = await api.get(`/api/redis/overview`);
  state.dbs = data.dbs || 16;
  if (state.db >= state.dbs) state.db = 0;
  drawFrame(root, data);
  await loadKeys();
  return { refresh: () => render(root, ctx), title: "Redis" };
}

function drawFrame(root, overview) {
  const dbOptions = Array.from({ length: state.dbs }, (_, index) =>
    `<option value="${index}" ${state.db === index ? "selected" : ""}>db${index}</option>`).join("");
  root.innerHTML = `
    <div class="page-head">
      <div>
        <h1 class="page-title">Redis</h1>
        <p class="page-sub">逻辑库、键空间与值浏览 · 直接读写 data/redis.db</p>
      </div>
      <div class="actions">
        <select class="select" id="redis-db" style="min-width:110px">${dbOptions}</select>
        ${demoButtons()}
        <button class="btn" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
        <button class="btn btn-primary" data-create>${icon("plus", 16)} 新建字符串</button>
      </div>
    </div>
    <div class="stat-grid">
      <div class="stat"><div class="stat-top"><span class="stat-label">逻辑库</span><span class="stat-icon">${icon("database", 17)}</span></div>
        <div class="stat-value">${state.dbs}</div><div class="stat-hint">当前 db${state.db}</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">当前库键数</span><span class="stat-icon">${icon("key-round", 17)}</span></div>
        <div class="stat-value" id="redis-count">—</div><div class="stat-hint">db${state.db}</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">全部库键数</span><span class="stat-icon">${icon("layers", 17)}</span></div>
        <div class="stat-value">${overview.totalKeys || 0}</div><div class="stat-hint">${state.dbs} 个逻辑库合计</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">数据文件</span><span class="stat-icon">${icon("hard-drive", 17)}</span></div>
        <div class="stat-value" style="font-size:18px">redis.db</div><div class="stat-hint">WAL 单文件</div></div>
    </div>
    <div class="card">
      <div class="card-head">
        <div class="form-row" style="flex:1">
          <div class="search-box">${icon("search", 15)}
            <input class="input" id="redis-pattern" placeholder="匹配模式，如 demo:*" value="${esc(state.pattern)}"></div>
          <select class="select" id="redis-type" style="max-width:150px">
            ${["", "string", "hash", "list", "set", "zset", "stream"].map((type) =>
              `<option value="${type}" ${state.type === type ? "selected" : ""}>${type || "全部类型"}</option>`).join("")}
          </select>
        </div>
        <div class="actions">
          <span class="muted" style="font-size:12px" id="redis-hint"></span>
          <button class="btn btn-sm btn-danger" data-flush>${icon("trash-2", 14)} 清空当前库</button>
        </div>
      </div>
      <div class="table-wrap">
        <table class="table">
          <thead><tr><th>Key</th><th>类型</th><th>TTL</th><th>大小</th><th class="actions-cell">操作</th></tr></thead>
          <tbody id="redis-rows"></tbody>
        </table>
      </div>
      <div id="redis-empty"></div>
    </div>`;
  root.querySelector("#redis-db").addEventListener("change", (event) => {
    state.db = Number(event.target.value);
    loadKeys();
  });
  root.querySelector("[data-refresh]").addEventListener("click", () => render(root, ctx()));
  root.querySelector("[data-create]").addEventListener("click", createKey);
  root.querySelector("[data-flush]").addEventListener("click", flushDb);
  root.querySelector("#redis-pattern").addEventListener("input", debounce((event) => {
    state.pattern = event.target.value.trim() || "*";
    loadKeys();
  }, 250));
  root.querySelector("#redis-type").addEventListener("change", (event) => {
    state.type = event.target.value;
    loadKeys();
  });
  bindDemo(root, "redis", { onChange: () => render(root, ctx()) });
}

function ctx() { return state.ctx; }

async function loadKeys() {
  const rows = document.getElementById("redis-rows");
  const empty = document.getElementById("redis-empty");
  if (!rows) return;
  rows.innerHTML = `<tr><td colspan="5">${spinner("读取键空间…")}</td></tr>`;
  try {
    const data = await api.get(`/api/redis/keys${qs({
      db: state.db, pattern: state.pattern, type: state.type, limit: 300,
    })}`);
    state.keys = data.keys || [];
    const count = document.getElementById("redis-count");
    if (count) count.textContent = String(state.keys.length);
    const hint = document.getElementById("redis-hint");
    if (hint) hint.textContent = `${state.keys.length} 个键${data.truncated ? "（已截断）" : ""}`;
    rows.innerHTML = state.keys.map((item) => `
      <tr class="row-click" data-key="${esc(item.key)}">
        <td class="name-cell mono">${esc(item.key)}${item.binary ? ' <span class="badge warning">binary</span>' : ""}</td>
        <td><span class="badge ${item.type === "string" ? "accent" : "outline"}">${esc(item.type)}</span></td>
        <td>${ttlText(item.ttl)}</td>
        <td>${item.size}</td>
        <td class="actions-cell">
          <button class="icon-btn danger" data-del="${esc(item.key)}" title="删除">${icon("trash-2", 16)}</button>
        </td>
      </tr>`).join("");
    rows.querySelectorAll("[data-key]").forEach((row) => {
      row.addEventListener("click", (event) => {
        if (event.target.closest("button")) return;
        openKey(row.dataset.key);
      });
    });
    rows.querySelectorAll("[data-del]").forEach((node) => {
      node.addEventListener("click", (event) => {
        event.stopPropagation();
        deleteKey(node.dataset.del);
      });
    });
    if (empty) {
      empty.innerHTML = state.keys.length ? "" : emptyState({
        iconName: "database", title: "当前库没有键",
        text: state.pattern === "*" ? "用 redis-cli 或新建按钮写入第一个键。" : "换个匹配模式或类型试试。",
      });
    }
  } catch (error) {
    rows.innerHTML = "";
    showError(error);
  }
}

function ttlText(ttl) {
  if (ttl === -1) return '<span class="muted">永久</span>';
  if (ttl === -2) return '<span class="muted">—</span>';
  return `${ttl}s`;
}

async function openKey(key) {
  try {
    const data = await api.get(`/api/redis/key${qs({ db: state.db, key })}`);
    const body = renderDetail(data);
    const drawer = openDrawer({
      title: key,
      subtitle: `db${state.db} · ${data.type}`,
      body,
      footer: `<button class="btn" data-delete>${icon("trash-2", 15)} 删除</button>
               <button class="btn btn-primary" data-save>${icon("save", 15)} 保存</button>`,
      onMount: (d) => {
        d.footer.querySelector("[data-delete]").addEventListener("click", async () => {
          d.close();
          await deleteKey(key);
        });
        d.footer.querySelector("[data-save]").addEventListener("click", async () => {
          try {
            if (data.type === "string") {
              const value = d.body.querySelector("#redis-value").value;
              await api.put("/api/redis/key", { db: state.db, key, value });
            }
            const ttlInput = d.body.querySelector("#redis-ttl");
            if (ttlInput) {
              await api.post("/api/redis/key/ttl", {
                db: state.db, key, ttl: ttlInput.value === "" ? -1 : Number(ttlInput.value),
              });
            }
            toast("已保存", "success");
            d.close();
            await loadKeys();
          } catch (error) { showError(error); }
        });
      },
    });
  } catch (error) { showError(error); }
}

function renderDetail(data) {
  const ttl = data.ttl === -1 ? -1 : data.ttl;
  const ttlField = `<div class="field"><label>TTL（秒）</label>
    <input class="input" id="redis-ttl" type="number" value="${ttl >= 0 ? ttl : ""}" placeholder="留空 = 永久">
    <div class="hint">当前：${ttlText(ttl)}</div></div>`;
  if (data.type === "string") {
    const value = data.value || {};
    const text = value.binary
      ? `（二进制值，base64）\n${value.base64}`
      : (value.text || "");
    return `<div class="field"><label>值</label>
      <textarea class="textarea" id="redis-value" style="min-height:220px" ${value.binary ? "readonly" : ""}>${esc(text)}</textarea>
      ${value.binary ? '<div class="hint">二进制值只读；可用 redis-cli 处理。</div>' : ""}</div>${ttlField}`;
  }
  let rows = "";
  if (data.type === "hash") {
    rows = data.value.map((item) => `<tr><td class="mono">${esc(item.field)}</td><td class="mono">${esc(item.value.text)}</td></tr>`).join("");
    return `<div class="table-wrap"><table class="table"><thead><tr><th>field</th><th>value</th></tr></thead><tbody>${rows}</tbody></table></div>${ttlField}`;
  }
  if (data.type === "list" || data.type === "set") {
    rows = data.value.map((item, index) => `<tr><td>${index + 1}</td><td class="mono">${esc(item.text)}</td></tr>`).join("");
    return `<div class="table-wrap"><table class="table"><thead><tr><th>#</th><th>值</th></tr></thead><tbody>${rows}</tbody></table></div>${ttlField}`;
  }
  if (data.type === "zset") {
    rows = data.value.map((item, index) => `<tr><td>${index + 1}</td><td class="mono">${esc(item.member.text)}</td><td>${item.score}</td></tr>`).join("");
    return `<div class="table-wrap"><table class="table"><thead><tr><th>#</th><th>member</th><th>score</th></tr></thead><tbody>${rows}</tbody></table></div>${ttlField}`;
  }
  if (data.type === "stream") {
    return `<div class="muted">Stream 共 ${data.length} 条，控制台只读展示；写入请用 XADD。</div>${ttlField}`;
  }
  return `<div class="muted">类型 ${esc(data.type)} 暂不支持编辑</div>${ttlField}`;
}

async function createKey() {
  const modal = openModal({
    title: "新建字符串键",
    body: `<div class="form-grid">
      <div class="field full"><label>Key</label><input class="input" id="rk-key" placeholder="demo:detector:status"></div>
      <div class="field full"><label>Value</label><textarea class="textarea" id="rk-value" style="min-height:160px"></textarea></div>
      <div class="field"><label>TTL（秒，可选）</label><input class="input" id="rk-ttl" type="number" placeholder="留空 = 永久"></div>
    </div>`,
    footer: `<button class="btn" data-close>取消</button><button class="btn btn-primary" data-submit>${icon("plus", 15)} 创建</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          await api.put("/api/redis/key", {
            db: state.db,
            key: m.body.querySelector("#rk-key").value.trim(),
            value: m.body.querySelector("#rk-value").value,
            ttl: m.body.querySelector("#rk-ttl").value || null,
          });
          modal.close(); toast("键已创建", "success"); await loadKeys();
        } catch (error) { showError(error); }
      });
    },
  });
}

async function deleteKey(key) {
  if (!await confirmDialog({ title: "删除键", message: `确定删除 ${key}？`, confirmText: "删除", danger: true })) return;
  try {
    await api.del(`/api/redis/key${qs({ db: state.db, key })}`);
    toast("键已删除", "success"); await loadKeys();
  } catch (error) { showError(error); }
}

async function flushDb() {
  if (!await confirmDialog({ title: "清空逻辑库", message: `确定清空 db${state.db}？`, confirmText: "清空", danger: true })) return;
  try {
    await api.post("/api/redis/flush", { db: state.db });
    toast("已清空", "success"); await render(state.root, state.ctx);
  } catch (error) { showError(error); }
}
