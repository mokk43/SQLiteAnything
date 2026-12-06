// MySQL 控制台：表清单、列结构、数据预览与只读 SQL 试跑。
import { api } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { esc, formatDate, showError, spinner, toast } from "../assets/ui.js";
import { bindDemo, demoButtons } from "../assets/demo.js";

const state = {
  root: null,
  ctx: null,
  service: "mysql80",
  title: "MySQL 8.0",
  overview: null,
  tables: [],
  table: "",
  tableData: null,
  sql: "",
  result: null,
  error: "",
};

export async function render(root, ctx) {
  state.root = root;
  state.ctx = ctx;
  state.service = (ctx && (ctx.section || (ctx.route && ctx.route.section))) || "mysql80";
  state.title = state.service === "mysql57" ? "MySQL 5.7" : "MySQL 8.0";
  const data = await api.get(`/api/${state.service}/overview`);
  state.overview = data;
  state.tables = data.tables || [];
  if (!state.table || !state.tables.some((item) => item.name === state.table)) {
    state.table = state.tables[0]?.name || "";
  }
  if (!state.sql) {
    state.sql = state.table
      ? `SELECT * FROM "${state.table}" LIMIT 50`
      : "SELECT 1 AS ok";
  }
  drawFrame();
  if (state.table) {
    await loadTable();
  } else {
    drawNoTable();
  }
  drawResult();
  return {
    refresh: () => render(root, ctx),
    title: state.title,
    subtitle: "wire 协议 · psql / psycopg / JDBC 直连",
  };
}

// ---------------------------------------------------------------- 外框

function drawFrame() {
  const root = state.root;
  const overview = state.overview || {};
  root.innerHTML = `
    <div class="page-head">
      <div><h1 class="page-title">${state.title}</h1>
        <p class="page-sub">MySQL 5.7 / 8.0 wire · 单文件 SQLite · 单库映射</p></div>
      <div class="actions">
        ${demoButtons()}
        <button class="btn" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
        <button class="btn btn-primary" data-focus-sql>${icon("terminal", 16)} SQL 试跑</button>
      </div>
    </div>
    <div class="stat-grid">
      <div class="stat"><div class="stat-top"><span class="stat-label">表</span><span class="stat-icon">${icon("database", 17)}</span></div>
        <div class="stat-value">${overview.tableCount || 0}</div><div class="stat-hint">用户表</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">总行数</span><span class="stat-icon">${icon("file-text", 17)}</span></div>
        <div class="stat-value">${formatNumber(overview.totalRows)}</div><div class="stat-hint">全库</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">数据文件</span><span class="stat-icon">${icon("hard-drive", 17)}</span></div>
        <div class="stat-value" style="font-size:18px">${formatSize(overview.size)}</div><div class="stat-hint">${esc(overview.file || "mysql.db")}</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">服务端版本</span><span class="stat-icon">${icon("shield-check", 17)}</span></div>
        <div class="stat-value" style="font-size:18px">${esc(overview.serverVersion || "16.2")}</div>
        <div class="stat-hint">${formatDate(overview.mtime)}</div></div>
    </div>
    <div class="split">
      <div class="card">
        <div class="card-head"><h2 class="card-title">表</h2>
          <span class="card-meta">${state.tables.length} 张</span></div>
        <div id="pg-table-list" class="list"></div>
      </div>
      <div>
        <div class="card">
          <div class="card-head">
            <div><h2 class="card-title" id="pg-table-title">${esc(state.table || "未选择表")}</h2>
              <p class="card-sub">列结构（PRAGMA table_info）</p></div>
            <span class="card-meta" id="pg-table-meta"></span>
          </div>
          <div class="table-wrap"><table class="table">
            <thead><tr><th>列名</th><th>声明类型</th><th>非空</th><th>主键</th><th>默认值</th></tr></thead>
            <tbody id="pg-columns"></tbody></table></div>
        </div>
        <div class="card">
          <div class="card-head">
            <div><h2 class="card-title">数据预览</h2>
              <p class="card-sub">前 100 行；BLOB 以 \\x 十六进制展示</p></div>
            <span class="card-meta" id="pg-data-meta"></span>
          </div>
          <div class="table-wrap" style="max-height:340px">
            <table class="table"><thead id="pg-data-head"></thead><tbody id="pg-data-body"></tbody></table>
          </div>
        </div>
        <div class="card">
          <div class="card-head">
            <div><h2 class="card-title">SQL 试跑</h2>
              <p class="card-sub">只读：SELECT / SHOW / DESCRIBE / EXPLAIN，最多 500 行</p></div>
            <div class="actions">
              <button class="btn" data-clear-sql>清空</button>
              <button class="btn btn-primary" data-run-sql>${icon("play", 15)} 执行</button>
            </div>
          </div>
          <div class="card-body" style="padding:14px 18px">
            <textarea class="textarea" id="pg-sql" style="min-height:120px;width:100%"
              placeholder="SELECT * FROM ...">${esc(state.sql)}</textarea>
          </div>
          <div id="pg-result"></div>
        </div>
      </div>
    </div>`;
  root.querySelector("[data-refresh]").addEventListener("click", () =>
    render(state.root, state.ctx));
  root.querySelector("[data-focus-sql]").addEventListener("click", () => {
    const box = document.getElementById("pg-sql");
    if (box) {
      box.scrollIntoView({ behavior: "smooth", block: "center" });
      box.focus();
    }
  });
  root.querySelector("[data-clear-sql]").addEventListener("click", () => {
    const box = document.getElementById("pg-sql");
    if (box) {
      box.value = "";
      box.focus();
    }
  });
  root.querySelector("[data-run-sql]").addEventListener("click", runQuery);
  const sqlBox = document.getElementById("pg-sql");
  if (sqlBox) {
    sqlBox.addEventListener("input", () => { state.sql = sqlBox.value; });
  }
  drawTableList();
  bindDemo(root, state.service, { onChange: () => render(state.root, state.ctx) });
}

function drawTableList() {
  const holder = document.getElementById("pg-table-list");
  if (!holder) return;
  holder.innerHTML = state.tables.map((item) => `
    <button class="list-item ${item.name === state.table ? "active" : ""}" data-table="${esc(item.name)}">
      <span class="icon">${icon("database", 16)}</span>
      <span class="list-label">${esc(item.name)}</span>
      <span class="list-badge">${formatNumber(item.rows)}</span></button>`).join("")
    || `<div class="list-empty">还没有表；先用 psql 或 SQL 试跑建一张。</div>`;
  holder.querySelectorAll("[data-table]").forEach((node) => {
    node.addEventListener("click", async () => {
      state.table = node.dataset.table;
      state.sql = `SELECT * FROM "${state.table}" LIMIT 50`;
      const box = document.getElementById("pg-sql");
      if (box) box.value = state.sql;
      drawTableList();
      drawFrameTableTitle();
      await loadTable();
    });
  });
}

function drawFrameTableTitle() {
  const title = document.getElementById("pg-table-title");
  if (title) title.textContent = state.table || "未选择表";
}

// ---------------------------------------------------------------- 表数据

async function loadTable() {
  const columnsHolder = document.getElementById("pg-columns");
  const headHolder = document.getElementById("pg-data-head");
  const bodyHolder = document.getElementById("pg-data-body");
  if (!columnsHolder || !headHolder || !bodyHolder) return;
  columnsHolder.innerHTML = `<tr><td colspan="5">${spinner("读取列结构…")}</td></tr>`;
  headHolder.innerHTML = "";
  bodyHolder.innerHTML = `<tr><td>${spinner("读取数据…")}</td></tr>`;
  try {
    const data = await api.get(
      `/api/${state.service}/table?name=${encodeURIComponent(state.table)}`);
    state.tableData = data;
    drawColumns(data);
    drawData(data);
  } catch (error) {
    columnsHolder.innerHTML = "";
    bodyHolder.innerHTML = "";
    showError(error);
  }
}

function drawColumns(data) {
  const holder = document.getElementById("pg-columns");
  const meta = document.getElementById("pg-table-meta");
  if (!holder) return;
  holder.innerHTML = (data.columns || []).map((column) => `
    <tr><td class="mono">${esc(column.name)}</td>
      <td class="mono muted">${esc(column.type || "—")}</td>
      <td>${column.notNull ? '<span class="badge">NOT NULL</span>' : "—"}</td>
      <td>${column.primaryKey ? '<span class="badge success">PK</span>' : "—"}</td>
      <td class="mono muted">${column.default === null ? "—" : esc(column.default)}</td></tr>`)
    .join("") || `<tr><td colspan="5" class="muted">没有列</td></tr>`;
  if (meta) meta.textContent = `${(data.columns || []).length} 列 · ${formatNumber(data.totalRows)} 行`;
}

function drawData(data) {
  const head = document.getElementById("pg-data-head");
  const body = document.getElementById("pg-data-body");
  const meta = document.getElementById("pg-data-meta");
  if (!head || !body) return;
  const names = data.columnNames || (data.columns || []).map((item) => item.name);
  head.innerHTML = `<tr>${names.map((name) => `<th>${esc(name)}</th>`).join("")}</tr>`;
  body.innerHTML = (data.rows || []).map((row) => `
    <tr>${row.map((value) => `<td class="mono" style="max-width:280px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${cell(value)}</td>`).join("")}</tr>`)
    .join("") || `<tr><td colspan="${Math.max(1, names.length)}">
      <div class="muted" style="padding:14px;text-align:center">这张表还没有数据</div></td></tr>`;
  if (meta) meta.textContent = `显示 ${formatNumber(data.rowCount)} / ${formatNumber(data.totalRows)} 行`;
}

function drawNoTable() {
  const columnsHolder = document.getElementById("pg-columns");
  const headHolder = document.getElementById("pg-data-head");
  const bodyHolder = document.getElementById("pg-data-body");
  if (columnsHolder) {
    columnsHolder.innerHTML = `<tr><td colspan="5"><div class="empty">
      <div class="empty-icon">${icon("database", 24)}</div>
      <h3>还没有表</h3><p>用 psql 连上 5432 建表，或在下方的 SQL 试跑里执行只读查询。</p></div></td></tr>`;
  }
  if (headHolder) headHolder.innerHTML = "";
  if (bodyHolder) {
    bodyHolder.innerHTML = `<tr><td class="muted" style="padding:14px 16px">选择左侧的表后，这里显示前 100 行。</td></tr>`;
  }
}

// ---------------------------------------------------------------- SQL 试跑

async function runQuery() {
  const box = document.getElementById("pg-sql");
  if (!box) return;
  state.sql = box.value;
  state.result = null;
  state.error = "";
  drawResult(spinner("执行中…"));
  try {
    const data = await api.post(`/api/${state.service}/query`, { sql: state.sql });
    state.result = data;
    drawResult();
    toast(`返回 ${data.rowCount} 行`, "success");
    await render(state.root, state.ctx);
  } catch (error) {
    state.error = error.message || String(error);
    drawResult();
    showError(error);
  }
}

function drawResult(placeholder = "") {
  const holder = document.getElementById("pg-result");
  if (!holder) return;
  if (placeholder) {
    holder.innerHTML = `<div class="result-note">${placeholder}</div>`;
    return;
  }
  if (state.error) {
    holder.innerHTML = `<div class="preview-box"><pre>${esc(state.error)}</pre></div>`;
    return;
  }
  if (!state.result) {
    holder.innerHTML = `<div class="result-note">执行只读 SQL 后，结果会显示在这里。</div>`;
    return;
  }
  const result = state.result;
  const names = result.columns || [];
  const rows = result.rows || [];
  const hint = `返回 ${formatNumber(result.rowCount)} 行 · ${result.elapsedMs ?? 0} ms`
    + (result.truncated ? ' · <span class="badge warning">已截断到 500 行</span>' : "");
  holder.innerHTML = `
    <div class="result-note">${hint}</div>
    <div class="table-wrap" style="max-height:360px"><table class="table">
      <thead><tr>${names.map((name) => `<th>${esc(name)}</th>`).join("")}</tr></thead>
      <tbody>${rows.map((row) => `<tr>${row.map((value) =>
        `<td class="mono" style="max-width:300px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${cell(value)}</td>`).join("")}</tr>`).join("")}
      </tbody></table></div>`;
}

// ---------------------------------------------------------------- 小工具

function cell(value) {
  if (value === null || value === undefined) {
    return '<span class="muted">NULL</span>';
  }
  if (typeof value === "boolean") {
    return value ? "true" : "false";
  }
  return esc(String(value));
}

function formatSize(bytes) {
  const value = Number(bytes) || 0;
  if (value < 1024) return `${value} B`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KB`;
  return `${(value / 1024 / 1024).toFixed(1)} MB`;
}

function formatNumber(value) {
  return new Intl.NumberFormat("zh-CN").format(Number(value) || 0);
}
