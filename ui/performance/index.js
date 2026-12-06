// 性能监控：轮询 /api/metrics，展示进程与各中间件的连接/请求/数据指标。
// 请求速率由两次采样之差计算；数据来自控制台同进程，不额外打开中间件数据库。
import { api } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { emptyState, esc, formatBytes, formatNumber, statusBadge } from "../assets/ui.js";

const HISTORY = 60;
const state = {
  timer: null,
  interval: 2000,
  paused: false,
  previous: null,
  samples: [],           // [{ts, totalRate, connections}]
  perService: new Map(), // name -> [rate...]
  lastData: null,
};

const COLORS = ["#2563eb", "#0f9d6e", "#d97706", "#7c3aed", "#db2777", "#0891b2", "#65a30d", "#dc2626", "#4f46e5", "#0d9488"];

export async function render(root, ctx) {
  stopTimer();
  state.previous = null;
  state.samples = [];
  state.perService.clear();
  root.innerHTML = `
    <div id="perf-root">
      <div class="page-head">
        <div>
          <h1 class="page-title">性能监控</h1>
          <p class="page-sub">进程与中间件实时指标 · 每 ${state.interval / 1000} 秒采样 · 数据来自当前 serve 进程</p>
        </div>
        <div class="actions">
          <select class="select" id="perf-interval" style="width:120px" title="采样频率">
            <option value="1000" ${state.interval === 1000 ? "selected" : ""}>1 秒</option>
            <option value="2000" ${state.interval === 2000 ? "selected" : ""}>2 秒</option>
            <option value="5000" ${state.interval === 5000 ? "selected" : ""}>5 秒</option>
          </select>
          <button class="btn" id="perf-pause">${icon("play", 15)} 暂停</button>
          <button class="btn btn-primary" id="perf-refresh">${icon("refresh-cw", 16)} 刷新</button>
        </div>
      </div>
      <div class="stat-grid" id="perf-stats">
        ${statSkeleton()}
      </div>
      <div class="card" style="margin-bottom:18px">
        <div class="card-head">
          <div><h2 class="card-title">总请求速率</h2>
            <p class="card-sub">最近 ${HISTORY} 次采样 · 所有中间件请求数之和的每秒增量</p></div>
          <span class="badge outline" id="perf-window">—</span>
        </div>
        <div class="card-body" style="padding:14px 18px">
          <svg class="perf-chart" id="perf-chart" viewBox="0 0 960 220" preserveAspectRatio="none" role="img" aria-label="请求速率图"></svg>
        </div>
      </div>
      <div class="card">
        <div class="card-head">
          <div><h2 class="card-title">中间件指标</h2>
            <p class="card-sub">当前连接 / 累计连接 / 累计请求 / 数据文件；请求数为进程内计数，服务重启后归零</p></div>
          <span class="muted" style="font-size:12px" id="perf-updated">—</span>
        </div>
        <div id="perf-table">${emptyState({ iconName: "activity", title: "采样中…", text: "正在读取 /api/metrics" })}</div>
      </div>
      <p class="muted" style="font-size:12px;margin-top:14px">
        说明：RSS / CPU 来自 Python 进程；请求数按协议层计数（RESP 命令、HTTP 请求、MQTT 报文、Bolt 消息等）。
        本页只在打开时轮询，离开页面自动停止。
      </p>
    </div>`;

  root.querySelector("#perf-refresh").addEventListener("click", () => sample());
  root.querySelector("#perf-pause").addEventListener("click", () => togglePause(root));
  root.querySelector("#perf-interval").addEventListener("change", (event) => {
    state.interval = Number(event.target.value) || 2000;
    restartTimer();
    const sub = root.querySelector(".page-sub");
    if (sub) sub.textContent = `进程与中间件实时指标 · 每 ${state.interval / 1000} 秒采样 · 数据来自当前 serve 进程`;
  });
  state.paused = false;
  updatePauseButton(root);
  await sample();
  startTimer();
  return {
    refresh: () => render(root, ctx),
    title: "性能监控",
    subtitle: "进程 / 连接 / 请求 / 数据文件",
  };
}

function startTimer() {
  stopTimer();
  if (state.paused) return;
  state.timer = setInterval(() => {
    if (!document.getElementById("perf-root")) { stopTimer(); return; }
    sample();
  }, state.interval);
}

function stopTimer() {
  if (state.timer) clearInterval(state.timer);
  state.timer = null;
}

function restartTimer() {
  stopTimer();
  startTimer();
}

function togglePause(root) {
  state.paused = !state.paused;
  updatePauseButton(root);
  if (state.paused) stopTimer();
  else startTimer();
}

function updatePauseButton(root) {
  const button = root.querySelector("#perf-pause");
  if (!button) return;
  button.innerHTML = state.paused
    ? `${icon("play", 15)} 继续`
    : `${icon("pause", 15)} 暂停`;
}

async function sample() {
  try {
    const data = await api.get("/api/metrics");
    consume(data);
  } catch (error) {
    const holder = document.getElementById("perf-table");
    if (holder) {
      holder.innerHTML = emptyState({
        iconName: "circle-alert", title: "指标读取失败", text: error.message || String(error),
      });
    }
  }
}

function consume(data) {
  const now = Number(data.timestamp) * 1000 || Date.now();
  const previous = state.previous;
  let totalRate = 0;
  const rates = new Map();
  for (const service of data.services || []) {
    let rate = 0;
    if (previous) {
      const old = previous.services.find((item) => item.name === service.name);
      const dt = Math.max(0.001, (now - previous.now) / 1000);
      if (old) rate = Math.max(0, Number(service.requests) - Number(old.requests)) / dt;
    }
    rates.set(service.name, rate);
    totalRate += rate;
    const list = state.perService.get(service.name) || [];
    list.push(rate);
    if (list.length > HISTORY) list.shift();
    state.perService.set(service.name, list);
  }
  // 控制台自身也作为一项指标（/api/metrics 轮询本身就是请求）
  let uiRate = 0;
  if (previous && previous.ui && data.ui) {
    const dt = Math.max(0.001, (now - previous.now) / 1000);
    uiRate = Math.max(0, Number(data.ui.requests) - Number(previous.ui.requests)) / dt;
    totalRate += uiRate;
  }
  const uiList = state.perService.get("__ui__") || [];
  uiList.push(uiRate);
  if (uiList.length > HISTORY) uiList.shift();
  state.perService.set("__ui__", uiList);
  state.samples.push({
    ts: now,
    totalRate,
    connections: Number(data.totals?.connections) || 0,
  });
  if (state.samples.length > HISTORY) state.samples.shift();

  // CPU 百分比：两次采样之间 CPU 秒数的增量 / 墙钟增量
  let cpuPercent = 0;
  if (previous && data.process) {
    const dt = Math.max(0.001, (now - previous.now) / 1000);
    cpuPercent = Math.max(0, Number(data.process.cpuSeconds) - Number(previous.process.cpuSeconds || 0)) / dt * 100;
  }

  state.previous = {
    now,
    services: data.services || [],
    ui: data.ui || {},
    process: data.process || {},
  };
  state.lastData = data;
  drawStats(data, totalRate, cpuPercent);
  drawChart();
  drawTable(data, rates, uiRate);
  const updated = document.getElementById("perf-updated");
  if (updated) updated.textContent = `最近采样 ${new Date(now).toLocaleTimeString("zh-CN")}`;
  const windowBadge = document.getElementById("perf-window");
  if (windowBadge) windowBadge.textContent = `${state.samples.length} / ${HISTORY} 个采样点`;
}

function statSkeleton() {
  return `
    <div class="stat"><div class="stat-top"><span class="stat-label">在线服务</span><span class="stat-icon">${icon("activity", 17)}</span></div><div class="stat-value">—</div><div class="stat-hint">—</div></div>
    <div class="stat"><div class="stat-top"><span class="stat-label">当前连接</span><span class="stat-icon">${icon("plug", 17)}</span></div><div class="stat-value">—</div><div class="stat-hint">—</div></div>
    <div class="stat"><div class="stat-top"><span class="stat-label">累计请求</span><span class="stat-icon">${icon("zap", 17)}</span></div><div class="stat-value">—</div><div class="stat-hint">—</div></div>
    <div class="stat"><div class="stat-top"><span class="stat-label">请求速率</span><span class="stat-icon">${icon("gauge", 17)}</span></div><div class="stat-value">—</div><div class="stat-hint">—</div></div>
    <div class="stat"><div class="stat-top"><span class="stat-label">进程内存</span><span class="stat-icon">${icon("cpu", 17)}</span></div><div class="stat-value">—</div><div class="stat-hint">—</div></div>
    <div class="stat"><div class="stat-top"><span class="stat-label">数据文件</span><span class="stat-icon">${icon("hard-drive", 17)}</span></div><div class="stat-value">—</div><div class="stat-hint">—</div></div>`;
}

function drawStats(data, totalRate, cpuPercent) {
  const holder = document.getElementById("perf-stats");
  if (!holder) return;
  const totals = data.totals || {};
  const process = data.process || {};
  const services = data.services || [];
  holder.innerHTML = `
    <div class="stat"><div class="stat-top"><span class="stat-label">在线服务</span><span class="stat-icon">${icon("activity", 17)}</span></div>
      <div class="stat-value">${totals.online || 0}<span class="muted" style="font-size:14px;font-weight:500"> / ${totals.total || 0}</span></div>
      <div class="stat-hint">按进程内运行表</div></div>
    <div class="stat"><div class="stat-top"><span class="stat-label">当前连接</span><span class="stat-icon">${icon("plug", 17)}</span></div>
      <div class="stat-value">${formatNumber(totals.connections)}</div>
      <div class="stat-hint">累计接入 ${formatNumber(totals.accepted)}</div></div>
    <div class="stat"><div class="stat-top"><span class="stat-label">累计请求</span><span class="stat-icon">${icon("zap", 17)}</span></div>
      <div class="stat-value">${formatNumber(totals.requests)}</div>
      <div class="stat-hint">含控制台自身</div></div>
    <div class="stat"><div class="stat-top"><span class="stat-label">请求速率</span><span class="stat-icon">${icon("gauge", 17)}</span></div>
      <div class="stat-value">${totalRate < 10 ? totalRate.toFixed(1) : formatNumber(Math.round(totalRate))}<span class="muted" style="font-size:13px;font-weight:500">/s</span></div>
      <div class="stat-hint">所有中间件 + 控制台</div></div>
    <div class="stat"><div class="stat-top"><span class="stat-label">进程内存</span><span class="stat-icon">${icon("cpu", 17)}</span></div>
      <div class="stat-value" style="font-size:20px">${formatBytes(process.rss || 0)}</div>
      <div class="stat-hint">CPU ${cpuPercent.toFixed(1)}% · ${process.threads || 0} 线程</div></div>
    <div class="stat"><div class="stat-top"><span class="stat-label">数据文件</span><span class="stat-icon">${icon("hard-drive", 17)}</span></div>
      <div class="stat-value" style="font-size:20px">${formatBytes(totals.dataSize || 0)}</div>
      <div class="stat-hint">含 WAL · ${services.length} 个中间件</div></div>`;
}

function drawChart() {
  const svg = document.getElementById("perf-chart");
  if (!svg) return;
  const width = 960;
  const height = 220;
  const pad = { left: 44, right: 16, top: 16, bottom: 26 };
  const samples = state.samples;
  if (samples.length < 2) {
    svg.innerHTML = `<text x="${width / 2}" y="${height / 2}" text-anchor="middle" class="graph-loading">等待第二个采样点…</text>`;
    return;
  }
  const max = Math.max(1, ...samples.map((item) => item.totalRate)) * 1.08;
  const plotW = width - pad.left - pad.right;
  const plotH = height - pad.top - pad.bottom;
  const x = (index) => pad.left + (index / (samples.length - 1)) * plotW;
  const y = (value) => pad.top + plotH - (value / max) * plotH;
  const points = samples.map((item, index) => `${x(index).toFixed(1)},${y(item.totalRate).toFixed(1)}`).join(" ");
  const area = `${pad.left},${pad.top + plotH} ${points} ${pad.left + plotW},${pad.top + plotH}`;
  const tickLabel = (value) => (max >= 10 ? formatNumber(Math.round(value)) : value.toFixed(1));
  const gridLines = [0, 0.25, 0.5, 0.75, 1].map((ratio) => {
    const gy = pad.top + plotH - ratio * plotH;
    return `<line x1="${pad.left}" y1="${gy}" x2="${pad.left + plotW}" y2="${gy}" class="chart-grid"/>
      <text x="${pad.left - 8}" y="${gy + 4}" text-anchor="end" class="chart-axis">${tickLabel(max * ratio)}</text>`;
  }).join("");
  svg.innerHTML = `
    <defs><linearGradient id="perf-fill" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="#2563eb" stop-opacity=".28"></stop>
      <stop offset="100%" stop-color="#2563eb" stop-opacity="0"></stop>
    </linearGradient></defs>
    ${gridLines}
    <polygon points="${area}" fill="url(#perf-fill)"></polygon>
    <polyline points="${points}" fill="none" stroke="#2563eb" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round"></polyline>
    <text x="${pad.left}" y="${height - 6}" class="chart-axis">${formatTime(samples[0].ts)}</text>
    <text x="${pad.left + plotW}" y="${height - 6}" text-anchor="end" class="chart-axis">${formatTime(samples[samples.length - 1].ts)}</text>`;
}

function drawTable(data, rates, uiRate) {
  const holder = document.getElementById("perf-table");
  if (!holder) return;
  const services = data.services || [];
  if (!services.length) {
    holder.innerHTML = emptyState({
      iconName: "activity",
      title: "没有可观测的中间件",
      text: "当前控制台没有接入服务管理器，或当前项目还没有启动服务。用 python main.py serve 启动后可看到各中间件指标。",
    });
    return;
  }
  const rows = services.map((service, index) => {
    const rate = rates.get(service.name) || 0;
    const color = COLORS[index % COLORS.length];
    const size = Number(service.dataSize || 0) + Number(service.walSize || 0);
    return `<tr>
      <td><div class="perf-name"><span class="perf-dot" style="background:${color}"></span>${esc(service.label)}
        <span class="muted" style="font-size:11px">${esc(service.kind || "")}</span></div></td>
      <td>${statusBadge(service.running)}</td>
      <td class="mono">${service.port || "—"}</td>
      <td>${formatDuration(service.uptime)}</td>
      <td class="right mono">${formatNumber(service.connections)}</td>
      <td class="right mono">${formatNumber(service.accepted)}</td>
      <td class="right mono">${formatNumber(service.requests)}</td>
      <td class="right mono">${rate ? rate.toFixed(1) : "0.0"}<span class="muted">/s</span></td>
      <td class="right mono">${formatBytes(size)}</td>
      <td>${sparkline(service.name, color)}</td>
      <td>${service.error ? `<span class="badge danger" title="${esc(service.error)}">异常</span>` : `<span class="muted">—</span>`}</td>
    </tr>`;
  }).join("");
  const ui = data.ui || {};
  const uiRow = ui.running ? `<tr class="perf-ui-row">
      <td><div class="perf-name"><span class="perf-dot" style="background:var(--accent)"></span>Web 控制台
        <span class="muted" style="font-size:11px">管理界面</span></div></td>
      <td>${statusBadge(true)}</td>
      <td class="mono">${ui.port || "—"}</td>
      <td>${formatDuration(ui.uptime)}</td>
      <td class="right mono">${formatNumber(ui.connections)}</td>
      <td class="right mono">${formatNumber(ui.accepted)}</td>
      <td class="right mono">${formatNumber(ui.requests)}</td>
      <td class="right mono">${uiRate ? uiRate.toFixed(1) : "0.0"}<span class="muted">/s</span></td>
      <td class="right mono">—</td>
      <td>${sparkline("__ui__", "var(--accent)")}</td>
      <td><span class="muted">—</span></td>
    </tr>` : "";
  holder.innerHTML = `<div class="table-wrap"><table class="table perf-table">
    <thead><tr>
      <th>服务</th><th>状态</th><th>端口</th><th>运行时长</th>
      <th class="right">当前连接</th><th class="right">累计连接</th><th class="right">累计请求</th>
      <th class="right">请求/秒</th><th class="right">数据大小</th><th>趋势</th><th>错误</th>
    </tr></thead><tbody>${rows}${uiRow}</tbody></table></div>`;
}

function sparkline(name, color) {
  const values = state.perService.get(name) || [];
  if (values.length < 2) return `<span class="muted" style="font-size:11px">—</span>`;
  const max = Math.max(1, ...values);
  const width = 110;
  const height = 26;
  const points = values.map((value, index) =>
    `${((index / (values.length - 1)) * width).toFixed(1)},${(height - (value / max) * (height - 2) - 1).toFixed(1)}`).join(" ");
  return `<svg class="sparkline" viewBox="0 0 ${width} ${height}" preserveAspectRatio="none" aria-hidden="true">
    <polyline points="${points}" fill="none" stroke="${color}" stroke-width="1.6" stroke-linejoin="round" stroke-linecap="round"></polyline>
  </svg>`;
}

function formatDuration(seconds) {
  const value = Math.max(0, Number(seconds) || 0);
  if (value < 60) return `${value.toFixed(0)} 秒`;
  if (value < 3600) return `${Math.floor(value / 60)} 分 ${Math.floor(value % 60)} 秒`;
  if (value < 86400) return `${Math.floor(value / 3600)} 时 ${Math.floor((value % 3600) / 60)} 分`;
  return `${Math.floor(value / 86400)} 天 ${Math.floor((value % 86400) / 3600)} 时`;
}

function formatTime(ts) {
  const date = new Date(ts);
  const pad = (value) => String(value).padStart(2, "0");
  return `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}
