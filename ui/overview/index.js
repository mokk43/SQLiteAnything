// 概览：当前项目的中间件在线状态、端口与数据规模。
import { api } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { esc, formatBytes, formatNumber, statusBadge } from "../assets/ui.js";

const ICONS = {
  redis: "database",
  mongo: "leaf",
  es: "search",
  neo4j: "git-branch",
  pgwire: "server",
  mysql57: "server",
  mysql80: "server",
  vector: "boxes",
  s3: "hard-drive",
  kafka: "radio",
  mqtt: "radio",
  nacos: "network",
};

export async function render(root, ctx) {
  const data = await api.get("/api/overview");
  ctx.overview = data;
  const mw = data.middleware || [];
  const online = mw.filter((item) => item.running).length;
  const totalSize = mw.reduce((sum, item) => sum + (item.dataSize || 0), 0);
  const s3 = data.s3;
  const nacos = data.nacos;
  const project = data.project || {};
  const projects = data.projects || [];

  root.innerHTML = `
    <div class="page-head">
      <div>
        <h1 class="page-title">概览</h1>
        <p class="page-sub">${esc(project.name || "—")} · <span class="mono">${esc(data.dataDir || "")}</span>
          · ${projects.length} 个项目 · ${mw.length} 个中间件</p>
      </div>
      <div class="actions">
        <a class="btn" href="#/performance">${icon("activity", 16)} 性能监控</a>
        <a class="btn" href="#/settings">${icon("settings", 16)} 管理服务</a>
        <a class="btn" href="#/completeness">${icon("shield-check", 16)} 能力覆盖</a>
        <button class="btn btn-primary" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
      </div>
    </div>

    <div class="stat-grid">
      <div class="stat">
        <div class="stat-top"><span class="stat-label">在线中间件</span>
          <span class="stat-icon">${icon("activity", 17)}</span></div>
        <div class="stat-value">${online}<span class="muted" style="font-size:14px;font-weight:500"> / ${mw.length}</span></div>
        <div class="stat-hint">按监听端口探测</div>
      </div>
      <div class="stat">
        <div class="stat-top"><span class="stat-label">对象存储</span>
          <span class="stat-icon">${icon("hard-drive", 17)}</span></div>
        <div class="stat-value">${s3
          ? `${formatNumber(s3.buckets || 0)} <span class="muted" style="font-size:13px;font-weight:500">桶</span>`
          : "—"}</div>
        <div class="stat-hint">${s3
          ? `${formatNumber(s3.objects || 0)} 个对象 · ${formatBytes(s3.bytes || 0)}`
          : "服务未启动 · 未读取数据"}</div>
      </div>
      <div class="stat">
        <div class="stat-top"><span class="stat-label">注册配置</span>
          <span class="stat-icon">${icon("network", 17)}</span></div>
        <div class="stat-value">${nacos
          ? `${formatNumber(nacos.services || 0)} <span class="muted" style="font-size:13px;font-weight:500">服务</span>`
          : "—"}</div>
        <div class="stat-hint">${nacos
          ? `${formatNumber(nacos.instances || 0)} 实例 · ${formatNumber(nacos.configs || 0)} 配置`
          : "服务未启动 · 未读取数据"}</div>
      </div>
      <div class="stat">
        <div class="stat-top"><span class="stat-label">数据文件</span>
          <span class="stat-icon">${icon("layers", 17)}</span></div>
        <div class="stat-value">${formatBytes(totalSize)}</div>
        <div class="stat-hint">${mw.filter((item) => item.hasData).length} 个 .db 已落盘</div>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <div>
          <h2 class="card-title">中间件与端口</h2>
          <p class="card-sub">端口与在线状态来自服务管理器，启停或改端口后即时更新</p>
        </div>
        <div class="actions">
          <a class="btn btn-sm" href="#/performance">${icon("activity", 15)} 看指标</a>
          <button class="btn btn-sm" data-refresh>${icon("refresh-cw", 15)} 刷新</button>
        </div>
      </div>
      <div class="card-body">
        <div class="mw-grid">
          ${mw.map((item) => middlewareCard(item)).join("")}
        </div>
      </div>
    </div>`;

  root.querySelectorAll("[data-refresh]").forEach((button) => {
    button.addEventListener("click", () => render(root, ctx));
  });
  return { refresh: () => render(root, ctx), title: "概览" };
}

function middlewareCard(item) {
  const iconName = ICONS[item.name] || "boxes";
  const stats = item.stats || null;
  let meta;
  if (item.name === "s3" && stats) {
    meta = `${formatNumber(stats.buckets || 0)} 桶 · ${formatNumber(stats.objects || 0)} 对象 · ${formatBytes(stats.bytes || 0)}`;
  } else if (item.name === "nacos" && stats) {
    meta = `${formatNumber(stats.services || 0)} 服务 · ${formatNumber(stats.instances || 0)} 实例 · ${formatNumber(stats.configs || 0)} 配置`;
  } else {
    meta = `${item.dataFile} · ${formatBytes(item.dataSize || 0)}`;
  }
  const consoleAction = item.console
    ? `<a class="btn btn-sm" href="#/${item.name}">${icon("arrow-up-right", 14)} 打开</a>`
    : `<span class="badge outline">控制台规划中</span>`;
  return `<div class="mw-card ${item.console ? "" : "disabled"}">
    <div class="mw-icon">${icon(iconName, 20)}</div>
    <div class="mw-main">
      <div class="mw-name">${esc(item.label)} ${statusBadge(item.running)}</div>
      <div class="mw-meta"><span class="mono">:${item.port || "—"}</span><span>${esc(meta)}</span></div>
    </div>
    <div class="mw-side">${consoleAction}</div>
  </div>`;
}
