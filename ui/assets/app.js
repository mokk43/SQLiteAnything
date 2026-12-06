// SQLiteAnything Web Console 外壳：侧栏、路由、主题、刷新。
import { api } from "./api.js";
import { icon } from "./icons.js";
import { esc, openModal, showError, toast } from "./ui.js";
import * as overviewPage from "../overview/index.js";
import * as performancePage from "../performance/index.js";
import * as redisPage from "../redis/index.js";
import * as mongoPage from "../mongo/index.js";
import * as esPage from "../es/index.js";
import * as neo4jPage from "../neo4j/index.js";
import * as pgwirePage from "../pgwire/index.js";
import * as mysqlPage from "../mysql/index.js";
import * as vectorPage from "../vector/index.js";
import * as s3Page from "../s3/index.js";
import * as kafkaPage from "../kafka/index.js";
import * as mqttPage from "../mqtt/index.js";
import * as nacosPage from "../nacos/index.js";
import * as completenessPage from "../completeness/index.js";
import * as settingsPage from "../settings/index.js";

const NAV = [
  { section: "overview", label: "概览", icon: "layout-dashboard", page: overviewPage, group: "workbench" },
  { section: "performance", label: "性能监控", icon: "activity", page: performancePage, group: "workbench" },
  { section: "settings", label: "设置", icon: "settings", page: settingsPage, group: "workbench" },
  { section: "mysql57", label: "MySQL 5.7", icon: "server", page: mysqlPage, category: "relational" },
  { section: "mysql80", label: "MySQL 8.0", icon: "server", page: mysqlPage, category: "relational" },
  { section: "pgwire", label: "PostgreSQL", icon: "server", page: pgwirePage, category: "relational" },
  { section: "redis", label: "Redis", icon: "database", page: redisPage, category: "nonrelational" },
  { section: "mongo", label: "MongoDB", icon: "leaf", page: mongoPage, category: "nonrelational" },
  { section: "neo4j", label: "Neo4j", icon: "git-branch", page: neo4jPage, category: "nonrelational" },
  { section: "vector", label: "Qdrant", icon: "boxes", page: vectorPage, category: "vector" },
  { section: "es", label: "Elasticsearch", icon: "search", page: esPage, category: "search" },
  { section: "kafka", label: "Kafka", icon: "radio", page: kafkaPage, category: "messaging" },
  { section: "mqtt", label: "MQTT", icon: "radio", page: mqttPage, category: "messaging" },
  { section: "s3", label: "MinIO", icon: "hard-drive", page: s3Page, category: "storage" },
  { section: "nacos", label: "Nacos", icon: "network", page: nacosPage, category: "governance" },
  { section: "completeness", label: "能力覆盖", icon: "shield-check", page: completenessPage, group: "workbench" },
];

//: 侧栏的中间件分类（顺序即展示顺序）
const CATEGORIES = [
  { id: "relational", title: "关系型" },
  { id: "nonrelational", title: "非关系型" },
  { id: "vector", title: "向量库" },
  { id: "search", title: "搜索" },
  { id: "messaging", title: "消息通信" },
  { id: "storage", title: "对象存储" },
  { id: "governance", title: "服务治理" },
];


const state = {
  route: null,
  page: null,
  overview: null,
  refreshing: false,
};

// ---------------------------------------------------------------- 路由

function parseRoute() {
  const raw = (location.hash || "#/overview").replace(/^#\/?/, "");
  const [pathPart, queryPart] = raw.split("?");
  const parts = pathPart.split("/").filter(Boolean);
  const params = new URLSearchParams(queryPart || "");
  const section = parts[0] || "overview";
  return { raw, section, parts: parts.slice(1), params };
}

function navigate(path) {
  const target = path.startsWith("#") ? path : `#/${path.replace(/^\/+/, "")}`;
  if (location.hash === target) {
    renderCurrent();
  } else {
    location.hash = target;
  }
}

function setTitle(title, subtitle = "") {
  const node = document.getElementById("topbar-title");
  if (!node) return;
  node.innerHTML = esc(title) + (subtitle ? ` <span class="muted">/ ${esc(subtitle)}</span>` : "");
  document.title = `${title} · SQLiteAnything`;
}

// ---------------------------------------------------------------- 外壳

function shellHTML() {
  const navItem = (item, active) => `
    <a class="nav-item ${active ? "active" : ""}" href="#/${item.section}" data-nav="${item.section}">
      <span class="nav-icon">${icon(item.icon, 17)}</span>
      <span class="nav-label">${esc(item.label)}</span>
    </a>`;
  return `
  <aside class="sidebar" id="sidebar">
    <div class="sidebar-inner">
      <div class="brand">
        <div class="brand-mark">${icon("database", 24)}</div>
        <div class="brand-text">
          <div class="brand-name">SQLiteAnything</div>
          <div class="brand-sub" id="brand-sub">单文件 · 多中间件</div>
        </div>
      </div>
      <nav class="nav">
        <div class="nav-section">
          <div class="nav-section-title">工作台</div>
          ${NAV.filter((item) => item.group === "workbench").map((item) => navItem(item, false)).join("")}
        </div>
        ${CATEGORIES.map((category) => `
        <div class="nav-section">
          <div class="nav-section-title">${category.title}</div>
          ${NAV.filter((item) => item.category === category.id).map((item) => navItem(item, false)).join("")}
        </div>`).join("")}
      </nav>
      <div class="sidebar-footer">
        <div class="sidebar-footer-row"><span class="dot up"></span><span>本地运行 · 离线可用</span></div>
        <div>纯标准库 · 单文件 SQLite</div>
      </div>
    </div>
  </aside>
  <div class="main">
    <header class="topbar">
      <button class="icon-btn menu-toggle" id="menu-toggle" aria-label="收起或展开侧栏" title="收起 / 展开侧栏">${icon("menu", 18)}</button>
      <div class="topbar-left">
        <div class="topbar-title" id="topbar-title">概览</div>
      </div>
      <div class="topbar-actions">
        <select class="select project-select" id="project-switch" title="切换项目"></select>
        <button class="icon-btn" id="btn-refresh" title="刷新当前页面">${icon("refresh-cw", 17)}</button>
        <button class="icon-btn" id="btn-theme" title="切换深浅色">${icon("moon", 17)}</button>
        <button class="icon-btn" id="btn-help" title="关于与快捷键">${icon("circle-help", 17)}</button>
      </div>
    </header>
    <div class="content" id="view"></div>
  </div>
  <div id="toasts"></div>`;
}

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  localStorage.setItem("sa-theme", theme);
  const button = document.getElementById("btn-theme");
  if (button) button.innerHTML = icon(theme === "dark" ? "sun" : "moon", 17);
}

function initTheme() {
  const saved = localStorage.getItem("sa-theme");
  const preferred = window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches
    ? "dark" : "light";
  applyTheme(saved || preferred);
}

function updateNav(section) {
  document.querySelectorAll("[data-nav]").forEach((node) => {
    node.classList.toggle("active", node.dataset.nav === section);
  });
}

function updateSidebarStatus(overview) {  if (!overview || !overview.middleware) return;
  const brandSub = document.getElementById("brand-sub");
  if (brandSub) {
    const project = overview.project && overview.project.name;
    brandSub.textContent = project
      ? `${project} · ${overview.middleware.length} 个中间件`
      : `单文件 · ${overview.middleware.length} 个中间件`;
  }
}

// ---------------------------------------------------------------- 侧栏折叠

function isMobile() {
  return window.matchMedia && window.matchMedia("(max-width: 900px)").matches;
}

function updateSidebarToggle() {
  const menu = document.getElementById("menu-toggle");
  if (menu) {
    const collapsed = document.body.classList.contains("sidebar-collapsed");
    menu.title = isMobile() ? "打开导航" : (collapsed ? "展开侧栏" : "收起侧栏");
  }
}

function toggleSidebar() {
  const sidebar = document.getElementById("sidebar");
  if (!sidebar) return;
  if (isMobile()) {
    sidebar.classList.toggle("open");
    return;
  }
  const collapsed = document.body.classList.toggle("sidebar-collapsed");
  localStorage.setItem("sa-sidebar", collapsed ? "1" : "0");
  updateSidebarToggle();
}

function initSidebar() {
  if (localStorage.getItem("sa-sidebar") === "1") {
    document.body.classList.add("sidebar-collapsed");
  }
  updateSidebarToggle();
  window.addEventListener("resize", updateSidebarToggle);
}

function renderProjectSwitch() {
  const select = document.getElementById("project-switch");
  if (!select) return;
  const overview = state.overview || {};
  const projects = overview.projects || [];
  const active = overview.project ? overview.project.id : "";
  if (!projects.length) {
    select.classList.add("hidden");
    return;
  }
  select.classList.remove("hidden");
  select.innerHTML = projects.map((project) => `
    <option value="${esc(project.id)}" ${project.id === active ? "selected" : ""}>
      ${esc(project.name)}
    </option>`).join("");
  select.title = `当前项目：${active}（切换只影响控制台读写的数据）`;
}

async function switchProject(projectId) {
  if (!projectId) return;
  const select = document.getElementById("project-switch");
  if (select) select.disabled = true;
  try {
    await api.post(`/api/projects/${encodeURIComponent(projectId)}/activate`);
    state.overview = await loadOverview();
    renderProjectSwitch();
    await renderCurrent();
    const name = state.overview && state.overview.project
      ? state.overview.project.name : projectId;
    toast(`已切换到项目 ${name}`, "success");
  } catch (error) {
    showError(error);
    renderProjectSwitch();
  } finally {
    if (select) select.disabled = false;
  }
}

// ---------------------------------------------------------------- 页面

function middlewareMeta(name) {
  const list = (state.overview && state.overview.middleware) || [];
  return list.find((item) => item.name === name) || null;
}

/** 服务未启动时的整页状态：不显示任何数据，只给“启动服务 / 去设置”。 */
function renderServiceDown(view, section, error = {}) {
  const meta = middlewareMeta(section) || {};
  const label = error.label || meta.label || section;
  const port = error.port ?? meta.port ?? "";
  const entry = NAV.find((item) => item.section === section);
  const title = entry ? entry.label : label;
  setTitle(title, "服务未启动");
  view.innerHTML = `
    <div class="page-head">
      <div><h1 class="page-title">${esc(title)}</h1>
        <p class="page-sub">服务未启动 · 控制台不绕过服务直接读写数据文件</p></div>
      <div class="actions"><a class="btn" href="#/settings">${icon("settings", 16)} 服务与端口</a></div>
    </div>
    <div class="card">
      <div class="empty">
        <div class="empty-icon">${icon("unplug", 26)}</div>
        <h3>${esc(label)} 服务未启动</h3>
        <p>端口 ${esc(String(port))} 当前没有监听，所以这里不读取也不写入 ${esc(label)} 的数据。</p>
        <div class="actions" style="justify-content:center">
          <button class="btn btn-primary" data-start-service>${icon("play", 16)} 启动 ${esc(label)}</button>
          <a class="btn" href="#/settings">打开设置</a>
        </div>
      </div>
    </div>`;
  const button = view.querySelector("[data-start-service]");
  if (button) {
    button.addEventListener("click", async () => {
      const original = button.innerHTML;
      button.disabled = true;
      button.innerHTML = `<span class="spinner"></span> 启动中…`;
      try {
        await api.post(`/api/services/${encodeURIComponent(section)}/start`);
        toast(`${label} 已启动`, "success");
        state.overview = await loadOverview();
        await renderCurrent();
      } catch (err) {
        showError(err);
        button.disabled = false;
        button.innerHTML = original;
      }
    });
  }
}

async function renderCurrent() {
  const route = parseRoute();
  state.route = route;
  const view = document.getElementById("view");
  if (!view) return;
  updateNav(route.section);
  const entry = NAV.find((item) => item.section === route.section) || NAV[0];
  setTitle(entry.label);
  view.innerHTML = `<div class="loading-line"><span class="spinner"></span> 加载中…</div>`;
  state.page = null;
  const ctx = {
    route,
    navigate,
    setTitle,
    overview: state.overview,
    reloadOverview: loadOverview,
  };
  try {
    const page = await entry.page.render(view, ctx);
    state.page = page || null;
    if (page && page.title) setTitle(page.title, page.subtitle || "");
  } catch (error) {
    if (error && error.code === "ServiceNotRunning") {
      renderServiceDown(view, route.section, error);
      return;
    }
    showError(error);
    view.innerHTML = `<div class="card"><div class="empty">
      <div class="empty-icon">${icon("circle-alert", 24)}</div>
      <h3>页面加载失败</h3>
      <p>${esc(error.message || String(error))}</p>
      <button class="btn" id="error-retry">${icon("rotate-ccw", 16)} 重试</button>
    </div></div>`;
    const retry = document.getElementById("error-retry");
    if (retry) retry.addEventListener("click", renderCurrent);
  }
}

async function loadOverview() {
  try {
    state.overview = await api.get("/api/overview");
    updateSidebarStatus(state.overview);
    renderProjectSwitch();
    return state.overview;
  } catch (error) {
    // 概览失败不阻塞其它页面；侧栏状态保持 —
    return null;
  }
}

function refreshCurrent() {
  if (state.refreshing) return;
  state.refreshing = true;
  const button = document.getElementById("btn-refresh");
  if (button) button.innerHTML = `<span class="spinner"></span>`;
  Promise.resolve(state.page && state.page.refresh ? state.page.refresh() : renderCurrent())
    .catch(showError)
    .finally(() => {
      state.refreshing = false;
      if (button) button.innerHTML = icon("refresh-cw", 17);
    });
}

// ---------------------------------------------------------------- 帮助

function showHelp() {
  openModal({
    title: "关于 SQLiteAnything 控制台",
    body: `
      <div class="soft" style="font-size:13px;line-height:1.75">
        <p style="margin-top:0">这是 SQLiteAnything 的本地 Web 控制台：直接读写当前项目的
        <code class="mono">data/</code> 下 SQLite 文件，不经过业务协议端口。顶部切换项目；
        「设置」里可以启停服务、改端口、新建项目，改动写回 <code class="mono">config.jsonc</code>。</p>
        <p><b>当前可用的控制台</b></p>
        <ul style="margin:6px 0 0;padding-left:20px">
          <li>概览：当前项目、在线中间件、端口与数据规模</li>
          <li>性能监控：进程与各中间件的连接数、请求速率、运行时长、数据文件</li>
          <li>设置：项目、服务启停/端口、监听地址、数据目录与日志（写回 config.jsonc）</li>
          <li>Redis：逻辑库、键空间、类型化值、TTL</li>
          <li>MongoDB：库/集合、文档 JSON 查询与增删改</li>
          <li>Elasticsearch：索引、文档分页、q 检索与 DSL</li>
          <li>Neo4j：节点/关系、图谱视图、Cypher 查询</li>
          <li>PostgreSQL：表结构、数据预览、只读 SQL 试跑</li>
          <li>Qdrant：集合、点、相似度检索</li>
          <li>对象存储：桶、对象上传/下载/预览、目录、批量删除</li>
          <li>Kafka：topic、分区 offset、消息读取/生产</li>
          <li>MQTT：保留消息、会话订阅、发布测试消息</li>
          <li>注册配置：服务、实例、心跳、配置、历史版本、命名空间</li>
          <li>能力覆盖：各中间件的实现完整度与真实环境对比登记</li>
        </ul>
        <p>每个中间件控制台右上角都有「载入示例 / 清空示例」：示例数据命名固定，
        清理时不会动你自己创建的数据，适合快速体验控制台交互。</p>
        <p style="margin-bottom:0"><b>安全提示</b>：控制台没有登录鉴权，默认只监听
        <code class="mono">127.0.0.1</code>，请勿暴露到公网。</p>
      </div>`,
    footer: `<button class="btn btn-primary" data-close>知道了</button>`,
  });
}

// ---------------------------------------------------------------- 启动

function boot() {
  const app = document.getElementById("app");
  app.innerHTML = shellHTML();
  initTheme();
  initSidebar();
  updateNav("overview");

  document.getElementById("btn-refresh").addEventListener("click", refreshCurrent);
  document.getElementById("btn-theme").addEventListener("click", () => {
    applyTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
  });
  document.getElementById("btn-help").addEventListener("click", showHelp);
  document.getElementById("project-switch").addEventListener("change", (event) => {
    switchProject(event.target.value);
  });
  document.getElementById("menu-toggle").addEventListener("click", toggleSidebar);
  document.querySelectorAll("[data-nav]").forEach((node) => {
    node.addEventListener("click", () => {
      document.getElementById("sidebar").classList.remove("open");
    });
  });
  window.addEventListener("hashchange", renderCurrent);

  loadOverview().then(() => {
    if (!location.hash) location.hash = "#/overview";
    renderCurrent();
  });
}

boot();
