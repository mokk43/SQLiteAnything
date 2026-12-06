// Nacos 注册配置控制台：服务 / 实例 / 配置 / 历史 / 命名空间。
import { api, qs } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { bindDemo, demoButtons } from "../assets/demo.js";
import {
  confirmDialog, emptyState, esc, formatDate, formatIso, formatRelative,
  openModal, showError, spinner, toast,
} from "../assets/ui.js";

const state = {
  root: null,
  ctx: null,
  tab: "services",
  namespaceId: "",
  groupName: "",
  serviceFilter: "",
  selectedService: null,
  configGroup: "",
  configFilter: "",
  overview: null,
  namespaces: [],
};

export async function render(root, ctx) {
  state.root = root;
  state.ctx = ctx;
  const tab = ctx.route.params.get("tab");
  if (tab && ["services", "configs", "namespaces"].includes(tab)) state.tab = tab;
  await loadOverview();
  drawFrame(root, ctx);
  await drawTab(ctx);
  return {
    refresh: async () => {
      await loadOverview();
      drawFrame(root, ctx);
      await drawTab(ctx);
    },
    title: "注册配置",
  };
}

async function loadOverview() {
  const data = await api.get(`/api/nacos/overview${qs({ namespaceId: state.namespaceId })}`);
  state.overview = data;
  state.namespaces = data.namespaces || [];
  if (state.namespaceId && !state.namespaces.some((item) => item.namespace === state.namespaceId)) {
    state.namespaceId = "";
  }
}

const TABS = [
  { key: "services", label: "服务管理", icon: "server" },
  { key: "configs", label: "配置管理", icon: "sliders-horizontal" },
  { key: "namespaces", label: "命名空间", icon: "layers" },
];

function drawFrame(root, ctx) {
  const namespaceOptions = state.namespaces.map((item) => {
    const value = item.namespace || "";
    const label = value ? item.namespaceShowName || value : "public（默认）";
    return `<option value="${esc(value)}" ${state.namespaceId === value ? "selected" : ""}>${esc(label)}</option>`;
  }).join("");
  root.innerHTML = `
    <div class="page-head">
      <div>
        <h1 class="page-title">注册配置</h1>
        <p class="page-sub">Nacos 兼容 · 单节点服务发现与配置中心</p>
      </div>
      <div class="actions">
        <select class="select" id="ns-select" style="min-width:170px" title="命名空间">${namespaceOptions}</select>
        ${demoButtons()}
        <button class="btn" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
      </div>
    </div>

    <div class="stat-grid" id="nacos-stats">
      ${statsHTML()}
    </div>

    <div class="tabs" id="nacos-tabs">
      ${TABS.map((tab) => `<button class="tab ${state.tab === tab.key ? "active" : ""}" data-tab="${tab.key}">
        ${icon(tab.icon, 15)} ${tab.label}</button>`).join("")}
    </div>
    <div id="nacos-content">${spinner("加载中…")}</div>`;

  root.querySelector("[data-refresh]").addEventListener("click", () => {
    if (state.ctx) render(state.root, state.ctx).catch(showError);
  });
  root.querySelector("#ns-select").addEventListener("change", async (event) => {
    state.namespaceId = event.target.value;
    state.selectedService = null;
    await render(state.root, state.ctx);
  });
  root.querySelectorAll("[data-tab]").forEach((node) => {
    node.addEventListener("click", () => switchTab(node.dataset.tab));
  });
  bindDemo(root, "nacos", { onChange: () => render(state.root, state.ctx) });
}

function statCard(label, value, hint, iconName) {
  return `<div class="stat">
    <div class="stat-top"><span class="stat-label">${label}</span>
      <span class="stat-icon">${icon(iconName, 17)}</span></div>
    <div class="stat-value">${Number(value) || 0}</div>
    <div class="stat-hint">${esc(hint || "")}</div>
  </div>`;
}

function statsHTML() {
  const stats = state.overview?.stats || {};
  return statCard("服务", stats.services, "个服务", "server")
    + statCard("实例", stats.instances, `${stats.healthyInstances || 0} 健康 / ${stats.unhealthyInstances || 0} 异常`, "network")
    + statCard("配置", stats.configs, "条配置", "sliders-horizontal")
    + statCard("命名空间", stats.namespaces, "含 public", "layers");
}

async function refreshStats() {
  try {
    await loadOverview();
    const grid = document.getElementById("nacos-stats");
    if (grid) grid.innerHTML = statsHTML();
  } catch { /* 统计刷新失败不影响主流程 */ }
}

async function switchTab(tab) {
  state.tab = tab;
  state.selectedService = null;
  location.hash = `#/nacos?tab=${tab}`;
  // hashchange 会触发整页重绘；这里不直接 drawTab，避免重复请求
}

async function drawTab(ctx) {
  const holder = document.getElementById("nacos-content");
  if (!holder) return;
  if (state.tab === "services") {
    if (state.selectedService) await drawServiceDetail(ctx);
    else await drawServices(ctx);
  } else if (state.tab === "configs") {
    await drawConfigs(ctx);
  } else {
    await drawNamespaces(ctx);
  }
}

// ---------------------------------------------------------------- 服务

async function drawServices(ctx) {
  const holder = document.getElementById("nacos-content");
  holder.innerHTML = spinner("正在读取服务…");
  const data = await api.get(`/api/nacos/services${qs({
    namespaceId: state.namespaceId,
    groupName: state.groupName,
    serviceName: state.serviceFilter,
    pageNo: 1,
    pageSize: 200,
  })}`);
  const services = data.services || [];
  holder.innerHTML = `
    <div class="card">
      <div class="card-head">
        <div class="form-row" style="flex:1">
          <div class="search-box">
            ${icon("search", 15)}
            <input class="input" id="svc-filter" placeholder="服务名关键词…" value="${esc(state.serviceFilter)}">
          </div>
          <input class="input" id="svc-group" placeholder="分组（DEFAULT_GROUP）" value="${esc(state.groupName)}" style="max-width:200px">
        </div>
        <div class="actions">
          <span class="muted" style="font-size:12px">${data.count} 个服务</span>
          <button class="btn btn-primary btn-sm" data-create-service>${icon("plus", 15)} 新建服务</button>
        </div>
      </div>
      <div class="table-wrap">
        <table class="table">
          <thead><tr><th>服务名</th><th>分组</th><th>实例</th><th>健康</th>
            <th class="hide-sm">保护阈值</th><th class="actions-cell">操作</th></tr></thead>
          <tbody>
            ${services.map((service) => `
              <tr class="row-click" data-service="${esc(service.name)}" data-group="${esc(service.groupName)}">
                <td class="name-cell">${icon("server", 16)}<span>${esc(service.name)}</span></td>
                <td><span class="badge outline">${esc(service.groupName)}</span></td>
                <td>${service.instanceCount}</td>
                <td>${service.healthyCount > 0
                  ? `<span class="badge success"><span class="dot up"></span>${service.healthyCount}</span>`
                  : `<span class="badge danger"><span class="dot down"></span>0</span>`}</td>
                <td class="hide-sm">${(Number(service.protectThreshold) * 100).toFixed(0)}%</td>
                <td class="actions-cell">
                  <button class="btn btn-sm" data-detail="${esc(service.name)}">详情 ${icon("chevron-right", 13)}</button>
                  <button class="icon-btn danger" data-del-service="${esc(service.name)}" title="删除">${icon("trash-2", 16)}</button>
                </td>
              </tr>`).join("")}
          </tbody>
        </table>
      </div>
      <div id="svc-empty"></div>
    </div>`;

  const empty = holder.querySelector("#svc-empty");
  if (!services.length) {
    empty.innerHTML = emptyState({
      iconName: "server",
      title: "还没有服务",
      text: "注册实例会自动创建服务，也可以先显式创建服务。",
      action: `<button class="btn btn-primary" data-empty-create>${icon("plus", 16)} 新建服务</button>`,
    });
    empty.querySelector("[data-empty-create]").addEventListener("click", () => createService(ctx));
  }
  holder.querySelector("[data-create-service]").addEventListener("click", () => createService(ctx));
  holder.querySelector("#svc-filter").addEventListener("input", (event) => {
    state.serviceFilter = event.target.value.trim();
    filterServiceRows();
  });
  holder.querySelector("#svc-group").addEventListener("change", (event) => {
    state.groupName = event.target.value.trim();
    drawServices(ctx);
  });
  holder.querySelectorAll("[data-service]").forEach((row) => {
    row.addEventListener("click", (event) => {
      if (event.target.closest("button")) return;
      openService(row.dataset.service, row.dataset.group, ctx);
    });
  });
  holder.querySelectorAll("[data-detail]").forEach((node) => {
    node.addEventListener("click", () => {
      const row = node.closest("[data-service]");
      openService(row.dataset.service, row.dataset.group, ctx);
    });
  });
  holder.querySelectorAll("[data-del-service]").forEach((node) => {
    node.addEventListener("click", (event) => {
      event.stopPropagation();
      const row = node.closest("[data-service]");
      deleteService(row.dataset.service, row.dataset.group, ctx);
    });
  });
  refreshStats();
  filterServiceRows();
}

function filterServiceRows() {
  const filter = state.serviceFilter.toLowerCase();
  document.querySelectorAll("[data-service]").forEach((row) => {
    row.style.display = !filter || row.dataset.service.toLowerCase().includes(filter)
      ? "" : "none";
  });
}

function openService(name, group, ctx) {
  state.selectedService = { serviceName: name, groupName: group };
  state.tab = "services";
  drawServiceDetail(ctx).catch(showError);
}

async function drawServiceDetail(ctx) {
  const holder = document.getElementById("nacos-content");
  if (!holder) return;
  const service = state.selectedService;
  holder.innerHTML = spinner("正在读取服务详情…");
  const data = await api.get(`/api/nacos/service${qs({
    namespaceId: state.namespaceId,
    groupName: service.groupName,
    serviceName: service.serviceName,
  })}`);
  const detail = data.service || {};
  const instances = data.instances || [];
  const healthy = instances.filter((item) => item.healthy).length;
  holder.innerHTML = `
    <a class="btn btn-sm btn-ghost" href="javascript:void(0)" data-back style="margin-bottom:10px">${icon("arrow-left", 15)} 服务列表</a>
    <div class="card" style="margin-bottom:16px">
      <div class="card-body">
        <div class="bucket-head">
          <div class="bucket-icon">${icon("server", 22)}</div>
          <div style="flex:1;min-width:0">
            <div class="bucket-name">${esc(detail.name)}</div>
            <div class="bucket-meta">
              <span>分组 <b>${esc(detail.groupName)}</b></span>
              <span>命名空间 <b>${esc(detail.namespaceId)}</b></span>
              <span>类型 <b>${detail.ephemeral ? "临时" : "持久"}</b></span>
              <span>保护阈值 <b>${(Number(detail.protectThreshold) * 100).toFixed(0)}%</b></span>
              <span>实例 <b>${instances.length}</b> · 健康 <b>${healthy}</b></span>
            </div>
          </div>
          <div class="actions">
            <button class="btn" data-edit-service>${icon("pen-line", 16)} 编辑</button>
            <button class="btn btn-primary" data-add-instance>${icon("plus", 16)} 注册实例</button>
          </div>
        </div>
        ${Object.keys(detail.metadata || {}).length ? `<div class="muted" style="margin-top:12px;font-size:12px">
          元数据：${Object.entries(detail.metadata).map(([key, value]) => `<code class="mono">${esc(key)}=${esc(value)}</code>`).join(" ")}</div>` : ""}
      </div>
    </div>
    <div class="card">
      <div class="card-head">
        <div><h2 class="card-title">实例</h2><p class="card-sub">心跳、权重、启停与元数据</p></div>
        <div class="actions"><span class="muted" style="font-size:12px">${instances.length} 个实例</span></div>
      </div>
      <div class="table-wrap">
        <table class="table">
          <thead><tr><th>IP : PORT</th><th>集群</th><th>权重</th><th>健康</th>
            <th class="hide-sm">启用</th><th class="hide-sm">临时</th>
            <th class="hide-sm">最后心跳</th><th class="actions-cell">操作</th></tr></thead>
          <tbody>
            ${instances.map((item) => `
              <tr>
                <td class="name-cell mono">${esc(item.ip)}:${item.port}</td>
                <td><span class="badge outline">${esc(item.clusterName)}</span></td>
                <td>${item.weight}</td>
                <td>${item.healthy
                  ? `<span class="badge success"><span class="dot up"></span>健康</span>`
                  : `<span class="badge danger"><span class="dot down"></span>异常</span>`}</td>
                <td class="hide-sm">${item.enabled ? "是" : '<span class="muted">否</span>'}</td>
                <td class="hide-sm">${item.ephemeral ? "是" : "否"}</td>
                <td class="hide-sm muted" title="${formatDate(item.lastBeat)}">${formatRelative(item.lastBeat)}</td>
                <td class="actions-cell">
                  <button class="icon-btn" data-beat="${esc(item.ip)}|${item.port}|${esc(item.clusterName)}" title="发送心跳">${icon("activity", 16)}</button>
                  <button class="icon-btn" data-edit-instance="${esc(item.ip)}|${item.port}|${esc(item.clusterName)}" title="编辑">${icon("pen-line", 16)}</button>
                  <button class="icon-btn danger" data-del-instance="${esc(item.ip)}|${item.port}|${esc(item.clusterName)}" title="注销">${icon("trash-2", 16)}</button>
                </td>
              </tr>`).join("")}
          </tbody>
        </table>
      </div>
      <div id="inst-empty"></div>
    </div>`;

  if (!instances.length) {
    holder.querySelector("#inst-empty").innerHTML = emptyState({
      iconName: "network",
      title: "还没有实例",
      text: "注册一个实例后，服务才会出现在 Nacos 客户端看到的结果里。",
      action: `<button class="btn btn-primary" data-empty-instance>${icon("plus", 16)} 注册实例</button>`,
    });
    holder.querySelector("[data-empty-instance]").addEventListener("click", () => registerInstance(ctx));
  }
  holder.querySelector("[data-back]").addEventListener("click", () => {
    state.selectedService = null;
    drawServices(ctx);
  });
  holder.querySelector("[data-add-instance]").addEventListener("click", () => registerInstance(ctx));
  holder.querySelector("[data-edit-service]").addEventListener("click", () => editService(detail, ctx));
  holder.querySelectorAll("[data-beat]").forEach((node) => {
    node.addEventListener("click", () => sendBeat(node.dataset.beat, ctx));
  });
  holder.querySelectorAll("[data-edit-instance]").forEach((node) => {
    node.addEventListener("click", () => {
      const [ip, port, cluster] = node.dataset.editInstance.split("|");
      const item = instances.find((entry) => entry.ip === ip
        && String(entry.port) === String(port)
        && entry.clusterName === cluster);
      if (item) editInstance(item, ctx);
    });
  });
  holder.querySelectorAll("[data-del-instance]").forEach((node) => {
    node.addEventListener("click", () => {
      const [ip, port, cluster] = node.dataset.delInstance.split("|");
      deleteInstance(ip, port, cluster, ctx);
    });
  });
  refreshStats();
}

// ---------------------------------------------------------------- 服务操作

function metadataString(value) {
  try { return JSON.stringify(value || {}, null, 2); } catch { return "{}"; }
}

function parseMetadata(text) {
  const value = String(text || "").trim();
  if (!value) return {};
  const parsed = JSON.parse(value);
  if (!parsed || Array.isArray(parsed) || typeof parsed !== "object") {
    throw new Error("元数据必须是 JSON 对象");
  }
  return parsed;
}

function createService(ctx) {
  const modal = openModal({
    title: "新建服务",
    body: `<div class="form-grid">
      <div class="field"><label>服务名</label>
        <input class="input" id="svc-name" placeholder="detector-readout" autocomplete="off"></div>
      <div class="field"><label>分组</label>
        <input class="input" id="svc-group-name" value="DEFAULT_GROUP"></div>
      <div class="field full"><label>保护阈值（0–1）</label>
        <input class="input" id="svc-threshold" value="0" type="number" min="0" max="1" step="0.1">
        <div class="hint">健康实例比例低于该值时，Nacos 会把全部实例返回给客户端。</div></div>
      <div class="field full"><label>元数据（JSON）</label>
        <textarea class="textarea" id="svc-metadata" style="min-height:90px">{}</textarea></div>
      <div class="field full"><label class="check"><input type="checkbox" id="svc-ephemeral" checked> 临时服务（允许注册临时实例）</label>
        <div class="hint">取消勾选会创建持久服务，只能注册持久实例（与 Nacos 一致）。</div></div>
    </div>`,
    footer: `<button class="btn" data-close>取消</button>
             <button class="btn btn-primary" data-submit>${icon("plus", 15)} 创建</button>`,
    onMount: (m) => {
      const submit = async () => {
        const button = m.footer.querySelector("[data-submit]");
        button.disabled = true;
        try {
          const metadata = parseMetadata(m.body.querySelector("#svc-metadata").value);
          await api.post("/api/nacos/services", {
            namespaceId: state.namespaceId,
            serviceName: m.body.querySelector("#svc-name").value.trim(),
            groupName: m.body.querySelector("#svc-group-name").value.trim() || "DEFAULT_GROUP",
            protectThreshold: Number(m.body.querySelector("#svc-threshold").value) || 0,
            ephemeral: m.body.querySelector("#svc-ephemeral").checked,
            metadata,
          });
          modal.close();
          toast("服务已创建", "success");
          await drawServices(ctx);
        } catch (error) { showError(error); }
        finally { button.disabled = false; }
      };
      m.footer.querySelector("[data-submit]").addEventListener("click", submit);
    },
  });
}

function editService(detail, ctx) {
  const modal = openModal({
    title: "编辑服务",
    body: `<div class="form-grid">
      <div class="field"><label>服务名</label><input class="input" value="${esc(detail.name)}" disabled></div>
      <div class="field"><label>分组</label><input class="input" value="${esc(detail.groupName)}" disabled></div>
      <div class="field full"><label>保护阈值（0–1）</label>
        <input class="input" id="edit-threshold" type="number" min="0" max="1" step="0.1" value="${Number(detail.protectThreshold) || 0}"></div>
      <div class="field full"><label>元数据（JSON）</label>
        <textarea class="textarea" id="edit-metadata" style="min-height:120px">${esc(metadataString(detail.metadata))}</textarea></div>
    </div>`,
    footer: `<button class="btn" data-close>取消</button>
             <button class="btn btn-primary" data-submit>${icon("save", 15)} 保存</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          await api.put("/api/nacos/service", {
            namespaceId: state.namespaceId,
            serviceName: detail.name,
            groupName: detail.groupName,
            protectThreshold: Number(m.body.querySelector("#edit-threshold").value) || 0,
            metadata: parseMetadata(m.body.querySelector("#edit-metadata").value),
          });
          modal.close();
          toast("服务已更新", "success");
          await drawServiceDetail(ctx);
        } catch (error) { showError(error); }
      });
    },
  });
}

async function deleteService(name, group, ctx) {
  if (!await confirmDialog({
    title: "删除服务",
    message: `确定删除服务 ${name}？服务下有实例时无法删除，需先注销实例。`,
    confirmText: "删除服务", danger: true,
  })) return;
  try {
    await api.del(`/api/nacos/service${qs({
      namespaceId: state.namespaceId, groupName: group, serviceName: name,
    })}`);
    toast("服务已删除", "success");
    state.selectedService = null;
    await drawServices(ctx);
  } catch (error) { showError(error); }
}

// ---------------------------------------------------------------- 实例操作

function instanceForm(item) {
  return `<div class="form-grid">
    <div class="field"><label>IP</label>
      <input class="input" id="inst-ip" value="${esc(item?.ip || "127.0.0.1")}" ${item ? "disabled" : ""}></div>
    <div class="field"><label>端口</label>
      <input class="input" id="inst-port" type="number" value="${item?.port || 8080}" ${item ? "disabled" : ""}></div>
    <div class="field"><label>集群</label>
      <input class="input" id="inst-cluster" value="${esc(item?.clusterName || "DEFAULT")}" ${item ? "disabled" : ""}></div>
    <div class="field"><label>权重</label>
      <input class="input" id="inst-weight" type="number" step="0.1" value="${item?.weight ?? 1}"></div>
    <div class="field full"><label>状态</label>
      <div class="form-row">
        <label class="check"><input type="checkbox" id="inst-enabled" ${item?.enabled === false ? "" : "checked"}> 启用</label>
        <label class="check"><input type="checkbox" id="inst-healthy" ${item?.healthy === false ? "" : "checked"}> 健康</label>
        <label class="check"><input type="checkbox" id="inst-ephemeral" ${item?.ephemeral === false ? "" : "checked"}> 临时实例</label>
      </div>
      <div class="hint">临时实例超过心跳超时会被标记不健康，再超时会被删除；持久实例不会过期。</div></div>
    <div class="field full"><label>元数据（JSON）</label>
      <textarea class="textarea" id="inst-metadata" style="min-height:100px">${esc(metadataString(item?.metadata))}</textarea></div>
  </div>`;
}

function registerInstance(ctx) {
  const service = state.selectedService;
  const modal = openModal({
    title: "注册实例",
    body: instanceForm(null),
    footer: `<button class="btn" data-close>取消</button>
             <button class="btn btn-primary" data-submit>${icon("plus", 15)} 注册</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          await api.post("/api/nacos/instances", {
            namespaceId: state.namespaceId,
            serviceName: service.serviceName,
            groupName: service.groupName,
            ip: m.body.querySelector("#inst-ip").value.trim(),
            port: Number(m.body.querySelector("#inst-port").value) || 0,
            clusterName: m.body.querySelector("#inst-cluster").value.trim() || "DEFAULT",
            weight: Number(m.body.querySelector("#inst-weight").value) || 1,
            enabled: m.body.querySelector("#inst-enabled").checked,
            healthy: m.body.querySelector("#inst-healthy").checked,
            ephemeral: m.body.querySelector("#inst-ephemeral").checked,
            metadata: parseMetadata(m.body.querySelector("#inst-metadata").value),
          });
          modal.close();
          toast("实例已注册", "success");
          await drawServiceDetail(ctx);
        } catch (error) { showError(error); }
      });
    },
  });
}

function editInstance(item, ctx) {
  const service = state.selectedService;
  const modal = openModal({
    title: "编辑实例",
    body: instanceForm(item),
    footer: `<button class="btn" data-close>取消</button>
             <button class="btn btn-primary" data-submit>${icon("save", 15)} 保存</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          await api.put("/api/nacos/instances", {
            namespaceId: state.namespaceId,
            serviceName: service.serviceName,
            groupName: service.groupName,
            ip: item.ip,
            port: item.port,
            clusterName: item.clusterName,
            weight: Number(m.body.querySelector("#inst-weight").value) || 1,
            enabled: m.body.querySelector("#inst-enabled").checked,
            healthy: m.body.querySelector("#inst-healthy").checked,
            ephemeral: m.body.querySelector("#inst-ephemeral").checked,
            metadata: parseMetadata(m.body.querySelector("#inst-metadata").value),
          });
          modal.close();
          toast("实例已更新", "success");
          await drawServiceDetail(ctx);
        } catch (error) { showError(error); }
      });
    },
  });
}

async function sendBeat(value, ctx) {
  const [ip, port, cluster] = value.split("|");
  const service = state.selectedService;
  try {
    await api.post("/api/nacos/instances/beat", {
      namespaceId: state.namespaceId,
      serviceName: service.serviceName,
      groupName: service.groupName,
      ip, port: Number(port), clusterName: cluster,
    });
    toast("心跳已发送", "success");
    await drawServiceDetail(ctx);
  } catch (error) { showError(error); }
}

async function deleteInstance(ip, port, cluster, ctx) {
  const service = state.selectedService;
  if (!await confirmDialog({
    title: "注销实例",
    message: `确定注销实例 ${ip}:${port}？`,
    confirmText: "注销", danger: true,
  })) return;
  try {
    await api.del("/api/nacos/instances", {
      namespaceId: state.namespaceId,
      serviceName: service.serviceName,
      groupName: service.groupName,
      ip, port: Number(port), clusterName: cluster,
    });
    toast("实例已注销", "success");
    await drawServiceDetail(ctx);
  } catch (error) { showError(error); }
}

// ---------------------------------------------------------------- 配置

async function drawConfigs(ctx) {
  const holder = document.getElementById("nacos-content");
  holder.innerHTML = spinner("正在读取配置…");
  const data = await api.get(`/api/nacos/configs${qs({
    namespaceId: state.namespaceId,
    group: state.configGroup,
    dataId: state.configFilter,
    search: "blur",
    pageSize: 300,
  })}`);
  const configs = data.configs || [];
  holder.innerHTML = `
    <div class="card">
      <div class="card-head">
        <div class="form-row" style="flex:1">
          <div class="search-box">
            ${icon("search", 15)}
            <input class="input" id="cfg-filter" placeholder="Data ID 模糊搜索…" value="${esc(state.configFilter)}">
          </div>
          <input class="input" id="cfg-group" placeholder="分组（全部）" value="${esc(state.configGroup)}" style="max-width:220px">
        </div>
        <div class="actions">
          <span class="muted" style="font-size:12px">${data.count} 条配置</span>
          <button class="btn btn-primary btn-sm" data-create-config>${icon("plus", 15)} 新建配置</button>
        </div>
      </div>
      <div class="table-wrap">
        <table class="table">
          <thead><tr><th>Data ID</th><th>Group</th><th>格式</th>
            <th class="hide-sm">归属应用</th><th class="hide-sm">更新时间</th><th class="actions-cell">操作</th></tr></thead>
          <tbody>
            ${configs.map((item) => `
              <tr class="row-click" data-config="${esc(item.dataId)}" data-cfg-group="${esc(item.group)}">
                <td class="name-cell">${icon("file-text", 16)}<span>${esc(item.dataId)}</span></td>
                <td><span class="badge outline">${esc(item.group)}</span></td>
                <td>${item.type ? `<span class="badge info">${esc(item.type)}</span>` : '<span class="muted">text</span>'}</td>
                <td class="hide-sm muted">${esc(item.appName || "—")}</td>
                <td class="hide-sm muted">${formatDate(item.modified)}</td>
                <td class="actions-cell">
                  <button class="icon-btn" data-cfg-edit="${esc(item.dataId)}|${esc(item.group)}" title="编辑">${icon("pen-line", 16)}</button>
                  <button class="icon-btn" data-cfg-history="${esc(item.dataId)}|${esc(item.group)}" title="历史版本">${icon("history", 16)}</button>
                  <button class="icon-btn danger" data-cfg-del="${esc(item.dataId)}|${esc(item.group)}" title="删除">${icon("trash-2", 16)}</button>
                </td>
              </tr>`).join("")}
          </tbody>
        </table>
      </div>
      <div id="cfg-empty"></div>
    </div>`;

  if (!configs.length) {
    holder.querySelector("#cfg-empty").innerHTML = emptyState({
      iconName: "sliders-horizontal",
      title: "还没有配置",
      text: "创建第一条配置，然后用 Nacos 客户端或 /nacos/v1/cs/configs 读取。",
      action: `<button class="btn btn-primary" data-empty-config>${icon("plus", 16)} 新建配置</button>`,
    });
    holder.querySelector("[data-empty-config]").addEventListener("click", () => editConfig(null, null, ctx));
  }
  holder.querySelector("[data-create-config]").addEventListener("click", () => editConfig(null, null, ctx));
  holder.querySelector("#cfg-filter").addEventListener("input", (event) => {
    state.configFilter = event.target.value.trim();
    const filter = state.configFilter.toLowerCase();
    holder.querySelectorAll("[data-config]").forEach((row) => {
      row.style.display = !filter || row.dataset.config.toLowerCase().includes(filter)
        ? "" : "none";
    });
  });
  holder.querySelector("#cfg-group").addEventListener("change", (event) => {
    state.configGroup = event.target.value.trim();
    drawConfigs(ctx);
  });
  holder.querySelectorAll("[data-cfg-edit]").forEach((node) => {
    node.addEventListener("click", (event) => {
      event.stopPropagation();
      const [dataId, group] = node.dataset.cfgEdit.split("|");
      editConfig(dataId, group, ctx);
    });
  });
  holder.querySelectorAll("[data-cfg-history]").forEach((node) => {
    node.addEventListener("click", (event) => {
      event.stopPropagation();
      const [dataId, group] = node.dataset.cfgHistory.split("|");
      showHistory(dataId, group);
    });
  });
  holder.querySelectorAll("[data-cfg-del]").forEach((node) => {
    node.addEventListener("click", (event) => {
      event.stopPropagation();
      const [dataId, group] = node.dataset.cfgDel.split("|");
      deleteConfig(dataId, group, ctx);
    });
  });
  holder.querySelectorAll("[data-config]").forEach((row) => {
    row.addEventListener("click", (event) => {
      if (event.target.closest("button")) return;
      editConfig(row.dataset.config, row.dataset.cfgGroup, ctx);
    });
  });
  refreshStats();
  if (state.configFilter) {
    const filter = state.configFilter.toLowerCase();
    holder.querySelectorAll("[data-config]").forEach((row) => {
      row.style.display = row.dataset.config.toLowerCase().includes(filter) ? "" : "none";
    });
  }
}

async function editConfig(dataId, group, ctx) {
  let item = { dataId: "", group: group || "DEFAULT_GROUP", type: "yaml", appName: "", tags: "", content: "" };
  if (dataId) {
    try {
      item = await api.get(`/api/nacos/config${qs({
        namespaceId: state.namespaceId, group, dataId,
      })}`);
    } catch (error) { showError(error); return; }
  }
  const isEdit = Boolean(dataId);
  const modal = openModal({
    title: isEdit ? "编辑配置" : "新建配置",
    wide: true,
    body: `<div class="form-grid">
      <div class="field"><label>Data ID</label>
        <input class="input" id="cfg-data-id" value="${esc(item.dataId)}" ${isEdit ? "disabled" : ""} placeholder="application.yaml"></div>
      <div class="field"><label>Group</label>
        <input class="input" id="cfg-group-name" value="${esc(item.group)}" ${isEdit ? "disabled" : ""}></div>
      <div class="field"><label>格式</label>
        <select class="select" id="cfg-type">
          ${["yaml", "properties", "json", "xml", "text", "html"].map((type) => `<option value="${type}" ${item.type === type ? "selected" : ""}>${type}</option>`).join("")}
        </select></div>
      <div class="field"><label>归属应用</label>
        <input class="input" id="cfg-app" value="${esc(item.appName || "")}" placeholder="demo"></div>
      <div class="field full"><label>标签</label>
        <input class="input" id="cfg-tags" value="${esc(item.tags || "")}" placeholder="逗号分隔"></div>
      <div class="field full"><label>配置内容</label>
        <textarea class="textarea" id="cfg-content" style="min-height:300px" spellcheck="false">${esc(item.content || "")}</textarea></div>
    </div>`,
    footer: `<span class="left muted" style="font-size:12px">${isEdit ? `当前 MD5：${esc(item.md5 || "")}` : "保存后立即可被 Nacos 客户端读取"}</span>
             <button class="btn" data-close>取消</button>
             <button class="btn btn-primary" data-submit>${icon("save", 15)} 发布</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          await api.post("/api/nacos/configs", {
            namespaceId: state.namespaceId,
            dataId: m.body.querySelector("#cfg-data-id").value.trim(),
            group: m.body.querySelector("#cfg-group-name").value.trim() || "DEFAULT_GROUP",
            type: m.body.querySelector("#cfg-type").value,
            appName: m.body.querySelector("#cfg-app").value.trim(),
            tags: m.body.querySelector("#cfg-tags").value.trim(),
            content: m.body.querySelector("#cfg-content").value,
          });
          modal.close();
          toast("配置已发布", "success");
          await drawConfigs(ctx);
        } catch (error) { showError(error); }
      });
    },
  });
}

async function deleteConfig(dataId, group, ctx) {
  if (!await confirmDialog({
    title: "删除配置",
    message: `确定删除 ${group} / ${dataId}？历史版本会保留。`,
    confirmText: "删除", danger: true,
  })) return;
  try {
    await api.del(`/api/nacos/configs${qs({
      namespaceId: state.namespaceId, group, dataId,
    })}`);
    toast("配置已删除", "success");
    await drawConfigs(ctx);
  } catch (error) { showError(error); }
}

async function showHistory(dataId, group) {
  try {
    const data = await api.get(`/api/nacos/config/history${qs({
      namespaceId: state.namespaceId, group, dataId, pageSize: 50,
    })}`);
    const items = data.history || [];
    const modal = openModal({
      title: `历史版本 · ${dataId}`,
      wide: true,
      body: `<div class="muted" style="font-size:12px;margin-bottom:8px">${group} · 共 ${data.count || items.length} 个版本</div>
        <div class="table-wrap" style="max-height:260px">
          <table class="table"><thead><tr><th>操作</th><th>时间</th><th>来源</th><th></th></tr></thead>
          <tbody>${items.map((item, index) => `
            <tr class="row-click" data-history="${esc(item.id)}">
              <td>${opBadge(item.opType)}</td>
              <td class="muted">${esc(formatIso(item.lastModifiedTime || item.createdTime))}</td>
              <td class="muted">${esc(item.srcUser || item.srcIp || "—")}</td>
              <td class="actions-cell"><button class="link-btn">查看</button></td>
            </tr>`).join("")}</tbody></table>
        </div>
        <div class="field full"><label>版本内容</label>
          <div class="preview-box" id="history-preview" style="min-height:140px"><span class="muted">选择一条历史记录查看内容</span></div></div>`,
      footer: `<button class="btn" data-close>关闭</button>`,
      onMount: (m) => {
        const preview = m.body.querySelector("#history-preview");
        m.body.querySelectorAll("[data-history]").forEach((row) => {
          row.addEventListener("click", async () => {
            preview.innerHTML = spinner("读取中…");
            try {
              const detail = await api.get(`/api/nacos/config/history/detail?id=${encodeURIComponent(row.dataset.history)}`);
              preview.innerHTML = `<pre>${esc(detail.content || "")}</pre>`;
            } catch (error) { showError(error); }
          });
        });
        if (items.length) m.body.querySelector("[data-history]")?.click();
      },
    });
  } catch (error) { showError(error); }
}

function opBadge(opType) {
  const value = String(opType || "").trim();
  if (value === "I") return `<span class="badge success">新增</span>`;
  if (value === "U") return `<span class="badge info">更新</span>`;
  if (value === "D") return `<span class="badge danger">删除</span>`;
  return `<span class="badge outline">${esc(value || "—")}</span>`;
}

// ---------------------------------------------------------------- 命名空间

async function drawNamespaces(ctx) {
  const holder = document.getElementById("nacos-content");
  holder.innerHTML = spinner("正在读取命名空间…");
  const data = await api.get("/api/nacos/namespaces");
  const namespaces = data.namespaces || [];
  holder.innerHTML = `
    <div class="card">
      <div class="card-head">
        <div><h2 class="card-title">命名空间</h2>
          <p class="card-sub">public 是默认命名空间；自定义命名空间用于隔离服务与配置</p></div>
        <button class="btn btn-primary btn-sm" data-create-ns>${icon("plus", 15)} 新建命名空间</button>
      </div>
      <div class="table-wrap">
        <table class="table">
          <thead><tr><th>ID</th><th>名称</th><th class="hide-sm">描述</th><th>配置数</th><th>类型</th><th class="actions-cell">操作</th></tr></thead>
          <tbody>${namespaces.map((item) => `
            <tr>
              <td class="mono">${esc(item.namespace || "public")}</td>
              <td class="name-cell">${esc(item.namespaceShowName)}</td>
              <td class="hide-sm muted">${esc(item.namespaceDesc || "—")}</td>
              <td>${item.configCount}</td>
              <td>${item.type === 0 ? '<span class="badge success">public</span>' : '<span class="badge outline">自定义</span>'}</td>
              <td class="actions-cell">${item.namespace
                ? `<button class="icon-btn danger" data-del-ns="${esc(item.namespace)}" title="删除">${icon("trash-2", 16)}</button>`
                : '<span class="muted" style="font-size:12px">不可删除</span>'}</td>
            </tr>`).join("")}</tbody>
        </table>
      </div>
    </div>`;
  holder.querySelector("[data-create-ns]").addEventListener("click", () => createNamespace(ctx));
  holder.querySelectorAll("[data-del-ns]").forEach((node) => {
    node.addEventListener("click", () => deleteNamespace(node.dataset.delNs, ctx));
  });
  refreshStats();
}

function createNamespace(ctx) {
  const modal = openModal({
    title: "新建命名空间",
    body: `<div class="form-grid">
      <div class="field"><label>命名空间 ID</label>
        <input class="input" id="ns-id" placeholder="留空自动生成"></div>
      <div class="field"><label>名称</label>
        <input class="input" id="ns-name" placeholder="开发环境"></div>
      <div class="field full"><label>描述</label>
        <input class="input" id="ns-desc" placeholder="可选"></div>
    </div>`,
    footer: `<button class="btn" data-close>取消</button>
             <button class="btn btn-primary" data-submit>${icon("plus", 15)} 创建</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          await api.post("/api/nacos/namespaces", {
            namespaceId: m.body.querySelector("#ns-id").value.trim(),
            namespaceName: m.body.querySelector("#ns-name").value.trim(),
            namespaceDesc: m.body.querySelector("#ns-desc").value.trim(),
          });
          modal.close();
          toast("命名空间已创建", "success");
          await loadOverview();
          drawFrame(state.root, state.ctx);
          await drawNamespaces(ctx);
        } catch (error) { showError(error); }
      });
    },
  });
}

async function deleteNamespace(id, ctx) {
  if (!await confirmDialog({
    title: "删除命名空间",
    message: `确定删除命名空间 ${id}？只有不含服务和配置的命名空间才能删除。`,
    confirmText: "删除", danger: true,
  })) return;
  try {
    await api.del(`/api/nacos/namespaces/${encodeURIComponent(id)}`);
    toast("命名空间已删除", "success");
    if (state.namespaceId === id) state.namespaceId = "";
    await loadOverview();
    drawFrame(state.root, state.ctx);
    await drawNamespaces(ctx);
  } catch (error) { showError(error); }
}
