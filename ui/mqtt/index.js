// MQTT 控制台：在线会话、订阅、保留消息，以及从控制台发布测试消息。
import { api } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { bindDemo, demoButtons } from "../assets/demo.js";
import {
  emptyState, esc, formatBytes, formatDate, formatNumber, showError, spinner, toast,
} from "../assets/ui.js";

const state = {
  root: null,
  ctx: null,
  overview: {},
  retained: [],
  sessions: [],
};

export async function render(root, ctx) {
  state.root = root;
  state.ctx = ctx;
  root.innerHTML = spinner("读取 MQTT 状态…");
  try {
    const [overview, retained, sessions] = await Promise.all([
      api.get("/api/mqtt/overview"),
      api.get("/api/mqtt/retained?limit=500"),
      api.get("/api/mqtt/sessions"),
    ]);
    state.overview = overview || {};
    state.retained = retained.retained || [];
    state.retainedTotal = retained.total || 0;
    state.sessions = sessions.sessions || [];
    drawFrame();
  } catch (error) {
    root.innerHTML = "";
    showError(error);
  }
  return {
    refresh: () => render(root, ctx),
    title: "MQTT",
    subtitle: "MQTT 3.1.1 broker · QoS 0/1 · 单文件",
  };
}

function drawFrame() {
  const root = state.root;
  const overview = state.overview;
  root.innerHTML = `
    <div class="page-head">
      <div><h1 class="page-title">MQTT</h1>
        <p class="page-sub">MQTT 3.1.1 broker · 在线会话、订阅与保留消息 · 单文件 SQLite</p></div>
      <div class="actions">
        ${demoButtons()}
        <button class="btn" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
        <button class="btn btn-primary" data-goto-publish>${icon("send", 16)} 发布测试消息</button>
      </div>
    </div>
    <div class="stat-grid">
      <div class="stat"><div class="stat-top"><span class="stat-label">在线会话</span><span class="stat-icon">${icon("users", 17)}</span></div>
        <div class="stat-value">${formatNumber(overview.onlineSessions || 0)}</div>
        <div class="stat-hint">${overview.running ? "broker 正在监听" : "broker 未在本进程运行"}</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">订阅</span><span class="stat-icon">${icon("hash", 17)}</span></div>
        <div class="stat-value">${formatNumber(overview.subscriptions || 0)}</div>
        <div class="stat-hint">topic filter 条数</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">保留消息</span><span class="stat-icon">${icon("database", 17)}</span></div>
        <div class="stat-value">${formatNumber(overview.retained || 0)}</div>
        <div class="stat-hint">retained 主题数</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">数据文件</span><span class="stat-icon">${icon("server", 17)}</span></div>
        <div class="stat-value" style="font-size:22px">${formatBytes(overview.dataSize || 0)}</div>
        <div class="stat-hint">端口 ${overview.port || "—"} · ${esc(overview.bind || "")}</div></div>
    </div>
    <div class="card">
      <div class="card-head"><div><h2 class="card-title" style="font-size:14px">保留消息</h2>
        <p class="card-sub">retain=1 的最后一条消息 · 新订阅命中时自动补发</p></div>
        <span class="muted" style="font-size:12px">${formatNumber(state.retainedTotal || 0)} 条</span></div>
      <div id="mqtt-retained-body">${drawRetained()}</div>
    </div>
    <div class="card">
      <div class="card-head"><div><h2 class="card-title" style="font-size:14px">会话与订阅</h2>
        <p class="card-sub">clean session=0 的订阅持久化到 mqtt.db；在线状态来自运行中的 broker</p></div>
        <span class="muted" style="font-size:12px">${state.sessions.length} 个会话</span></div>
      <div id="mqtt-sessions-body">${drawSessions()}</div>
    </div>
    <div class="card" id="mqtt-publish-card">
      <div class="card-head"><div><h2 class="card-title" style="font-size:14px">发布测试消息</h2>
        <p class="card-sub">直接走 broker 引擎与在线会话推送，不经过 1883 端口</p></div></div>
      <div class="card-body">
        <div class="form-grid">
          <div class="field"><label>Topic</label>
            <input class="input" id="mqtt-pub-topic" placeholder="demo/detectors/atlas/temperature" autocomplete="off">
            <span class="hint">不能包含通配符 + / #</span></div>
          <div class="field"><label>QoS</label>
            <select class="select" id="mqtt-pub-qos">
              <option value="0">0 · 最多一次</option>
              <option value="1">1 · 至少一次</option>
            </select>
            <span class="hint">QoS 2 未实现</span></div>
          <div class="field full"><label>Payload</label>
            <textarea class="textarea" id="mqtt-pub-payload" placeholder="消息内容（UTF-8 文本）" style="min-height:110px"></textarea></div>
          <div class="field"><label>保留消息</label>
            <label class="hint" style="display:flex;align-items:center;gap:8px;font-size:13px">
              <input type="checkbox" id="mqtt-pub-retain"> retain=1（存为该 topic 的保留消息）
            </label></div>
          <div class="field" style="justify-content:flex-end">
            <button class="btn btn-primary btn-block" data-publish>${icon("send", 15)} 发布</button></div>
        </div>
      </div>
    </div>`;
  root.querySelector("[data-refresh]").addEventListener("click", () => render(state.root, state.ctx));
  root.querySelector("[data-goto-publish]").addEventListener("click", () => {
    const card = document.getElementById("mqtt-publish-card");
    if (card) card.scrollIntoView({ behavior: "smooth", block: "start" });
  });
  root.querySelector("[data-publish]").addEventListener("click", publishMessage);
  const topicInput = root.querySelector("#mqtt-pub-topic");
  if (topicInput) topicInput.addEventListener("keydown", (event) => {
    if (event.key === "Enter") publishMessage();
  });
  bindDemo(root, "mqtt", { onChange: () => render(state.root, state.ctx) });
}

function drawRetained() {
  if (!state.retained.length) {
    return emptyState({
      iconName: "database", title: "还没有保留消息",
      text: "客户端发布 retain=1 的消息，或在上方面板勾选 retain 发布一条。",
    });
  }
  return `
    <div class="table-wrap"><table class="table">
      <thead><tr><th>Topic</th><th>Payload</th><th>QoS</th><th>时间</th></tr></thead>
      <tbody>${state.retained.map((item) => `
        <tr>
          <td class="mono">${esc(item.topic)}</td>
          <td class="mono">${payloadCell(item.payload)}</td>
          <td><span class="badge ${item.qos >= 1 ? "accent" : "outline"}">QoS ${item.qos}</span></td>
          <td class="muted">${formatDate(item.ts)}</td>
        </tr>`).join("")}</tbody></table></div>`;
}

function payloadCell(payload) {
  if (!payload) return '<span class="muted">—</span>';
  const text = String(payload.text || "");
  const preview = text.length > 120 ? `${text.slice(0, 120)}…` : text;
  if (payload.binary) {
    return `<span class="badge warning">二进制</span> <span class="muted">${formatBytes(payload.bytes || 0)}</span>`;
  }
  return esc(preview) || '<span class="muted">空</span>';
}

function drawSessions() {
  if (!state.sessions.length) {
    return emptyState({
      iconName: "users", title: "还没有会话",
      text: "客户端连接后会出现在这里；clean session=0 的订阅在断开后仍会保留。",
    });
  }
  return `
    <div class="table-wrap"><table class="table">
      <thead><tr><th>Client ID</th><th>状态</th><th>Clean</th><th>订阅</th><th>最近活动</th></tr></thead>
      <tbody>${state.sessions.map((item) => `
        <tr>
          <td class="mono">${esc(item.clientId)}</td>
          <td><span class="badge ${item.online ? "success" : "outline"}">
            <span class="dot ${item.online ? "up" : "down"}"></span>${item.online ? "在线" : "离线"}</span></td>
          <td>${item.clean ? '<span class="badge info">clean=1</span>' : '<span class="badge outline">clean=0</span>'}</td>
          <td>${subscriptionCell(item.subscriptions)}</td>
          <td class="muted">${formatDate(item.ts)}</td>
        </tr>`).join("")}</tbody></table></div>`;
}

function subscriptionCell(subscriptions) {
  if (!subscriptions || !subscriptions.length) return '<span class="muted">—</span>';
  return subscriptions.map((item) => (
    `<span class="badge outline" style="margin:2px 4px 2px 0">${esc(item.filter)} · QoS ${item.qos}</span>`
  )).join("");
}

async function publishMessage() {
  const topic = document.getElementById("mqtt-pub-topic").value.trim();
  const payload = document.getElementById("mqtt-pub-payload").value;
  const qos = Number(document.getElementById("mqtt-pub-qos").value) || 0;
  const retain = document.getElementById("mqtt-pub-retain").checked;
  if (!topic) {
    toast("请先填写 topic", "warning");
    return;
  }
  if (topic.includes("+") || topic.includes("#")) {
    toast("PUBLISH 的 topic 不能包含通配符 + / #", "error");
    return;
  }
  try {
    const result = await api.post("/api/mqtt/publish", { topic, payload, qos, retain });
    const suffix = result.broker
      ? `已推送给 ${result.delivered} 个在线订阅者`
      : "broker 未运行，只写了保留消息";
    toast(`消息已发布 · ${suffix}`, "success");
    await render(state.root, state.ctx);
  } catch (error) {
    showError(error);
  }
}
