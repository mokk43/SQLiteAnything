// Kafka 控制台：topic、分区 offset、消息读取与生产。
import { api, qs } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { bindDemo, demoButtons } from "../assets/demo.js";
import {
  confirmDialog, emptyState, esc, formatDate, openModal, showError, spinner, toast,
} from "../assets/ui.js";

const state = {
  root: null, ctx: null, topics: [], topic: "", partitions: [], partition: 0,
  offset: 0, messages: [], stats: {}, groups: [],
};

export async function render(root, ctx) {
  state.root = root; state.ctx = ctx;
  const data = await api.get("/api/kafka/overview");
  state.topics = data.topics || [];
  state.stats = data.stats || {};
  state.groups = data.groups || [];
  if (!state.topic || !state.topics.some((item) => item.name === state.topic)) {
    state.topic = state.topics[0]?.name || "";
  }
  drawFrame();
  if (state.topic) await loadTopic();
  return { refresh: () => render(root, ctx), title: "Kafka" };
}

function drawFrame() {
  const root = state.root;
  root.innerHTML = `
    <div class="page-head">
      <div><h1 class="page-title">Kafka</h1>
        <p class="page-sub">topic / 分区 / 消息 · 单 broker 子集</p></div>
      <div class="actions">
        ${demoButtons()}
        <button class="btn" data-refresh>${icon("refresh-cw", 16)} 刷新</button>
        <button class="btn btn-primary" data-create-topic>${icon("plus", 16)} 新建 Topic</button>
      </div>
    </div>
    <div class="stat-grid">
      <div class="stat"><div class="stat-top"><span class="stat-label">Topic</span><span class="stat-icon">${icon("radio", 17)}</span></div>
        <div class="stat-value">${state.stats.topics || 0}</div><div class="stat-hint">单 broker</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">分区</span><span class="stat-icon">${icon("layers", 17)}</span></div>
        <div class="stat-value">${state.stats.partitions || 0}</div><div class="stat-hint">全部 topic</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">消息</span><span class="stat-icon">${icon("file-text", 17)}</span></div>
        <div class="stat-value">${state.stats.records || 0}</div><div class="stat-hint">日志条数</div></div>
      <div class="stat"><div class="stat-top"><span class="stat-label">消费组</span><span class="stat-icon">${icon("users", 17)}</span></div>
        <div class="stat-value">${state.stats.groups || 0}</div><div class="stat-hint">已提交 offset</div></div>
    </div>
    <div class="split stretch">
      <div class="card">
        <div class="card-head"><h2 class="card-title">Topics</h2>
          <span class="card-meta">${state.topics.length} 个</span></div>
        <div id="kafka-topic-list" class="list"></div>
      </div>
      <div class="card">
        <div class="card-head"><div><h2 class="card-title">${esc(state.topic || "未选择 Topic")}</h2>
          <p class="card-sub">分区 offset 与消息内容</p></div>
          <div class="actions">
            <button class="btn" data-produce ${state.topic ? "" : "disabled"}>${icon("plus", 15)} 生产消息</button>
            <button class="btn btn-danger" data-drop ${state.topic ? "" : "disabled"}>${icon("trash-2", 15)} 删除 Topic</button>
          </div></div>
        <div id="kafka-topic-body">${spinner("读取 topic…")}</div>
      </div>
    </div>`;
  root.querySelector("[data-refresh]").addEventListener("click", () => render(state.root, state.ctx));
  root.querySelector("[data-create-topic]").addEventListener("click", createTopic);
  root.querySelector("[data-produce]").addEventListener("click", produceMessage);
  root.querySelector("[data-drop]").addEventListener("click", deleteTopic);
  drawTopicList();
  bindDemo(root, "kafka", { onChange: () => render(state.root, state.ctx) });
}

function drawTopicList() {
  const holder = document.getElementById("kafka-topic-list");
  if (!holder) return;
  holder.innerHTML = state.topics.map((topic) => `
    <button class="list-item ${topic.name === state.topic ? "active" : ""}" data-topic="${esc(topic.name)}">
      <span class="icon">${icon("radio", 16)}</span><span class="list-label">${esc(topic.name)}</span>
      <span class="list-badge">${topic.partitions}P</span></button>`).join("")
    || `<div class="list-empty">没有 topic</div>`;
  holder.querySelectorAll("[data-topic]").forEach((node) => {
    node.addEventListener("click", async () => {
      state.topic = node.dataset.topic; state.partition = 0; state.offset = 0;
      drawTopicList(); await loadTopic();
    });
  });
}

async function loadTopic() {
  const holder = document.getElementById("kafka-topic-body");
  if (!holder) return;
  holder.innerHTML = spinner("读取 topic…");
  try {
    const data = await api.get(`/api/kafka/topic${qs({ name: state.topic })}`);
    state.partitions = data.partitions || [];
    if (!state.partitions.some((item) => item.partition === state.partition)) {
      state.partition = state.partitions[0]?.partition || 0;
      state.offset = state.partitions[0]?.logStart || 0;
    }
    holder.innerHTML = `
      <div class="table-wrap"><table class="table">
        <thead><tr><th>分区</th><th>起始 offset</th><th>结束 offset</th><th>消息数</th><th class="actions-cell"></th></tr></thead>
        <tbody>${state.partitions.map((item) => `
          <tr class="${item.partition === state.partition ? "selected" : ""}">
            <td class="mono">${item.partition}</td><td class="mono">${item.logStart}</td><td class="mono">${item.logEnd}</td><td class="mono">${item.records}</td>
            <td class="actions-cell"><button class="link-btn" data-use-partition="${item.partition}">查看消息</button></td>
          </tr>`).join("")}</tbody></table></div>
      <div class="toolbar">
        <span class="toolbar-label">分区</span>
        <select class="select" id="kafka-partition" style="width:88px">${state.partitions.map((item) =>
          `<option value="${item.partition}" ${item.partition === state.partition ? "selected" : ""}>${item.partition}</option>`).join("")}</select>
        <span class="toolbar-label">起始 offset</span>
        <input class="input mono" id="kafka-offset" type="number" min="0" value="${state.offset}" style="width:120px" title="起始 offset">
        <button class="btn" data-load-messages>${icon("refresh-cw", 15)} 读取</button>
        <span class="spacer"></span>
        <span class="muted" style="font-size:12px" id="kafka-msg-hint"></span>
      </div>
      <div class="table-wrap"><table class="table">
        <thead><tr><th>offset</th><th>时间</th><th>key</th><th>value</th></tr></thead>
        <tbody id="kafka-messages"></tbody></table></div>
      <div id="kafka-empty"></div>`;
    holder.querySelectorAll("[data-use-partition]").forEach((node) => {
      node.addEventListener("click", () => {
        state.partition = Number(node.dataset.usePartition);
        const part = state.partitions.find((item) => item.partition === state.partition);
        state.offset = part?.logStart || 0;
        loadTopic();
      });
    });
    holder.querySelector("[data-load-messages]").addEventListener("click", () => {
      state.partition = Number(holder.querySelector("#kafka-partition").value);
      state.offset = Number(holder.querySelector("#kafka-offset").value) || 0;
      loadMessages();
    });
    holder.querySelector("#kafka-partition").addEventListener("change", (event) => {
      state.partition = Number(event.target.value);
      const part = state.partitions.find((item) => item.partition === state.partition);
      state.offset = part?.logStart || 0;
      holder.querySelector("#kafka-offset").value = String(state.offset);
      loadMessages();
    });
    await loadMessages();
  } catch (error) { holder.innerHTML = ""; showError(error); }
}

async function loadMessages() {
  const rows = document.getElementById("kafka-messages");
  if (!rows) return;
  rows.innerHTML = `<tr><td colspan="4">${spinner("读取消息…")}</td></tr>`;
  try {
    const data = await api.get(`/api/kafka/messages${qs({
      topic: state.topic, partition: state.partition, offset: state.offset, limit: 200,
    })}`);
    state.messages = data.records || [];
    const hint = document.getElementById("kafka-msg-hint");
    if (hint) hint.textContent = `offset ${data.logStart}–${data.logEnd} · 本次 ${state.messages.length} 条`;
    rows.innerHTML = state.messages.map((record) => `
      <tr><td class="mono">${record.offset}</td><td class="mono muted nowrap">${formatDate(record.timestamp / 1000)}</td>
        <td class="mono nowrap">${record.key.binary ? '<span class="badge warning">base64</span>' : esc(record.key.text)}</td>
        <td class="mono">${record.value.binary ? '<span class="badge warning">base64</span>' : esc(record.value.text)}</td></tr>`).join("");
    const empty = document.getElementById("kafka-empty");
    if (empty) empty.innerHTML = state.messages.length ? "" : emptyState({
      iconName: "radio", title: "这个范围没有消息",
      text: "调整 offset，或点「生产消息」写一条。",
    });
  } catch (error) { rows.innerHTML = ""; showError(error); }
}

function createTopic() {
  const modal = openModal({
    title: "新建 Topic",
    body: `<div class="form-grid"><div class="field"><label>名称</label><input class="input" id="kafka-new-name" placeholder="collision-events"></div>
      <div class="field"><label>分区数</label><input class="input" id="kafka-new-parts" type="number" value="1" min="1"></div></div>`,
    footer: `<button class="btn" data-close>取消</button><button class="btn btn-primary" data-submit>创建</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          const name = m.body.querySelector("#kafka-new-name").value.trim();
          const partitions = Number(m.body.querySelector("#kafka-new-parts").value) || 1;
          await api.post("/api/kafka/topics", { name, partitions });
          modal.close(); state.topic = name; await render(state.root, state.ctx);
          toast("Topic 已创建", "success");
        } catch (error) { showError(error); }
      });
    },
  });
}

function produceMessage() {
  const modal = openModal({
    title: `生产消息 · ${state.topic}`, wide: true,
    body: `<div class="form-grid">
      <div class="field"><label>分区</label><select class="select" id="kafka-produce-part">${state.partitions.map((item) =>
        `<option value="${item.partition}" ${item.partition === state.partition ? "selected" : ""}>${item.partition}</option>`).join("")}</select></div>
      <div class="field"><label>Key（可选）</label><input class="input" id="kafka-produce-key"></div>
      <div class="field full"><label>Value</label><textarea class="textarea" id="kafka-produce-value" style="min-height:180px"></textarea></div></div>`,
    footer: `<button class="btn" data-close>取消</button><button class="btn btn-primary" data-submit>${icon("send", 15)} 发送</button>`,
    onMount: (m) => {
      m.footer.querySelector("[data-submit]").addEventListener("click", async () => {
        try {
          await api.post("/api/kafka/messages", {
            topic: state.topic,
            partition: Number(m.body.querySelector("#kafka-produce-part").value),
            key: m.body.querySelector("#kafka-produce-key").value,
            value: m.body.querySelector("#kafka-produce-value").value,
          });
          modal.close(); toast("消息已发送", "success"); await loadTopic();
        } catch (error) { showError(error); }
      });
    },
  });
}

async function deleteTopic() {
  if (!state.topic) return;
  if (!await confirmDialog({ title: "删除 Topic", message: `删除 ${state.topic} 及全部消息？`, confirmText: "删除", danger: true })) return;
  try {
    await api.del(`/api/kafka/topics${qs({ name: state.topic })}`);
    state.topic = ""; await render(state.root, state.ctx); toast("Topic 已删除", "success");
  } catch (error) { showError(error); }
}
