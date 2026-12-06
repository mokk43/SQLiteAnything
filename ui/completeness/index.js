// 能力覆盖：读取 docs/completeness.json，用 tab 按中间件分组展示，避免单页过长。
import { api } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import { emptyState, esc } from "../assets/ui.js";

const STATUS = {
  full: { label: "完整", cls: "success" },
  partial: { label: "部分", cls: "warning" },
  none: { label: "未支持", cls: "danger" },
  planned: { label: "规划中", cls: "outline" },
};

const state = { active: "" };

export async function render(root, ctx) {
  const data = await api.get("/api/completeness");
  const items = data.middlewares || [];
  if (!items.length) {
    root.innerHTML = `<div class="empty">
      <div class="empty-icon">${icon("shield-check", 24)}</div>
      <h3>还没有完整度登记</h3>
      <p>创建 docs/completeness.json 后，这里会展示各中间件的能力矩阵。</p>
    </div>`;
    return { refresh: () => render(root, ctx), title: "能力覆盖" };
  }
  const wanted = ctx.route.params.get("tab");
  const known = new Set(items.map((item) => item.name));
  state.active = (wanted && known.has(wanted)) ? wanted
    : (known.has(state.active) ? state.active : items[0].name);

  const full = items.filter((item) => item.status === "full").length;
  const partial = items.filter((item) => item.status === "partial").length;
  root.innerHTML = `
    <div class="page-head">
      <div>
        <h1 class="page-title">能力覆盖</h1>
        <p class="page-sub">不是“全都能跑”，而是把支持到哪里、哪里明确报错写清楚</p>
      </div>
      <div class="actions">
        <span class="badge success">${full} 个完整</span>
        ${partial ? `<span class="badge warning">${partial} 个部分</span>` : ""}
        <span class="badge outline">更新于 ${esc(data.updated || "—")}</span>
      </div>
    </div>
    <div class="card" style="margin-bottom:14px">
      <div class="card-body" style="padding:12px 18px">
        <div class="soft" style="font-size:12.5px;line-height:1.7">
          这张表与各中间件文档第 5 节、真实环境对比报告（<code class="mono">docs/realenv/</code>）保持一致。
          状态含义：<span class="badge success">完整</span> 客户端可观察行为已覆盖；
          <span class="badge warning">部分</span> 核心路径可用但有明确边界；
          <span class="badge danger">未支持</span> 明确返回错误、不静默假装成功。
        </div>
      </div>
    </div>
    <div class="tabs comp-tabs" id="comp-tabs">
      ${items.map((item) => tabButton(item)).join("")}
    </div>
    <div id="comp-panel"></div>`;

  const tabs = root.querySelector("#comp-tabs");
  tabs.querySelectorAll("[data-tab]").forEach((node) => {
    node.addEventListener("click", () => {
      state.active = node.dataset.tab;
      history.replaceState(null, "", `#/completeness?tab=${encodeURIComponent(state.active)}`);
      drawActive(root, items);
    });
  });
  drawActive(root, items);
  return { refresh: () => render(root, ctx), title: "能力覆盖" };
}

function tabButton(item) {
  const status = STATUS[item.status] || STATUS.partial;
  const count = (item.capabilities || []).length;
  return `<button class="tab ${item.name === state.active ? "active" : ""}" data-tab="${esc(item.name)}">
    <span class="dot" style="background:var(--${status.cls === "success" ? "success" : status.cls === "warning" ? "warning" : status.cls === "danger" ? "danger" : "text-muted"});margin-right:6px"></span>
    ${esc(item.label || item.name)}
    <span class="muted" style="font-size:11px;margin-left:4px">${count}</span>
  </button>`;
}

function drawActive(root, items) {
  const index = Math.max(0, items.findIndex((item) => item.name === state.active));
  const item = items[index];
  root.querySelectorAll("[data-tab]").forEach((node) => {
    node.classList.toggle("active", node.dataset.tab === item.name);
  });
  const panel = root.querySelector("#comp-panel");
  if (!panel) return;
  panel.innerHTML = `
    ${card(item)}
    <div class="comp-nav">
      <button class="btn btn-sm" data-step="-1" ${index <= 0 ? "disabled" : ""}>${icon("chevron-left", 14)} 上一个</button>
      <span class="muted" style="font-size:12px">${index + 1} / ${items.length}</span>
      <button class="btn btn-sm" data-step="1" ${index >= items.length - 1 ? "disabled" : ""}>下一个 ${icon("chevron-right", 14)}</button>
    </div>`;
  panel.querySelectorAll("[data-step]").forEach((node) => {
    node.addEventListener("click", () => {
      const next = index + Number(node.dataset.step);
      if (next < 0 || next >= items.length) return;
      state.active = items[next].name;
      history.replaceState(null, "", `#/completeness?tab=${encodeURIComponent(state.active)}`);
      drawActive(root, items);
    });
  });
}

function card(item) {
  const status = STATUS[item.status] || STATUS.partial;
  const capabilities = item.capabilities || [];
  return `<section class="card">
    <div class="card-head">
      <div>
        <h2 class="card-title">${esc(item.label || item.name)}
          <span class="badge ${status.cls}" style="margin-left:6px">${status.label}</span></h2>
        <p class="card-sub">${esc(item.summary || "")}</p>
      </div>
      <div class="actions" style="font-size:12px">
        ${item.tests ? `<span class="badge outline">${icon("check", 12)} ${esc(item.tests)} 用例</span>` : ""}
        ${item.parity ? `<span class="badge outline">${icon("git-branch", 12)} ${esc(item.parity)} 对比</span>` : ""}
      </div>
    </div>
    <div class="table-wrap">
      <table class="table">
        <thead><tr><th style="width:34%">能力</th><th style="width:14%">状态</th><th>说明</th></tr></thead>
        <tbody>${capabilities.map((capability) => {
          const state = STATUS[capability.status] || STATUS.partial;
          return `<tr>
            <td class="name-cell">${esc(capability.name)}</td>
            <td><span class="badge ${state.cls}">${state.label}</span></td>
            <td class="soft">${esc(capability.note || "")}</td>
          </tr>`;
        }).join("")}</tbody>
      </table>
    </div>
    ${(item.gaps || []).length ? `<div class="card-body" style="border-top:1px solid var(--border)">
      <div class="muted" style="font-size:12px;margin-bottom:8px">明确不支持 / 边界</div>
      <div style="display:flex;gap:6px;flex-wrap:wrap">
        ${item.gaps.map((gap) => `<span class="badge outline">${esc(gap)}</span>`).join("")}
      </div>
    </div>` : ""}
  </section>`;
}
