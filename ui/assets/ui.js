// UI 小工具：转义、格式化、弹窗、抽屉、Toast。无第三方依赖。
import { icon } from "./icons.js";

export function esc(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}

export function formatBytes(value) {
  const bytes = Number(value) || 0;
  if (bytes < 1024) return `${bytes} B`;
  const units = ["KB", "MB", "GB", "TB", "PB"];
  let size = bytes / 1024;
  let index = 0;
  while (size >= 1024 && index < units.length - 1) { size /= 1024; index += 1; }
  return `${size >= 100 ? size.toFixed(0) : size >= 10 ? size.toFixed(1) : size.toFixed(2)} ${units[index]}`;
}

export function formatNumber(value) {
  return new Intl.NumberFormat("zh-CN").format(Number(value) || 0);
}

export function formatDate(epochSeconds) {
  if (!epochSeconds) return "—";
  const date = new Date(Number(epochSeconds) * 1000);
  if (Number.isNaN(date.getTime())) return "—";
  const pad = (n) => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} `
    + `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

export function formatIso(text) {
  if (!text) return "—";
  const date = new Date(text);
  if (Number.isNaN(date.getTime())) return String(text);
  const pad = (n) => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} `
    + `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

export function formatRelative(epochSeconds) {
  if (!epochSeconds) return "—";
  const seconds = Math.max(0, Date.now() / 1000 - Number(epochSeconds));
  if (seconds < 10) return "刚刚";
  if (seconds < 60) return `${Math.floor(seconds)} 秒前`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)} 分钟前`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)} 小时前`;
  return `${Math.floor(seconds / 86400)} 天前`;
}

export function formatMs(value) {
  const ms = Number(value) || 0;
  if (ms < 1000) return `${ms} ms`;
  return `${(ms / 1000).toFixed(1)} s`;
}

export function truncate(value, length = 48) {
  const text = String(value ?? "");
  return text.length > length ? `${text.slice(0, length)}…` : text;
}

export function debounce(fn, wait = 250) {
  let timer = null;
  return (...args) => {
    clearTimeout(timer);
    timer = setTimeout(() => fn(...args), wait);
  };
}

export function fileVisual(name, contentType = "") {
  const lower = String(name || "").toLowerCase();
  const type = String(contentType || "").toLowerCase();
  if (type.startsWith("image/") || /\.(png|jpe?g|gif|webp|svg|bmp|ico)$/.test(lower)) {
    return { icon: "image", css: "image" };
  }
  if (type.includes("json") || /\.(json|jsonl)$/.test(lower)) return { icon: "file-json", css: "code" };
  if (/\.(js|ts|py|java|go|rs|c|cpp|h|css|scss|html|xml|yml|yaml|toml|sh|ps1)$/.test(lower)) {
    return { icon: "file-code", css: "code" };
  }
  if (/\.(csv|xlsx?|ods)$/.test(lower)) return { icon: "file-spreadsheet", css: "text" };
  if (/\.(md|txt|log|properties|conf|ini)$/.test(lower) || type.startsWith("text/")) {
    return { icon: "file-text", css: "text" };
  }
  if (/\.(mp4|mov|avi|webm|mkv)$/.test(lower)) return { icon: "film", css: "image" };
  if (/\.(mp3|wav|flac|aac|ogg)$/.test(lower)) return { icon: "music", css: "image" };
  if (/\.(zip|tar|gz|7z|rar)$/.test(lower)) return { icon: "archive", css: "text" };
  return { icon: "file", css: "" };
}

export function copyText(text) {
  if (navigator.clipboard && window.isSecureContext) {
    return navigator.clipboard.writeText(String(text));
  }
  const area = document.createElement("textarea");
  area.value = String(text);
  area.style.position = "fixed";
  area.style.opacity = "0";
  document.body.appendChild(area);
  area.select();
  try { document.execCommand("copy"); } catch { /* ignore */ }
  area.remove();
  return Promise.resolve();
}

// ---------------------------------------------------------------- Toast

function toastRoot() {
  let root = document.getElementById("toasts");
  if (!root) {
    root = document.createElement("div");
    root.id = "toasts";
    document.body.appendChild(root);
  }
  return root;
}

export function toast(message, type = "info", timeout = 3800) {
  const root = toastRoot();
  const node = document.createElement("div");
  node.className = `toast ${type}`;
  const glyph = type === "error" ? "circle-alert"
    : type === "success" ? "circle-check"
      : type === "warning" ? "circle-alert" : "info";
  node.innerHTML = `${icon(glyph, 16)}<div class="toast-text">${esc(message)}</div>`;
  root.appendChild(node);
  window.setTimeout(() => {
    node.style.opacity = "0";
    node.style.transition = "opacity .2s";
    window.setTimeout(() => node.remove(), 220);
  }, Math.max(1200, timeout));
  return node;
}

export function showError(error) {
  const message = error && error.message ? error.message : String(error);
  toast(message, "error", 6000);
  if (window.console) console.error(error);
}

// ---------------------------------------------------------------- 弹窗

export function openModal({ title, body = "", footer = "", wide = false, slim = false, onMount } = {}) {
  const overlay = document.createElement("div");
  overlay.className = "modal-backdrop";
  overlay.innerHTML = `
    <div class="modal ${wide ? "wide" : ""} ${slim ? "slim" : ""}" role="dialog" aria-modal="true">
      <div class="modal-head">
        <h2 class="modal-title">${esc(title || "")}</h2>
        <button class="icon-btn" data-close aria-label="关闭">${icon("x", 18)}</button>
      </div>
      <div class="modal-body"></div>
      ${footer ? `<div class="modal-foot">${footer}</div>` : ""}
    </div>`;
  const bodyNode = overlay.querySelector(".modal-body");
  if (body instanceof Node) bodyNode.appendChild(body);
  else bodyNode.innerHTML = body;
  const close = () => {
    overlay.remove();
    document.removeEventListener("keydown", onKey);
  };
  const onKey = (event) => {
    if (event.key === "Escape") close();
  };
  overlay.addEventListener("click", (event) => {
    if (event.target === overlay || event.target.closest("[data-close]")) close();
  });
  document.addEventListener("keydown", onKey);
  document.body.appendChild(overlay);
  const modal = {
    overlay,
    body: bodyNode,
    footer: overlay.querySelector(".modal-foot"),
    close,
  };
  if (onMount) onMount(modal);
  return modal;
}

export function confirmDialog({
  title = "确认操作",
  message = "",
  confirmText = "确认",
  cancelText = "取消",
  danger = false,
} = {}) {
  return new Promise((resolve) => {
    let settled = false;
    const finish = (value) => {
      if (settled) return;
      settled = true;
      modal.close();
      resolve(value);
    };
    const modal = openModal({
      title,
      slim: true,
      body: `<p class="soft" style="margin:0;font-size:13.5px;line-height:1.7">${esc(message)}</p>`,
      footer: `<button class="btn" data-cancel>${esc(cancelText)}</button>
               <button class="btn ${danger ? "btn-danger" : "btn-primary"}" data-confirm>${esc(confirmText)}</button>`,
      onMount: (m) => {
        m.footer.querySelector("[data-cancel]").addEventListener("click", () => finish(false));
        m.footer.querySelector("[data-confirm]").addEventListener("click", () => finish(true));
      },
    });
    modal.overlay.addEventListener("click", (event) => {
      if (event.target === modal.overlay) finish(false);
    });
  });
}

export function openDrawer({ title, subtitle = "", body = "", footer = "", onMount } = {}) {
  const backdrop = document.createElement("div");
  backdrop.className = "drawer-backdrop";
  const drawer = document.createElement("aside");
  drawer.className = "drawer";
  drawer.innerHTML = `
    <div class="drawer-head">
      <div style="min-width:0">
        <h2 class="modal-title" style="font-size:15px">${esc(title || "")}</h2>
        ${subtitle ? `<div class="muted" style="font-size:12px;margin-top:3px">${esc(subtitle)}</div>` : ""}
      </div>
      <button class="icon-btn" data-close aria-label="关闭">${icon("x", 18)}</button>
    </div>
    <div class="drawer-body"></div>
    ${footer ? `<div class="drawer-foot">${footer}</div>` : ""}`;
  const bodyNode = drawer.querySelector(".drawer-body");
  if (body instanceof Node) bodyNode.appendChild(body);
  else bodyNode.innerHTML = body;
  const close = () => {
    backdrop.remove();
    drawer.remove();
    document.removeEventListener("keydown", onKey);
  };
  const onKey = (event) => { if (event.key === "Escape") close(); };
  backdrop.addEventListener("click", close);
  drawer.addEventListener("click", (event) => {
    if (event.target.closest("[data-close]")) close();
  });
  document.addEventListener("keydown", onKey);
  document.body.appendChild(backdrop);
  document.body.appendChild(drawer);
  const result = { drawer, body: bodyNode, footer: drawer.querySelector(".drawer-foot"), close };
  if (onMount) onMount(result);
  return result;
}

export function emptyState({ iconName = "database", title, text, action = "" } = {}) {
  return `<div class="empty">
    <div class="empty-icon">${icon(iconName, 24)}</div>
    <h3>${esc(title || "暂无数据")}</h3>
    ${text ? `<p>${esc(text)}</p>` : ""}
    ${action}
  </div>`;
}

export function spinner(text = "加载中…") {
  return `<div class="loading-line"><span class="spinner"></span> ${esc(text)}</div>`;
}

export function statusBadge(running, label) {
  return `<span class="badge ${running ? "success" : "outline"}">`
    + `<span class="dot ${running ? "up" : "down"}"></span>${esc(label || (running ? "在线" : "离线"))}</span>`;
}

export function setBusy(button, busy, text = "处理中…") {
  if (!button) return;
  if (busy) {
    button.dataset.original = button.innerHTML;
    button.disabled = true;
    button.innerHTML = `<span class="spinner"></span>${esc(text)}`;
  } else {
    button.disabled = false;
    if (button.dataset.original) button.innerHTML = button.dataset.original;
  }
}
