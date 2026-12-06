// 设置：项目管理、服务与端口、连接、数据与日志、关于。
// 交互参照 Chrome 设置：左侧二级导航 + 右侧分组行；改动即时写回 config.jsonc。
import { api } from "../assets/api.js";
import { icon } from "../assets/icons.js";
import {
  confirmDialog, esc, formatBytes, formatNumber, openModal, setBusy,
  showError, statusBadge, toast,
} from "../assets/ui.js";

const PAGES = [
  { id: "projects", label: "项目", icon: "folder-tree" },
  { id: "services", label: "服务与端口", icon: "server" },
  { id: "connection", label: "连接", icon: "globe" },
  { id: "storage", label: "数据与日志", icon: "hard-drive" },
  { id: "about", label: "关于", icon: "info" },
];

const SERVICE_ICONS = {
  redis: "database",
  mongo: "leaf",
  es: "search",
  neo4j: "git-branch",
  pgwire: "server",
  vector: "boxes",
  s3: "hard-drive",
  kafka: "radio",
  mqtt: "radio",
  nacos: "network",
};

function formatUptime(seconds) {
  const total = Math.max(0, Math.floor(Number(seconds) || 0));
  if (total < 60) return `${total} 秒`;
  if (total < 3600) return `${Math.floor(total / 60)} 分钟`;
  if (total < 86400) return `${Math.floor(total / 3600)} 小时`;
  return `${Math.floor(total / 86400)} 天`;
}

function pageIdFrom(route) {
  const wanted = route && route.parts && route.parts[0];
  return PAGES.some((page) => page.id === wanted) ? wanted : "services";
}

export async function render(root, ctx) {
  const state = {
    data: await api.get("/api/services"),
    active: pageIdFrom(ctx.route),
    chain: Promise.resolve(),
  };

  // ------------------------------------------------------------ 动作队列
  // 同一页面上的写操作串行执行：连点开关、改端口又点重启都不会互相踩。
  function mutate(task, done) {
    state.chain = state.chain
      .then(async () => {
        const data = await task();
        state.data = data;
        paint();
        if (done) done(data);
      })
      .catch((error) => {
        showError(error);
        paint();
      });
    return state.chain;
  }

  function service(name) {
    return state.data.services.find((item) => item.name === name) || {};
  }

  // ------------------------------------------------------------ 页面骨架
  function shell() {
    const data = state.data;
    const project = data.project || {};
    return `
      <div class="page-head">
        <div>
          <h1 class="page-title">设置</h1>
          <p class="page-sub">当前项目 <b>${esc(project.name || "")}</b>；修改会同步写回
            <span class="mono">${esc(shortPath((state.data.server || {}).configPath))}</span>。</p>
        </div>
        <div class="actions">
          <span class="badge ${data.running ? "success" : "outline"}">
            <span class="dot ${data.running ? "up" : "down"}"></span>
            当前项目运行中 ${data.running} / ${data.total}
          </span>
          <button class="btn btn-sm" id="settings-refresh">${icon("refresh-cw", 15)} 刷新</button>
        </div>
      </div>
      <div class="settings-layout">
        <aside class="settings-nav" aria-label="设置分类">
          ${PAGES.map((page) => `
            <button class="settings-nav-item ${page.id === state.active ? "active" : ""}"
                    data-pane="${page.id}">
              ${icon(page.icon, 16)}<span>${esc(page.label)}</span>
            </button>`).join("")}
        </aside>
        <div class="settings-panes">
          ${paneProjects()}
          ${paneServices()}
          ${paneConnection()}
          ${paneStorage()}
          ${paneAbout()}
        </div>
      </div>`;
  }

  function shortPath(path) {
    if (!path) return "config.jsonc";
    const parts = String(path).split(/[\\/]/);
    return parts[parts.length - 1] || path;
  }

  // ------------------------------------------------------------ 项目
  function paneProjects() {
    const data = state.data;
    const projects = data.projects || [];
    return `
      <section class="settings-pane ${state.active === "projects" ? "" : "hidden"}"
               data-pane-body="projects">
        <div class="settings-toolbar">
          <div class="settings-toolbar-text">
            <span class="dot up"></span>共 ${projects.length} 个项目；每个项目独立端口与数据目录
          </div>
          <div class="actions">
            <button class="btn btn-sm btn-primary" data-new-project>
              ${icon("plus", 14)} 新建项目
            </button>
          </div>
        </div>
        <div class="settings-card">
          ${projects.map(projectRow).join("")}
        </div>
        <div class="settings-note" style="margin-top:14px">
          ${icon("info", 15)}
          <div>切换项目只切换控制台读写的数据目录，不会停掉其它项目已启动的端口；
          删除项目只删配置，不删数据目录里的 <span class="mono">.db</span> 文件。</div>
        </div>
      </section>`;
  }

  function projectRow(project) {
    const active = project.id === (state.data.project || {}).id;
    const canDelete = (state.data.projects || []).length > 1;
    return `
      <div class="settings-row project-row ${active ? "managed" : ""}" data-project="${project.id}">
        <div class="settings-row-icon">${icon("folder-tree", 19)}</div>
        <div class="settings-row-main">
          <div class="settings-row-title">
            <span>${esc(project.name)}</span>
            ${active ? `<span class="badge success">当前项目</span>` : ""}
            <span class="badge outline mono">${esc(project.id)}</span>
          </div>
          <div class="settings-row-meta">
            <span class="mono">${esc(project.data)}</span>
            <span>运行 ${project.running} / ${project.total}</span>
          </div>
        </div>
        <div class="settings-row-controls">
          ${active ? "" : `<button class="btn btn-sm" data-activate>${icon("circle-dot", 14)} 切换</button>`}
          <button class="btn btn-sm" data-rename>${icon("pen-line", 14)} 重命名</button>
          <button class="btn btn-sm btn-danger" data-remove ${canDelete ? "" : "disabled"}
                  title="${canDelete ? "删除项目（保留数据文件）" : "至少保留一个项目"}">
            ${icon("trash-2", 14)} 删除
          </button>
        </div>
      </div>`;
  }

  function openProjectEditor({ title, project, withData, onSave }) {
    const modal = openModal({
      title,
      body: `
        <div class="field">
          <label for="project-name">项目名</label>
          <input class="input" id="project-name" maxlength="60"
                 value="${esc(project ? project.name : "")}" placeholder="例如：物理实验">
        </div>
        ${withData ? `
        <div class="field">
          <label for="project-data">数据目录（可选）</label>
          <input class="input mono" id="project-data" spellcheck="false"
                 value="${esc(project ? project.data : "")}"
                 placeholder="留空则使用 data/&lt;项目 id&gt;">
          <span class="hint">相对路径相对 config.jsonc 所在目录；不会自动搬迁已有 .db。</span>
        </div>` : ""}`,
      footer: `<button class="btn" data-close>取消</button>
               <button class="btn btn-primary" data-save>${icon("save", 15)} 保存</button>`,
      onMount(instance) {
        const save = instance.footer.querySelector("[data-save]");
        const input = instance.body.querySelector("#project-name");
        input.focus();
        const submit = () => {
          const name = input.value.trim();
          if (!name) {
            toast("项目名不能为空", "warning");
            return;
          }
          const dataInput = instance.body.querySelector("#project-data");
          onSave({ name, data: dataInput ? dataInput.value.trim() : undefined });
          instance.close();
        };
        save.addEventListener("click", submit);
        input.addEventListener("keydown", (event) => {
          if (event.key === "Enter") submit();
        });
      },
    });
    return modal;
  }

  // ------------------------------------------------------------ 服务与端口
  function paneServices() {
    const data = state.data;
    const project = data.project || {};
    return `
      <section class="settings-pane ${state.active === "services" ? "" : "hidden"}"
               data-pane-body="services">
        <h2 class="settings-heading">服务与端口</h2>
        <p class="settings-sub">项目 <b>${esc(project.name || "")}</b> 的中间件；开关控制是否监听，
        改端口会立即用新端口重启（失败自动回滚），并写回 config.jsonc。</p>
        <div class="settings-toolbar">
          <div class="settings-toolbar-text">
            <span class="dot ${data.running ? "up" : "down"}"></span>
            ${data.running} 个服务正在监听，${data.total - data.running} 个已停止
          </div>
          <div class="actions">
            <button class="btn btn-sm" data-bulk="start">${icon("play", 14)} 全部启动</button>
            <button class="btn btn-sm btn-danger" data-bulk="stop">${icon("unplug", 14)} 全部停止</button>
          </div>
        </div>
        <div class="settings-card">
          ${data.services.map(serviceRow).join("")}
        </div>
        <div class="settings-note" style="margin-top:14px">
          ${icon("info", 15)}
          <div>「全部启动」只启动当前项目里已配置过的服务；每个项目同一时间只能有一个同名服务，
          端口冲突会逐条报错。控制台端口与全局日志在「连接」「数据与日志」里改。</div>
        </div>
      </section>`;
  }

  function serviceRow(item) {
    const iconName = SERVICE_ICONS[item.name] || "boxes";
    const since = item.since ? Date.now() / 1000 - item.since : 0;
    const meta = [
      `<span class="mono">:${item.port}</span>`,
      item.autoStart ? "随 serve 自启动" : "需手动启动",
      `${esc(item.dataFile)} · ${formatBytes(item.dataSize || 0)}`,
    ];
    if (item.running && since) meta.push(`已运行 ${formatUptime(since)}`);
    return `
      <div class="settings-row" data-row="${item.name}">
        <div class="settings-row-icon">${icon(iconName, 19)}</div>
        <div class="settings-row-main">
          <div class="settings-row-title">
            <span>${esc(item.label)}</span>
            ${statusBadge(item.running)}
            <span class="badge outline">${esc(item.kind)}</span>
          </div>
          <div class="settings-row-desc">${esc(item.summary)}</div>
          <div class="settings-row-meta">${meta.map((part) => `<span>${part}</span>`).join("")}</div>
          ${item.error ? `<div class="settings-row-error">${icon("circle-alert", 13)}
            <span>${esc(item.error)}</span></div>` : ""}
        </div>
        <div class="settings-row-controls">
          <label class="switch" title="启动 / 停止">
            <input type="checkbox" data-toggle ${item.running ? "checked" : ""}>
            <span class="track"></span>
            <span class="switch-label">${item.running ? "已启动" : "已停止"}</span>
          </label>
          <label class="port-field" title="修改端口并写回 config.jsonc">
            <span>端口</span>
            <input class="input" type="number" inputmode="numeric" min="1" max="65535"
                   value="${item.port}" data-port>
          </label>
          <button class="btn btn-sm" data-restart title="用当前端口重启">
            ${icon("rotate-ccw", 14)} 重启
          </button>
          ${item.console ? `<a class="btn btn-sm btn-ghost" href="#/${item.name}"
            title="打开 ${esc(item.label)} 控制台">${icon("arrow-up-right", 14)} 控制台</a>` : ""}
        </div>
      </div>`;
  }

  // ------------------------------------------------------------ 连接
  function paneConnection() {
    const server = state.data.server || {};
    const bind = server.configBind || server.bind || "127.0.0.1";
    const known = bind === "127.0.0.1" || bind === "0.0.0.0";
    return `
      <section class="settings-pane ${state.active === "connection" ? "" : "hidden"}"
               data-pane-body="connection">
        <h2 class="settings-heading">连接</h2>
        <p class="settings-sub">进程级设置（所有项目共用）。保存后写入 config.jsonc，
        重启 serve 生效；正在运行的端口不会因为这里改了地址就立刻换绑。</p>
        <div class="settings-card">
          <div class="settings-form">
            ${server.legacy ? `
            <div class="settings-note">
              ${icon("circle-alert", 15)}
              <div>当前是旧 app.ini 兼容模式（只读），设置不能保存。删除 app.ini 后重启
              serve 会自动生成 config.jsonc。</div>
            </div>` : ""}
            <div class="field">
              <label for="set-bind">监听地址</label>
              <select class="select" id="set-bind">
                <option value="127.0.0.1" ${bind === "127.0.0.1" ? "selected" : ""}>
                  127.0.0.1 — 仅本机访问（推荐）
                </option>
                <option value="0.0.0.0" ${bind === "0.0.0.0" ? "selected" : ""}>
                  0.0.0.0 — 允许局域网访问
                </option>
                ${known ? "" : `<option value="${esc(bind)}" selected>${esc(bind)}（自定义）</option>`}
              </select>
            </div>
            <div class="field">
              <label for="set-ui-port">控制台端口</label>
              <input class="input mono" id="set-ui-port" type="number" inputmode="numeric"
                     min="1" max="65535" value="${Number(server.uiPort) || 8080}">
              <span class="hint">当前进程实际监听
                <span class="mono">:${server.uiPortActual || "—"}</span>；保存后重启 serve 生效。</span>
            </div>
            <div class="field">
              <label class="check" style="font-weight:600;color:var(--text-soft)">
                <input type="checkbox" id="set-verbose" ${server.verbose ? "checked" : ""}>
                记录客户端连接与每条请求（verbose）
              </label>
              <span class="hint">重启后生效；日志量会明显增加。</span>
            </div>
            <div class="settings-note">
              ${icon("circle-alert", 15)}
              <div>控制台和所有中间件都没有登录鉴权。改成 <span class="mono">0.0.0.0</span>
              后，同一局域网内的任何人都能读写这些数据文件；只在可信网络里这么做。</div>
            </div>
            <div class="settings-form-actions">
              <button class="btn btn-primary" data-save-connection ${server.legacy ? "disabled" : ""}>
                ${icon("save", 15)} 保存连接设置
              </button>
            </div>
          </div>
        </div>
      </section>`;
  }

  // ------------------------------------------------------------ 数据与日志
  function paneStorage() {
    const server = state.data.server || {};
    const project = state.data.project || {};
    return `
      <section class="settings-pane ${state.active === "storage" ? "" : "hidden"}"
               data-pane-body="storage">
        <h2 class="settings-heading">数据与日志</h2>
        <p class="settings-sub">项目数据目录按项目隔离；日志是进程级的。修改只写回
        config.jsonc，重启 serve 后生效，不会自动搬迁已有的 <span class="mono">.db</span> 文件。</p>
        <div class="settings-card">
          <div class="settings-form">
            <div class="field">
              <label for="set-project-data">项目数据目录（${esc(project.name || "")}）</label>
              <input class="input mono" id="set-project-data" value="${esc(project.data || "")}"
                     spellcheck="false">
              <span class="hint">先停止该项目下所有服务才能改；相对路径相对 config.jsonc 所在目录。</span>
            </div>
            <div class="field">
              <label for="set-log">日志文件（全局）</label>
              <input class="input mono" id="set-log" value="${esc(server.log || "")}"
                     placeholder="留空表示不写日志文件" spellcheck="false">
              <span class="hint">统一落在项目根 <span class="mono">logs/</span> 下；留空则只打 stderr。</span>
            </div>
            <div class="field">
              <label>配置文件</label>
              <div class="settings-readonly mono">${esc(server.configPath || "config.jsonc")}</div>
              <span class="hint">${server.configExists
                ? "设置页的写入都落在这个文件；保存时会规范化重写（手写注释会丢失）。"
                : "文件尚不存在，第一次保存设置时会自动创建。"}</span>
            </div>
            <div class="settings-form-actions">
              <button class="btn btn-primary" data-save-storage ${server.legacy ? "disabled" : ""}>
                ${icon("save", 15)} 保存数据与日志设置
              </button>
            </div>
          </div>
        </div>
      </section>`;
  }

  // ------------------------------------------------------------ 关于
  function paneAbout() {
    const data = state.data;
    const server = data.server || {};
    const project = data.project || {};
    return `
      <section class="settings-pane ${state.active === "about" ? "" : "hidden"}"
               data-pane-body="about">
        <h2 class="settings-heading">关于</h2>
        <p class="settings-sub">SQLiteAnything 把一个 Python 服务 + SQLite 变成一排中间件的真协议端口；
        多项目共用进程，各自一套端口与数据目录。</p>
        <div class="settings-card">
          <div class="settings-about">
            <dl class="settings-kv">
              <dt>控制台</dt><dd>SQLiteAnything Console · 1.0</dd>
              <dt>项目</dt><dd>${formatNumber((data.projects || []).length)} 个（当前 ${esc(project.name || "")}）</dd>
              <dt>配置文件</dt><dd class="mono">${esc(server.configPath || "")}</dd>
              <dt>当前数据目录</dt><dd class="mono">${esc(project.data || "")}</dd>
              <dt>监听地址</dt><dd class="mono">${esc(server.configBind || server.bind || "")}
                （当前进程 ${esc(server.bind || "")}）</dd>
              <dt>控制台端口</dt><dd class="mono">${server.uiPortActual || "—"}（配置 ${server.uiPort}）</dd>
              <dt>日志</dt><dd class="mono">${esc(server.log || "（只输出到 stderr）")}</dd>
            </dl>
            <div class="settings-note" style="margin-top:16px">
              ${icon("shield-check", 15)}
              <div>默认只监听 <span class="mono">127.0.0.1</span>，没有登录鉴权；控制台能直接读写数据文件，
              不要暴露到公网。能力覆盖与各中间件的支持边界见「能力覆盖」页。</div>
            </div>
            <div class="settings-form-actions">
              <a class="btn" href="#/overview">${icon("layout-dashboard", 15)} 概览</a>
              <a class="btn" href="#/completeness">${icon("shield-check", 15)} 能力覆盖</a>
            </div>
          </div>
        </div>
      </section>`;
  }

  // ------------------------------------------------------------ 渲染与事件
  function paint() {
    root.innerHTML = shell();
    bind();
    updateNav();
  }

  function updateNav() {
    root.querySelectorAll("[data-pane]").forEach((button) => {
      button.classList.toggle("active", button.dataset.pane === state.active);
    });
    root.querySelectorAll("[data-pane-body]").forEach((pane) => {
      pane.classList.toggle("hidden", pane.dataset.paneBody !== state.active);
    });
  }

  function bind() {
    root.querySelectorAll("[data-pane]").forEach((button) => {
      button.addEventListener("click", () => {
        state.active = button.dataset.pane;
        updateNav();
      });
    });
    root.querySelectorAll("[data-bulk]").forEach((button) => {
      button.addEventListener("click", () => {
        bulk(button.dataset.bulk === "start", button);
      });
    });
    root.querySelector("[data-new-project]")?.addEventListener("click", () => {
      openProjectEditor({
        title: "新建项目",
        withData: true,
        onSave: ({ name, data }) => mutate(
          async () => {
            const snapshot = await api.post("/api/projects", { name, data });
            await ctx.reloadOverview();
            return snapshot;
          },
          () => toast(`项目 ${name} 已创建并切换`, "success"),
        ),
      });
    });
    root.querySelectorAll("[data-project]").forEach((row) => {
      const projectId = row.dataset.project;
      const project = (state.data.projects || []).find((item) => item.id === projectId);
      if (!project) return;
      row.querySelector("[data-activate]")?.addEventListener("click", () => {
        mutate(
          async () => {
            const snapshot = await api.post(
              `/api/projects/${encodeURIComponent(projectId)}/activate`);
            await ctx.reloadOverview();
            return snapshot;
          },
          () => toast(`已切换到项目 ${project.name}`, "success"),
        );
      });
      row.querySelector("[data-rename]")?.addEventListener("click", () => {
        openProjectEditor({
          title: `重命名项目：${project.name}`,
          project,
          withData: false,
          onSave: ({ name }) => mutate(
            async () => {
              const snapshot = await api.patch(
                `/api/projects/${encodeURIComponent(projectId)}`, { name });
              await ctx.reloadOverview();
              return snapshot;
            },
            () => toast("项目名已保存", "success"),
          ),
        });
      });
      row.querySelector("[data-remove]")?.addEventListener("click", async () => {
        const ok = await confirmDialog({
          title: "删除项目",
          message: `确定删除项目「${project.name}」？只会删除配置，`
            + `数据目录 ${project.data} 里的文件会保留。`,
          confirmText: "删除项目",
          danger: true,
        });
        if (!ok) return;
        mutate(
          async () => {
            const snapshot = await api.del(
              `/api/projects/${encodeURIComponent(projectId)}`);
            await ctx.reloadOverview();
            return snapshot;
          },
          () => toast(`项目 ${project.name} 已删除`, "info"),
        );
      });
    });
    root.querySelectorAll("[data-row]").forEach((row) => {
      const name = row.dataset.row;
      const item = service(name);
      const toggle = row.querySelector("[data-toggle]");
      const portInput = row.querySelector("[data-port]");
      const restart = row.querySelector("[data-restart]");
      if (toggle) {
        toggle.addEventListener("change", () => {
          if (toggle.checked) {
            mutate(
              () => api.post(`/api/services/${name}/start`, { port: portInput.value }),
              () => toast(`${item.label} 已启动`, "success"),
            );
          } else {
            mutate(
              () => api.post(`/api/services/${name}/stop`),
              () => toast(`${item.label} 已停止`, "info"),
            );
          }
        });
      }
      if (portInput) {
        const commit = () => {
          const port = Number(portInput.value);
          if (!Number.isInteger(port) || port < 1 || port > 65535) {
            toast("端口必须是 1-65535 的整数", "warning");
            paint();
            return;
          }
          if (port === item.port) return;
          mutate(
            () => api.patch(`/api/services/${name}`, { port }),
            () => toast(`${item.label} 已切换到端口 ${port}`, "success"),
          );
        };
        portInput.addEventListener("change", commit);
        portInput.addEventListener("keydown", (event) => {
          if (event.key === "Enter") {
            event.preventDefault();
            portInput.blur();
          }
        });
      }
      if (restart) {
        restart.addEventListener("click", () => {
          mutate(
            () => api.post(`/api/services/${name}/restart`, { port: portInput.value }),
            () => toast(`${item.label} 已重启`, "success"),
          );
        });
      }
    });
    root.querySelector("#settings-refresh")?.addEventListener("click", (event) => {
      reload(event.currentTarget);
    });
    const saveConnection = root.querySelector("[data-save-connection]");
    if (saveConnection) {
      saveConnection.addEventListener("click", () => {
        const bind = root.querySelector("#set-bind").value;
        const uiPort = Number(root.querySelector("#set-ui-port").value);
        const verbose = root.querySelector("#set-verbose").checked;
        if (!Number.isInteger(uiPort) || uiPort < 1 || uiPort > 65535) {
          toast("控制台端口必须是 1-65535 的整数", "warning");
          return;
        }
        mutate(
          () => api.put("/api/settings", { bind, uiPort, verbose }),
          () => toast("连接设置已保存，重启 serve 后生效", "success"),
        );
      });
    }
    const saveStorage = root.querySelector("[data-save-storage]");
    if (saveStorage) {
      saveStorage.addEventListener("click", async () => {
        const dataDir = root.querySelector("#set-project-data").value.trim();
        const logFile = root.querySelector("#set-log").value.trim();
        if (!dataDir) {
          toast("项目数据目录不能为空", "warning");
          return;
        }
        const projectId = (state.data.project || {}).id;
        const changedData = dataDir !== (state.data.project || {}).data;
        const changedLog = logFile !== (state.data.server || {}).log;
        if (!changedData && !changedLog) {
          toast("没有需要保存的修改", "info");
          return;
        }
        mutate(
          async () => {
            let snapshot = state.data;
            if (changedData) {
              snapshot = await api.patch(
                `/api/projects/${encodeURIComponent(projectId)}`, { data: dataDir });
            }
            if (changedLog) {
              snapshot = await api.put("/api/settings", { log: logFile });
            }
            await ctx.reloadOverview();
            return snapshot;
          },
          () => toast("数据与日志设置已保存，重启 serve 后生效", "success"),
        );
      });
    }
  }

  async function bulk(start, button) {
    setBusy(button, true, start ? "启动中…" : "停止中…");
    try {
      const data = await api.post(
        `/api/services/${start ? "start-all" : "stop-all"}`);
      state.data = data;
      paint();
      const errors = data.errors || {};
      const failed = Object.keys(errors);
      if (failed.length) {
        toast(`部分服务未启动：${failed.join("、")}`, "warning", 6000);
      } else {
        toast(start ? "已启动当前项目全部服务" : "已停止当前项目全部服务", "success");
      }
    } catch (error) {
      showError(error);
      setBusy(button, false);
      paint();
    }
  }

  async function reload(button) {
    if (button) setBusy(button, true, "刷新中…");
    try {
      state.data = await api.get("/api/services");
      await ctx.reloadOverview();
      paint();
    } catch (error) {
      showError(error);
      if (button) setBusy(button, false);
    }
  }

  paint();
  return {
    title: "设置",
    refresh: () => reload(null),
  };
}
