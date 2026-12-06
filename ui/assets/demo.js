// 各中间件通用的「试跑数据」按钮：载入示例数据 / 清空示例数据。
// 示例数据由后端 server/console/demo.py 统一写入，命名固定，清理不会碰用户数据。
import { api } from "./api.js";
import { icon } from "./icons.js";
import { confirmDialog, setBusy, showError, toast } from "./ui.js";

export function demoButtons() {
  return `
    <button class="btn" data-demo-seed title="写入一组可辨识的示例数据，便于直接体验">
      ${icon("sparkles", 15)} 载入示例
    </button>
    <button class="btn" data-demo-clear title="只删除由示例按钮写入的数据">
      ${icon("trash-2", 15)} 清空示例
    </button>`;
}

export function bindDemo(root, name, { onChange } = {}) {
  const seed = root.querySelector("[data-demo-seed]");
  const clear = root.querySelector("[data-demo-clear]");
  if (seed) {
    seed.addEventListener("click", async () => {
      setBusy(seed, true, "写入中…");
      try {
        const data = await api.post(`/api/${name}/demo`);
        toast(`已载入示例数据：${data.summary}`, "success", 5200);
        if (onChange) await onChange();
      } catch (error) {
        showError(error);
      } finally {
        setBusy(seed, false);
      }
    });
  }
  if (clear) {
    clear.addEventListener("click", async () => {
      if (!await confirmDialog({
        title: "清空示例数据",
        message: "只删除由「载入示例」写入的固定命名数据，不会动你自己创建的数据。继续？",
        confirmText: "清空示例",
        danger: true,
      })) return;
      setBusy(clear, true, "清理中…");
      try {
        const data = await api.del(`/api/${name}/demo`);
        toast(`已清理示例数据：${data.summary}`, "success", 5200);
        if (onChange) await onChange();
      } catch (error) {
        showError(error);
      } finally {
        setBusy(clear, false);
      }
    });
  }
}
