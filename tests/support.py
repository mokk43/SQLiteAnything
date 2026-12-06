"""测试共用的 ``serve`` 配置生成：把端口/选项写成临时 ``config.jsonc``。"""
from __future__ import annotations

import json
import os
import socket


def free_port() -> int:
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


def write_serve_config(directory: str, services: dict, *, ui: bool = False,
                       ui_port: int | None = None, log: str = "",
                       project_id: str = "default") -> str:
    """在 ``directory`` 写一份单项目 config.jsonc，返回路径。"""
    data = {
        "version": 1,
        "server": {"bind": "127.0.0.1", "log": log, "verbose": False},
        "ui": {"enabled": ui, "port": ui_port or free_port()},
        "activeProject": project_id,
        "projects": [{
            "id": project_id,
            "name": "测试项目",
            "data": os.path.join(directory, "data"),
            "services": services,
        }],
    }
    path = os.path.join(directory, "config.jsonc")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("// test\n")
        json.dump(data, fh, ensure_ascii=False, indent=2)
    return path
