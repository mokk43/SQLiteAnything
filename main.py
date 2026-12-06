"""SQLiteAnything 入口：``python main.py serve``。

真协议端口的实现在 ``server/`` 下，本文件只做转发::

    python main.py serve                       # 读 config.jsonc（缺失时自动生成/迁移）
    python main.py serve --config other.jsonc  # 换一份配置
    python main.py serve --ui 8081             # 临时覆盖控制台端口
    python main.py serve help                  # 查看参数

端口、鉴权、项目等都在 ``config.jsonc`` 和启动后的 Web 设置页里管理。
"""
from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


def usage() -> str:
    return "\n".join([
        "用法: SQLiteAnything-v<版本>.exe [serve] [--config config.jsonc] [--ui 8080] [--force]",
        "      python main.py serve [--config config.jsonc] [--ui 8080] [--force]",
        "      SQLiteAnything-v<版本>.exe --version",
        "",
        "  serve   按 config.jsonc 启动多个项目/端口，并提供 Web 设置页",
        "          （默认 http://127.0.0.1:8080/ ，端口见 config.jsonc 的 ui）",
        "",
        "双击 exe（不带参数）等价于 serve；--help 查看本说明。",
    ])


def _print_version() -> int:
    from server.version import __version__
    print(f"SQLiteAnything {__version__}")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args and args[0] in ("-V", "--version", "version"):
        return _print_version()
    if getattr(sys, "frozen", False):
        # 双击 exe（无参数）或直接传 --ui/--config 时，都按 serve 处理
        if not args or args[0] not in ("serve", "-h", "--help", "help"):
            args = ["serve", *args]
    if not args or args[0] in ("-h", "--help", "help"):
        print(usage())
        return 0
    if args[0] == "serve":
        from server.cli import serve
        return serve(args[1:])
    print(f"未知命令: {args[0]}", file=sys.stderr)
    print(usage(), file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
