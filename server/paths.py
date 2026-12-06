"""运行路径：源码运行与 PyInstaller 冻结 exe 的区别都在这里。

- ``app_root()``：**可写**目录。源码运行时是项目根；exe 运行时是 exe 所在目录，
  用来放 ``config.jsonc``、``data/``、``logs/``。
- ``bundle_root()``：**只读**资源目录。源码运行时也是项目根；exe 运行时是
  PyInstaller 的 ``_MEIPASS`` 临时解压目录，用来找 ``ui/``、``docs/completeness.json``
  等随包资源。

其它模块不要自己用 ``__file__`` 推项目根，统一走这两个函数，避免 onefile exe
把数据写进临时目录、退出即丢。
"""
from __future__ import annotations

import sys
from pathlib import Path


def is_frozen() -> bool:
    """当前是否运行在 PyInstaller 打包的 exe 里。"""
    return bool(getattr(sys, "frozen", False))


def app_root() -> Path:
    """可写根目录：exe 所在目录，或源码项目根。"""
    if is_frozen():
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parent.parent


def bundle_root() -> Path:
    """随包资源根目录：onefile 的 ``_MEIPASS``，或源码项目根。"""
    if is_frozen():
        return Path(getattr(sys, "_MEIPASS", app_root())).resolve()
    return app_root()
