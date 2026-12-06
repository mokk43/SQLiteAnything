"""MongoDB 协议错误：数字 code + codeName，统一转成命令回包。

客户端（pymongo）只认 ``ok: 0`` 加上 ``errmsg`` / ``code`` / ``codeName``，
所以内部一律抛这些异常，由 ``commands.dispatch`` 兜底成 BSON 文档。
"""
from __future__ import annotations

from typing import Any


class MongoError(Exception):
    """带 MongoDB 错误码的异常。"""

    code = 1
    code_name = "InternalError"

    def __init__(self, message: str, code: int | None = None,
                 code_name: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        if code_name is not None:
            self.code_name = code_name

    def to_doc(self, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        doc: dict[str, Any] = {
            "ok": 0.0,
            "errmsg": self.message,
            "code": self.code,
            "codeName": self.code_name,
        }
        if extra:
            doc.update(extra)
        return doc


class CommandError(MongoError):
    """命令级错误（参数不合法等）。"""

    code = 2
    code_name = "BadValue"


class FailedToParse(MongoError):
    code = 9
    code_name = "FailedToParse"


class QueryError(MongoError):
    """过滤条件写错。"""

    code = 2
    code_name = "BadValue"


class UpdateError(MongoError):
    """更新文档写错。"""

    code = 9
    code_name = "FailedToParse"


class ImmutableField(UpdateError):
    """``_id`` 等不可变字段被修改（MongoDB 用 66）。"""

    code = 66
    code_name = "ImmutableField"


class WriteError(MongoError):
    """写失败；由引擎收集进 writeErrors 数组。"""

    code = 2
    code_name = "BadValue"


class DuplicateKeyError(WriteError):
    code = 11000
    code_name = "DuplicateKey"


class InvalidIdField(WriteError):
    """``_id`` 类型非法（例如数组）；真实 MongoDB 7.0 报 53。"""

    code = 53
    code_name = "InvalidIdField"


class NamespaceNotFound(MongoError):
    code = 26
    code_name = "NamespaceNotFound"


class NamespaceExists(MongoError):
    code = 48
    code_name = "NamespaceExists"


class CursorNotFound(MongoError):
    code = 43
    code_name = "CursorNotFound"


class IndexConflict(MongoError):
    code = 85
    code_name = "IndexOptionsConflict"


class Unsupported(MongoError):
    """明确不支持的能力：报错，而不是静默降级。"""

    code = 303
    code_name = "UnsupportedOperation"


def error_doc(exc: MongoError) -> dict[str, Any]:
    return exc.to_doc()
