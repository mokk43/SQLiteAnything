"""Qdrant 兼容层的业务错误：带 HTTP 状态码，由路由层统一转成 JSON 错误体。

Qdrant 的错误体只有一层：::

    {"status": {"error": "..."}, "time": 0.0001}

``status`` 是对象而不是字符串，HTTP 状态码同时给出 4xx/5xx。这里不模仿 Qdrant
内部的 Rust 错误码（客户端只读 ``status.error`` 文本），只保证「客户端能看懂、
日志能定位」。
"""
from __future__ import annotations


class VectorError(Exception):
    """所有向量库语义错误的基类。"""

    status = 500
    code = "internal_error"

    def __init__(self, message: str, *, status: int | None = None,
                 code: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        if status is not None:
            self.status = int(status)
        if code is not None:
            self.code = code


class BadRequest(VectorError):
    """400：请求体、参数或数据形状不合法。"""

    status = 400
    code = "bad_request"


class ValidationError(VectorError):
    """422：请求体结构合法、但字段值没通过 Qdrant 的校验（如 limit=0）。"""

    status = 422
    code = "validation_error"


class Conflict(VectorError):
    """409：资源已存在（Qdrant 1.20 的「重复建 collection」是 409）。"""

    status = 409
    code = "conflict"


class Unsupported(BadRequest):
    """400：Qdrant 有、本实现明确不支持的语义（报错而不是静默降级）。"""

    code = "unsupported"


class InvalidId(BadRequest):
    """400：点 id 既不是非负整数，也不是 UUID 字符串。"""

    code = "invalid_point_id"


class CollectionNotFound(VectorError):
    """404：collection 不存在。"""

    status = 404
    code = "collection_not_found"

    def __init__(self, name: str) -> None:
        super().__init__(f"collection 不存在：{name}")
        self.name = name


class PointNotFound(VectorError):
    """404：点不存在。"""

    status = 404
    code = "point_not_found"


class LimitExceeded(BadRequest):
    """400：超过单 collection 点数上限。"""

    code = "limit_exceeded"


class MethodNotAllowed(VectorError):
    """405：路径存在，但 HTTP 方法不对。"""

    status = 405
    code = "method_not_allowed"


class RouteNotFound(VectorError):
    """404：没有这条 Qdrant 路由。"""

    status = 404
    code = "not_found"

    def __init__(self, message: str) -> None:
        super().__init__(message)
