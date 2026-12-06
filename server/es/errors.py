"""Elasticsearch 兼容层错误：统一成 ES 的错误体结构。

ES 的错误体长这样（elasticsearch-py 会读 ``error.type`` 生成异常消息）::

    {
      "error": {
        "root_cause": [{"type": "index_not_found_exception",
                        "reason": "no such index [notes]", "index": "notes"}],
        "type": "index_not_found_exception",
        "reason": "no such index [notes]",
        "index": "notes"
      },
      "status": 404
    }
"""
from __future__ import annotations


class EsError(Exception):
    """所有 ES 语义错误的基类：带 HTTP 状态码与 ES 错误类型。"""

    status = 500
    type = "internal_error"

    def __init__(self, reason: str, *, type: str | None = None,
                 status: int | None = None, **extra) -> None:
        super().__init__(reason)
        self.reason = reason
        if type is not None:
            self.type = type
        if status is not None:
            self.status = status
        self.extra = extra

    def error_object(self) -> dict:
        obj = {"type": self.type, "reason": self.reason}
        obj.update(self.extra)
        return obj

    def body(self) -> dict:
        obj = self.error_object()
        return {"error": {"root_cause": [dict(obj)], **obj}, "status": self.status}

    def response_headers(self) -> dict:
        return {}


class BadRequest(EsError):
    """400：请求体/参数不合法。"""

    status = 400
    type = "parsing_exception"


class QueryError(BadRequest):
    """400：查询 DSL 不认识或无法执行。"""


class IllegalArgument(BadRequest):
    """400：参数值不合法（ES 的 ``illegal_argument_exception``）。"""

    type = "illegal_argument_exception"


class Unsupported(IllegalArgument):
    """400：明确不支持的功能（报错而不是假装）。"""


class IndexNotFound(EsError):
    """404：索引不存在。"""

    status = 404
    type = "index_not_found_exception"

    def __init__(self, index: str) -> None:
        super().__init__(f"no such index [{index}]", index=index,
                         **{"resource.type": "index_or_alias", "resource.id": index})


class DocumentMissing(EsError):
    """404：文档不存在。"""

    status = 404
    type = "document_missing_exception"

    def __init__(self, index: str, doc_id: str) -> None:
        super().__init__(f"[{doc_id}]: document missing", index=index, _id=doc_id)


class ResourceAlreadyExists(EsError):
    """400：索引已存在。"""

    status = 400
    type = "resource_already_exists_exception"

    def __init__(self, index: str, uuid: str = "") -> None:
        super().__init__(f"index [{index}/{uuid}] already exists", index=index)


class VersionConflict(EsError):
    """409：版本冲突。"""

    status = 409
    type = "version_conflict_engine_exception"


class MethodNotAllowed(EsError):
    """405：路径存在但方法不支持。"""

    status = 405
    type = "method_not_allowed_exception"


class InternalError(EsError):
    """500：兜底。"""

    status = 500
    type = "exception"


def error_body(type: str, reason: str, *, status: int = 400, **extra) -> dict:
    """构造一个完整的 ES 错误响应体（不抛异常时用）。"""
    obj = {"type": type, "reason": reason}
    obj.update(extra)
    return {"error": {"root_cause": [dict(obj)], **obj}, "status": status}
