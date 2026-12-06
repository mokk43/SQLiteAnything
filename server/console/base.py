"""控制台 API 的公共响应/异常/JSON 读取工具（避免 api ↔ 子模块循环导入）。"""
from __future__ import annotations

import json

from ..s3.http import HttpResponse, Request

_JSON = "application/json; charset=utf-8"


class ApiError(Exception):
    """控制台 API 的业务错误：HTTP 状态 + 错误码 + 中文消息。

    ``details`` 会并进响应的 ``error`` 对象，方便前端区分具体场景
    （例如服务未启动时带上 ``service`` / ``label`` / ``port``）。
    """

    def __init__(self, message: str, *, status: int = 400,
                 code: str = "BadRequest", details: dict | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.status = int(status)
        self.code = code
        self.details = dict(details or {})


def ok(data=None) -> HttpResponse:
    return HttpResponse(
        status=200,
        body=json.dumps({"ok": True, "data": data}, ensure_ascii=False).encode("utf-8"),
        content_type=_JSON,
        headers={"Cache-Control": "no-store"})


def fail(message: str, *, status: int = 400,
         code: str = "BadRequest", details: dict | None = None) -> HttpResponse:
    error = {"code": code, "message": message}
    for key, value in (details or {}).items():
        if value is not None:
            error[key] = value
    return HttpResponse(
        status=status,
        body=json.dumps({
            "ok": False,
            "error": error,
        }, ensure_ascii=False).encode("utf-8"),
        content_type=_JSON,
        headers={"Cache-Control": "no-store"})


def read_json(request: Request) -> dict:
    """读 JSON 请求体；空 body 当 ``{}``，非法 JSON 抛 :class:`ApiError`。"""
    if not request.body:
        return {}
    try:
        value = json.loads(request.body.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise ApiError(f"请求体不是合法 JSON：{exc}") from None
    if not isinstance(value, dict):
        raise ApiError("请求体必须是 JSON 对象")
    return value


def query(request: Request, name: str, default: str = "") -> str:
    value = request.query_one(name)
    return default if value is None else value


def query_int(request: Request, name: str, default: int) -> int:
    value = request.query_one(name)
    if value is None or value == "":
        return default
    try:
        return int(value)
    except ValueError:
        raise ApiError(f"{name} 必须是整数") from None
