"""Nacos 兼容层的错误类型。

Nacos 的 HTTP API 错误形态并不统一（有的返回 ``errCode: 500, errMsg: ...``，有的
直接是纯文本，状态码也各不相同）。本模块只负责把「业务错误」带上 HTTP 状态码和
可读消息，具体怎么写响应体由 :mod:`server.nacos.api` 决定。

约定：

- ``status`` 是 HTTP 状态码（Nacos v1 常见 400 / 404 / 500）；
- ``message`` 尽量与真实 Nacos 的文案一致，便于客户端/排错脚本直接比对；
- ``code`` 是 Nacos 风格的业务码（默认 500，部分参数错误用 400）。
"""
from __future__ import annotations


class NacosError(Exception):
    """Nacos 业务错误：HTTP 状态码 + 可读消息（可选业务码）。"""

    def __init__(self, message: str, *, status: int = 400, code: int | None = None) -> None:
        super().__init__(message)
        self.status = int(status)
        self.code = int(code if code is not None else status)
        self.message = message

    def __str__(self) -> str:  # pragma: no cover - 只是方便调试
        return f"{self.status}: {self.message}"


class ConfigNotFound(NacosError):
    """配置不存在（真实 Nacos：404 + ``config data not exist``）。"""

    def __init__(self) -> None:
        super().__init__("config data not exist", status=404, code=404)


class ServiceNotFound(NacosError):
    """服务不存在（真实 Nacos：400 + ``service not found, ...``）。"""

    def __init__(self, namespace: str, group: str, service: str) -> None:
        super().__init__(
            f"service not found, namespace: {namespace or 'public'}, "
            f"serviceName: {group}@@{service}",
            status=400, code=400)


class InstanceNotFound(NacosError):
    """实例不存在（真实 Nacos：404 + ``no ips found for cluster ...``）。"""

    def __init__(self, group: str, service: str, cluster: str = "DEFAULT") -> None:
        super().__init__(
            f"no ips found for cluster {cluster or 'DEFAULT'} in service "
            f"{group}@@{service}",
            status=404, code=404)


class ServiceAlreadyExists(NacosError):
    """显式创建已存在的服务（真实 Nacos：400）。"""

    def __init__(self, group: str, service: str) -> None:
        super().__init__(
            f"specified service {group}@@{service} already exists!",
            status=400, code=400)


class ServiceNotEmpty(NacosError):
    """删除仍有实例的服务（真实 Nacos：400）。"""

    def __init__(self, group: str, service: str) -> None:
        super().__init__(
            f"Service {group}@@{service} is not empty, can't be delete. "
            "Please unregister instance first",
            status=400, code=400)


class NamespaceNotFound(NacosError):
    """命名空间不存在（真实 Nacos：400 左右）。"""

    def __init__(self, namespace: str) -> None:
        super().__init__(f"namespace {namespace} not found", status=400, code=400)
