"""运行期的服务管理器：多项目、按需启停、改端口并写回 ``config.jsonc``。

一个 ``serve`` 进程可以同时跑多个项目，每个项目一套独立端口 + 独立数据目录；
控制台（UI）是进程级的一个端口，切换项目只切它读写的数据目录，不影响其它项目
已启动的端口。

- :meth:`Supervisor.start` / :meth:`stop` / :meth:`restart`：加载/卸载某个项目的中间件；
- :meth:`Supervisor.set_port`：改端口，运行中的就地重启（失败回滚旧端口）；
- :meth:`Supervisor.set_enabled`：控制是否随 ``serve`` 自启动；
- :meth:`Supervisor.create_project` / :meth:`delete_project` / :meth:`activate_project`：
  项目管理；
- :meth:`Supervisor.snapshot`：给 ``/api/services`` 与 ``/api/projects`` 的完整状态。

所有写操作走同一把锁，配置写回 :mod:`server.config` 的规范化 JSONC（原子覆盖）。
"""
from __future__ import annotations

import os
import threading
import time
from pathlib import Path

from . import load_middleware
from .config import (
    DEFAULT_CONFIG, DEFAULT_PORTS, PROJECT_SERVICES, Config, ConfigError,
    ProjectConfig, ServiceConfig, middleware_config, save,
)
from .daemon import Server, probe
from .log import log
from .paths import app_root

#: 项目根目录（exe 模式下是 exe 所在目录）
ROOT = Path(app_root())

#: 中间件 → 默认数据文件名（控制台概要、设置页共用）
DATA_FILES = {
    "redis": "redis.db",
    "mongo": "mongodb.db",
    "es": "es.db",
    "neo4j": "neo4j.db",
    "pgwire": "pgwire.db",
    "mysql57": "mysql57.db",
    "mysql80": "mysql80.db",
    "vector": "vector.db",
    "s3": "s3.db",
    "kafka": "kafka.db",
    "mqtt": "mqtt.db",
    "nacos": "nacos.db",
}

#: 已提供 Web 控制台的中间件
CONSOLE_NAMES = set(PROJECT_SERVICES)

#: 设置页的服务展示顺序与文案（不含进程级的 Web 控制台）
SERVICE_SPECS: tuple[dict, ...] = (
    {"name": "redis", "label": "Redis", "kind": "缓存",
     "summary": "键值缓存：136 条命令、事务、发布订阅"},
    {"name": "mongo", "label": "MongoDB", "kind": "文档库",
     "summary": "文档数据库：CRUD、聚合、索引、SCRAM 认证"},
    {"name": "es", "label": "Elasticsearch", "kind": "搜索",
     "summary": "全文检索：索引、16 类 query、聚合、bulk"},
    {"name": "neo4j", "label": "Neo4j", "kind": "图库",
     "summary": "图数据库：Cypher 子集、事务、Bolt 5.0"},
    {"name": "pgwire", "label": "PostgreSQL", "kind": "关系库",
     "summary": "PostgreSQL wire：psql / psycopg / JDBC 直连"},
    {"name": "mysql57", "label": "MySQL 5.7", "kind": "关系库",
     "summary": "MySQL 5.7 协议：native 认证、文本查询、预处理语句"},
    {"name": "mysql80", "label": "MySQL 8.0", "kind": "关系库",
     "summary": "MySQL 8.0 协议：caching_sha2、文本查询、预处理语句"},
    {"name": "vector", "label": "Qdrant", "kind": "向量库",
     "summary": "向量检索：集合、点、相似度查询"},
    {"name": "s3", "label": "S3 / MinIO", "kind": "对象存储",
     "summary": "S3 兼容：桶、对象、分片上传、预签名 URL"},
    {"name": "kafka", "label": "Kafka", "kind": "消息队列",
     "summary": "Kafka 协议：生产、消费、消费组、topic 管理"},
    {"name": "mqtt", "label": "MQTT", "kind": "消息总线",
     "summary": "MQTT 3.1.1 broker：会话、订阅、retained 消息"},
    {"name": "nacos", "label": "Nacos", "kind": "注册配置中心",
     "summary": "注册中心 + 配置中心：服务、实例、配置、长轮询"},
)

SPEC_BY_NAME = {spec["name"]: spec for spec in SERVICE_SPECS}

#: 控制台自身的展示信息（不在项目服务表里）
UI_SPEC = {"name": "ui", "label": "Web 控制台", "kind": "管理界面",
           "summary": "当前页面：设置、浏览数据、调用 /api"}


class ServiceError(Exception):
    """设置页可读的业务错误：``status`` 映射成 HTTP 状态码。"""

    def __init__(self, message: str, *, status: int = 400) -> None:
        super().__init__(message)
        self.message = message
        self.status = int(status)


class ProjectRuntime:
    """一个项目在本进程里的运行态。"""

    def __init__(self, spec: ProjectConfig) -> None:
        self.spec = spec
        self.servers: dict[str, Server] = {}
        self.middleware: dict[str, object] = {}
        self.since: dict[str, float] = {}
        self.errors: dict[str, str] = {}

    @property
    def running(self) -> int:
        return len(self.servers)


def _display(path: str | os.PathLike) -> str:
    """日志里展示路径：在项目根下用相对路径，否则保留绝对路径。"""
    raw = os.fspath(path)
    try:
        rel = os.path.relpath(raw, ROOT)
    except ValueError:  # Windows 跨盘符
        return raw
    if rel == os.pardir or rel.startswith(os.pardir + os.sep):
        return raw
    return rel.replace(os.sep, "/")


def _file_size(path: str) -> int:
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def _browser_host(bind: str) -> str:
    """把监听地址换成浏览器能直接打开的主机：``0.0.0.0``/``::`` → 本机回环。

    IPv6 字面量要加方括号，否则拼出来的 ``http://::1:8080/`` 不是合法 URL。
    """
    text = (bind or "").strip()
    if text in ("", "0.0.0.0", "::", "[::]", "*"):
        return "127.0.0.1"
    if ":" in text and not text.startswith("["):
        return f"[{text}]"
    return text


def _validate_port(value) -> int:
    if isinstance(value, bool):
        raise ServiceError("端口必须是 1-65535 的整数")
    try:
        port = int(value)
    except (TypeError, ValueError):
        raise ServiceError("端口必须是 1-65535 的整数") from None
    if not 1 <= port <= 65535:
        raise ServiceError("端口必须是 1-65535 的整数")
    return port


class Supervisor:
    """一个进程里的「项目 → 服务」运行表 + 配置写回。"""

    def __init__(self, config: Config,
                 config_path: str | os.PathLike | None = None) -> None:
        self.config = config
        self.config_path = Path(config_path or config.path or DEFAULT_CONFIG)
        self.bind = config.bind
        self.verbose = config.verbose
        self._lock = threading.RLock()
        self._projects = {project.id: ProjectRuntime(project)
                          for project in config.projects}
        self._active = config.active_project
        if self._active not in self._projects and self._projects:
            self._active = next(iter(self._projects))
        self._ui_server: Server | None = None
        self._ui_middleware = None
        self._ui_since: float | None = None

    # ------------------------------------------------------------ 查询

    @property
    def active_project_id(self) -> str:
        return self._active

    def active_project(self) -> ProjectConfig:
        return self.config.project(self._active)

    def active_data_dir(self) -> str:
        return self.active_project().data

    def _runtime(self, project_id: str | None = None) -> ProjectRuntime:
        pid = project_id or self._active
        runtime = self._projects.get(pid)
        if runtime is None:
            raise ServiceError(f"项目不存在：{pid}", status=404)
        return runtime

    def _service(self, project_id: str, name: str) -> ServiceConfig:
        service = self.config.project(project_id).service(name)
        if service is None:
            raise ServiceError(f"项目 {project_id} 没有 {name} 配置", status=404)
        return service

    def running_ports(self) -> dict[str, int]:
        """当前所有项目真正在监听的 ``{"项目/服务": 端口}``。"""
        with self._lock:
            ports = {}
            for pid, runtime in self._projects.items():
                for name, server in runtime.servers.items():
                    ports[f"{pid}/{name}"] = int(server.port)
            if self._ui_server is not None:
                ports["ui"] = int(self._ui_server.port)
            return ports

    def _all_used_ports(self) -> set[int]:
        used = {server.port for runtime in self._projects.values()
                for server in runtime.servers.values()}
        for project in self.config.projects:
            for service in project.services.values():
                used.add(int(service.port))
        used.add(int(self.config.ui_port))
        return used

    def project_list(self) -> list[dict]:
        with self._lock:
            return [{
                "id": project.id,
                "name": project.name,
                "data": project.data,
                "active": project.id == self._active,
                "running": self._projects[project.id].running,
                "total": len(PROJECT_SERVICES),
            } for project in self.config.projects]

    def _item(self, project: ProjectConfig, spec: dict) -> dict:
        name = spec["name"]
        runtime = self._projects[project.id]
        server = runtime.servers.get(name)
        running = server is not None
        service = project.service(name)
        port = int(server.port) if running else int(
            service.port if service is not None else DEFAULT_PORTS[name])
        path = os.path.join(project.data, DATA_FILES.get(name, f"{name}.db"))
        try:
            size = os.path.getsize(path) if os.path.exists(path) else 0
        except OSError:
            size = 0
        return {
            "name": name,
            "label": spec["label"],
            "kind": spec["kind"],
            "summary": spec["summary"],
            "port": port,
            "running": running,
            "enabled": bool(service.enabled) if service is not None else False,
            "autoStart": bool(service.enabled) if service is not None else False,
            "managed": False,
            "console": name in CONSOLE_NAMES,
            "dataFile": os.path.basename(path),
            "dataSize": size,
            "since": runtime.since.get(name) if running else None,
            "error": runtime.errors.get(name),
        }

    def snapshot(self, project_id: str | None = None,
                 extra: dict | None = None) -> dict:
        """设置页/概览需要的完整快照。"""
        with self._lock:
            project = self.config.project(project_id or self._active)
            runtime = self._projects[project.id]
            items = [self._item(project, spec) for spec in SERVICE_SPECS]
            data = {
                "project": {"id": project.id, "name": project.name,
                            "data": project.data},
                "projects": self.project_list(),
                "services": items,
                "server": {
                    "bind": self.bind,
                    "configBind": self.config.bind,
                    "log": self.config.log,
                    "verbose": self.config.verbose,
                    "configPath": str(self.config_path),
                    "configExists": os.path.exists(self.config_path),
                    "uiEnabled": self.config.ui_enabled,
                    "uiPort": self.config.ui_port,
                    "uiRunning": self._ui_server is not None,
                    "uiPortActual": (self._ui_server.port
                                     if self._ui_server is not None else None),
                    "legacy": self.config.legacy,
                },
                "running": runtime.running,
                "total": len(items),
                "restartRequired": False,
            }
        if extra:
            data.update(extra)
        return data

    def metrics_snapshot(self, project_id: str | None = None) -> dict:
        """性能监控页的原始指标：连接/请求累计、运行时长、数据文件大小。

        只看进程内计数器与文件 stat，不打开各中间件的数据库，避免监控本身
        干扰被监控对象；请求速率由前端根据两次采样之差计算。
        """
        with self._lock:
            project = self.config.project(project_id or self._active)
            runtime = self._projects[project.id]
            services = []
            now = time.time()
            for spec in SERVICE_SPECS:
                name = spec["name"]
                server = runtime.servers.get(name)
                middleware = runtime.middleware.get(name)
                service = project.service(name)
                path = os.path.join(project.data, DATA_FILES.get(name, f"{name}.db"))
                data_size = _file_size(path)
                item = {
                    "name": name,
                    "label": spec["label"],
                    "kind": spec["kind"],
                    "port": int(server.port) if server is not None else int(
                        service.port if service is not None else DEFAULT_PORTS[name]),
                    "running": server is not None,
                    "since": runtime.since.get(name),
                    "uptime": (max(0.0, now - runtime.since[name])
                               if server is not None and name in runtime.since else 0.0),
                    "connections": 0,
                    "accepted": 0,
                    "requests": 0,
                    "dataFile": os.path.basename(path),
                    "dataSize": data_size,
                    "walSize": _file_size(path + "-wal"),
                    "error": runtime.errors.get(name),
                }
                if middleware is not None:
                    connections = getattr(middleware, "connections", None)
                    if connections is None:
                        counter = getattr(middleware, "client_count", None)
                        if callable(counter):
                            try:
                                connections = counter()
                            except Exception:  # noqa: BLE001 - 指标读取失败不拖垮监控
                                connections = 0
                        else:
                            online = getattr(middleware, "online_count", None)
                            connections = online() if callable(online) else 0
                    item["connections"] = int(connections or 0)
                    item["accepted"] = int(
                        getattr(middleware, "accepted", 0)
                        or getattr(middleware, "total_connections", 0) or 0)
                    item["requests"] = int(
                        getattr(middleware, "requests", 0)
                        or getattr(middleware, "total_commands", 0) or 0)
                services.append(item)
            ui = {
                "running": self._ui_server is not None,
                "port": int(self._ui_server.port) if self._ui_server is not None else None,
                "since": self._ui_since,
                "uptime": (max(0.0, now - self._ui_since)
                           if self._ui_since is not None else 0.0),
                "connections": int(getattr(self._ui_middleware, "connections", 0) or 0),
                "accepted": int(getattr(self._ui_middleware, "accepted", 0) or 0),
                "requests": int(getattr(self._ui_middleware, "requests", 0) or 0),
            }
            return {
                "project": {"id": project.id, "name": project.name, "data": project.data},
                "services": services,
                "ui": ui,
                "running": runtime.running,
                "total": len(services),
            }

    # ------------------------------------------------------------ 控制台

    def start_ui(self, port: int | None = None, *, boot: bool = False) -> dict:
        """启动进程级 Web 控制台（控制台自身不能从页面里停止）。"""
        if self._ui_server is not None:
            raise ServiceError("Web 控制台已经在运行", status=409)
        target = _validate_port(port if port is not None else self.config.ui_port)
        try:
            probe(self.bind, target)
        except OSError as exc:
            raise ServiceError(
                f"控制台端口 {target} 不可用（{exc.strerror or exc}）："
                f"换一个端口，或先停掉占用它的进程", status=409) from None
        options = {
            "data_dir": self.active_data_dir(),
            "port": target,
            "bind": self.bind,
            "verbose": self.verbose,
            "supervisor": self,
        }
        middleware = None
        try:
            middleware = load_middleware("ui", options)
            server = Server(middleware, bind=self.bind, port=target)
            middleware.port = server.start()
        except OSError as exc:
            if middleware is not None:
                try:
                    middleware.close()
                except Exception:  # noqa: BLE001
                    pass
            raise ServiceError(
                f"控制台端口 {target} 启动失败：{exc.strerror or exc}",
                status=409) from None
        self._ui_server = server
        self._ui_middleware = middleware
        self._ui_since = time.time()
        # 带 http:// 前缀：Windows Terminal / VS Code 里可以直接 Ctrl+Click 打开
        url = f"http://{_browser_host(self.bind)}:{target}/"
        log("INFO", f"[ui] 已监听 {self.bind}:{target}（项目 {self.active_project_id}）"
                    f"，浏览器打开 {url}")
        return self.snapshot()

    def stop_ui(self) -> None:
        """仅进程退出/测试用：停止控制台本身。"""
        with self._lock:
            server = self._ui_server
            self._ui_server = None
            self._ui_middleware = None
            self._ui_since = None
            if server is not None:
                try:
                    server.shutdown()
                except Exception as exc:  # noqa: BLE001
                    log("ERROR", f"[ui] 停止时出错：{exc}")

    # ------------------------------------------------------------ 服务生命周期

    def start(self, name: str, port=None, *, project: str | None = None,
              persist: bool = False, boot: bool = False) -> dict:
        """启动某个项目的一个中间件；``persist`` 为真时写回配置。"""
        spec = SPEC_BY_NAME.get(name)
        if spec is None:
            raise ServiceError(f"不认识的中间件：{name}", status=404)
        pid = project or self._active
        runtime = self._runtime(pid)
        if persist:
            self._ensure_writable()
        with self._lock:
            if name in runtime.servers:
                raise ServiceError(
                    f"{runtime.spec.name} 的 {spec['label']} 已经在运行", status=409)
            service = self._service(pid, name)
            port = _validate_port(service.port if port is None else port)
            try:
                probe(self.bind, port)
            except OSError as exc:
                message = (f"端口 {port} 不可用（{exc.strerror or exc}）："
                           f"换一个端口，或先停掉占用它的进程")
                runtime.errors[name] = message
                raise ServiceError(message, status=409) from None

            options = middleware_config(self.config, runtime.spec, name, port)
            middleware = None
            try:
                middleware = load_middleware(name, options)
                server = Server(middleware, bind=self.bind, port=port)
                middleware.port = server.start()
            except OSError as exc:
                if middleware is not None:
                    try:
                        middleware.close()
                    except Exception:  # noqa: BLE001
                        pass
                message = f"端口 {port} 启动失败：{exc.strerror or exc}"
                runtime.errors[name] = message
                raise ServiceError(message, status=409) from None
            except Exception as exc:  # noqa: BLE001 - 加载中间件失败
                if middleware is not None:
                    try:
                        middleware.close()
                    except Exception:  # noqa: BLE001
                        pass
                message = f"{spec['label']} 启动失败：{exc}"
                runtime.errors[name] = message
                raise ServiceError(message, status=500) from None

            runtime.servers[name] = server
            runtime.middleware[name] = middleware
            runtime.since[name] = time.time()
            runtime.errors.pop(name, None)
            if persist:
                service.enabled = True
                service.explicit = True
                try:
                    self._save()
                except ServiceError as exc:
                    runtime.errors[name] = exc.message
                    log("ERROR", f"[settings] {exc.message}（{spec['label']} 已在运行）")
            path = getattr(middleware, "path", None)
            detail = f"，数据 {_display(path)}" if path else ""
            log("INFO", f"[{pid}/{name}] 已监听 {self.bind}:{port}{detail}")
            return self.snapshot(pid)

    def stop(self, name: str, *, project: str | None = None,
             persist: bool = False) -> dict:
        """停止某个项目的一个中间件；``persist`` 为真时写回 ``enabled = false``。"""
        spec = SPEC_BY_NAME.get(name)
        if spec is None:
            raise ServiceError(f"不认识的中间件：{name}", status=404)
        pid = project or self._active
        runtime = self._runtime(pid)
        if persist:
            self._ensure_writable()
        with self._lock:
            server = runtime.servers.pop(name, None)
            runtime.middleware.pop(name, None)
            runtime.since.pop(name, None)
            runtime.errors.pop(name, None)
            if server is not None:
                try:
                    server.shutdown()
                except Exception as exc:  # noqa: BLE001
                    log("ERROR", f"[{pid}/{name}] 停止时出错：{exc}")
            if persist:
                service = self._service(pid, name)
                service.enabled = False
                service.explicit = True
                try:
                    self._save()
                except ServiceError as exc:
                    runtime.errors[name] = exc.message
                    log("ERROR", f"[settings] {exc.message}（{spec['label']} 已停止）")
            if server is not None:
                log("INFO", f"[{pid}/{name}] 已停止，端口 {server.port} 已释放")
            return self.snapshot(pid)

    def restart(self, name: str, port=None, *, project: str | None = None) -> dict:
        """就地重启；新端口起不来时回滚旧端口。"""
        pid = project or self._active
        runtime = self._runtime(pid)
        with self._lock:
            server = runtime.servers.get(name)
            old_port = server.port if server is not None else self._service(pid, name).port
            target = _validate_port(port if port is not None else old_port)
            self.stop(name, project=pid)
            try:
                return self.start(name, target, project=pid, persist=True)
            except ServiceError:
                try:
                    self.start(name, old_port, project=pid)
                    log("WARN", f"[{pid}/{name}] 新端口 {target} 启动失败，已回滚到 {old_port}")
                except ServiceError as exc:
                    runtime.errors[name] = exc.message
                    log("ERROR", f"[{pid}/{name}] 回滚到 {old_port} 也失败：{exc.message}")
                raise

    def set_port(self, name: str, port, *, project: str | None = None) -> dict:
        """改端口：运行中的就地重启；失败回滚并保留旧端口。"""
        pid = project or self._active
        service = self._service(pid, name)
        port = _validate_port(port)
        self._ensure_writable()
        with self._lock:
            old_port = service.port
            service.port = port
            service.explicit = True
            runtime = self._runtime(pid)
            if name in runtime.servers:
                try:
                    self.restart(name, port, project=pid)
                except ServiceError:
                    service.port = old_port
                    raise
                return self.snapshot(pid)
            try:
                self._save()
            except ServiceError:
                service.port = old_port
                raise
            return self.snapshot(pid)

    def set_enabled(self, name: str, enabled: bool,
                    *, project: str | None = None) -> dict:
        if not isinstance(enabled, bool):
            raise ServiceError("enabled 必须是布尔值")
        pid = project or self._active
        if enabled:
            return self.start(name, project=pid, persist=True)
        return self.stop(name, project=pid, persist=True)

    def start_all(self, *, project: str | None = None) -> dict:
        """启动当前项目所有未运行的服务；逐个报告失败，不互相阻塞。"""
        pid = project or self._active
        runtime = self._runtime(pid)
        errors: dict[str, str] = {}
        with self._lock:
            for spec in SERVICE_SPECS:
                name = spec["name"]
                if name in runtime.servers:
                    continue
                service = runtime.spec.service(name)
                if service is None or not service.explicit:
                    continue
                try:
                    self.start(name, project=pid, persist=True)
                except ServiceError as exc:
                    errors[name] = exc.message
        return self.snapshot(pid, {"errors": errors} if errors else None)

    def stop_all(self, *, project: str | None = None) -> dict:
        pid = project or self._active
        runtime = self._runtime(pid)
        with self._lock:
            for name in list(runtime.servers):
                self.stop(name, project=pid, persist=True)
        return self.snapshot(pid)

    def shutdown_all(self) -> None:
        """进程退出：停掉所有项目与控制台，不回写配置。"""
        with self._lock:
            for pid, runtime in self._projects.items():
                for name in list(runtime.servers):
                    try:
                        self.stop(name, project=pid)
                    except Exception as exc:  # noqa: BLE001
                        log("ERROR", f"[{pid}/{name}] 退出时停止失败：{exc}")
            self.stop_ui()

    # ------------------------------------------------------------ 全局设置

    def set_server_option(self, key: str, value) -> dict:
        """改 ``server.bind`` / ``server.log`` / ``server.verbose``。"""
        self._ensure_writable()
        if key not in ("bind", "log", "verbose"):
            raise ServiceError(f"不支持修改 server.{key}", status=400)
        if key == "verbose":
            if isinstance(value, bool):
                self.config.verbose = value
            else:
                self.config.verbose = str(value).strip().lower() in (
                    "1", "true", "yes", "on", "是")
            self.verbose = self.config.verbose
        else:
            text = str(value if value is not None else "").strip()
            if key == "bind" and not text:
                raise ServiceError("bind 不能为空")
            if "\n" in text or "\r" in text:
                raise ServiceError(f"{key} 不能包含换行")
            setattr(self.config, key, text)
        self._save()
        log("INFO", f"[settings] 已写入 {self.config_path.name} server.{key}，重启后生效")
        return self.snapshot(extra={"restartRequired": True})

    def set_ui_port(self, port) -> dict:
        self._ensure_writable()
        port = _validate_port(port)
        self.config.ui_port = port
        self._save()
        log("INFO", f"[settings] 控制台端口已保存为 {port}，重启 serve 后生效")
        return self.snapshot(extra={"restartRequired": True})

    # ------------------------------------------------------------ 项目

    def _next_project_id(self, name: str) -> str:
        base = "".join(char if (char.isascii() and char.isalnum()) or char in "-_"
                       else "-" for char in str(name).strip().lower()).strip("-") or "project"
        candidate = base
        index = 2
        while self.config.find_project(candidate) is not None:
            candidate = f"{base}-{index}"
            index += 1
        return candidate

    def _assign_ports(self) -> dict[str, int]:
        used = self._all_used_ports()
        ports: dict[str, int] = {}
        for name in PROJECT_SERVICES:
            port = DEFAULT_PORTS[name]
            while port in used or not self._port_free(port):
                port += 1
            ports[name] = port
            used.add(port)
        return ports

    def _port_free(self, port: int) -> bool:
        try:
            probe(self.bind, port)
            return True
        except OSError:
            return False

    def create_project(self, name: str, data: str | None = None) -> dict:
        """新建项目：默认关闭全部服务，端口自动避开已占用/已配置的端口。"""
        self._ensure_writable()
        name = str(name or "").strip()
        if not name:
            raise ServiceError("项目名不能为空")
        with self._lock:
            project_id = self._next_project_id(name)
            data_value = str(data or "").strip()
            if data_value:
                base = Path(self.config_path).parent
                path = Path(os.path.expandvars(data_value)).expanduser()
                if not path.is_absolute():
                    path = base / path
                data_dir = str(path.resolve())
            else:
                data_dir = str((Path(self.config_path).parent / "data" / project_id).resolve())
            for project in self.config.projects:
                if os.path.normcase(project.data) == os.path.normcase(data_dir):
                    raise ServiceError(f"数据目录已被项目 {project.name} 使用：{data_dir}")
            ports = self._assign_ports()
            services = {}
            from .config import SERVICE_DEFAULTS
            for service_name in PROJECT_SERVICES:
                services[service_name] = ServiceConfig(
                    name=service_name, enabled=False, port=ports[service_name],
                    options={key: default for key, default in
                             SERVICE_DEFAULTS.get(service_name, {}).items()},
                    explicit=True)
            project = ProjectConfig(id=project_id, name=name, data=data_dir,
                                    services=services)
            self.config.projects.append(project)
            self.config.active_project = project_id
            self._active = project_id
            self._projects[project_id] = ProjectRuntime(project)
            self._save()
            log("INFO", f"[projects] 已创建项目 {name}（{project_id}），数据 {data_dir}")
            return self.snapshot(project_id)

    def rename_project(self, project_id: str, name: str) -> dict:
        self._ensure_writable()
        name = str(name or "").strip()
        if not name:
            raise ServiceError("项目名不能为空")
        with self._lock:
            project = self.config.find_project(project_id)
            if project is None:
                raise ServiceError(f"项目不存在：{project_id}", status=404)
            project.name = name
            self._save()
            return self.snapshot(project_id)

    def set_project_data(self, project_id: str, data: str) -> dict:
        self._ensure_writable()
        text = str(data or "").strip()
        if not text:
            raise ServiceError("数据目录不能为空")
        if "\n" in text or "\r" in text:
            raise ServiceError("数据目录不能包含换行")
        with self._lock:
            project = self.config.find_project(project_id)
            if project is None:
                raise ServiceError(f"项目不存在：{project_id}", status=404)
            runtime = self._runtime(project_id)
            if runtime.running:
                raise ServiceError("请先停止该项目下的服务，再修改数据目录", status=409)
            base = Path(self.config_path).parent
            path = Path(os.path.expandvars(text)).expanduser()
            if not path.is_absolute():
                path = base / path
            project.data = str(path.resolve())
            self._save()
            log("INFO", f"[projects] 项目 {project.name} 数据目录改为 {project.data}")
            return self.snapshot(project_id)

    def delete_project(self, project_id: str) -> dict:
        self._ensure_writable()
        with self._lock:
            project = self.config.find_project(project_id)
            if project is None:
                raise ServiceError(f"项目不存在：{project_id}", status=404)
            if self._runtime(project_id).running:
                raise ServiceError("项目下还有服务在运行，先全部停止再删除", status=409)
            if len(self.config.projects) <= 1:
                raise ServiceError("至少保留一个项目")
            self.config.projects = [item for item in self.config.projects
                                    if item.id != project_id]
            self._projects.pop(project_id, None)
            if self._active == project_id:
                self._active = self.config.projects[0].id
                self.config.active_project = self._active
            self._save()
            log("INFO", f"[projects] 已删除项目 {project.name}（{project_id}），"
                        f"数据目录保留：{project.data}")
            return self.snapshot()

    def activate_project(self, project_id: str) -> dict:
        self._ensure_writable()
        with self._lock:
            project = self.config.find_project(project_id)
            if project is None:
                raise ServiceError(f"项目不存在：{project_id}", status=404)
            self._active = project_id
            self.config.active_project = project_id
            self._save()
            return self.snapshot(project_id)

    # ------------------------------------------------------------ 测试/外部挂载

    def attach(self, project_id: str, name: str, middleware, server: Server,
               port: int | None = None) -> None:
        """登记一个已经启动好的服务（测试脚手架用）。"""
        with self._lock:
            runtime = self._runtime(project_id)
            actual = int(port if port is not None else getattr(server, "port", 0))
            server.port = actual
            try:
                middleware.port = actual
            except Exception:  # noqa: BLE001
                pass
            runtime.servers[name] = server
            runtime.middleware[name] = middleware
            runtime.since[name] = time.time()

    # ------------------------------------------------------------ 写回

    def _ensure_writable(self) -> None:
        if self.config.legacy:
            raise ServiceError(
                "当前是旧 app.ini 只读兼容模式，不能保存设置；"
                "请删除 app.ini 让 serve 自动生成 config.jsonc，再重启", status=409)

    def _save(self) -> None:
        self._ensure_writable()
        try:
            save(self.config, self.config_path)
        except ConfigError as exc:
            raise ServiceError(exc.args[0] if exc.args else str(exc), status=500) from None
        except OSError as exc:
            raise ServiceError(f"写入 {self.config_path} 失败：{exc}", status=500) from None
