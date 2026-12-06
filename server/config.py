"""``config.jsonc``：多项目配置（JSONC：注释 + 尾逗号）。

结构::

    {
      // 进程级
      "server": { "bind": "127.0.0.1", "log": "serve.log", "verbose": false },
      "ui": { "enabled": true, "port": 8080 },
      "activeProject": "default",
      "projects": [
        {
          "id": "default",
          "name": "默认项目",
          "data": "data",
          "services": {
            "redis": { "enabled": true, "port": 6379, "dbs": 16 },
            ...
          }
        }
      ]
    }

每个项目一套独立端口 + 独立数据目录；UI 控制台是进程级（一个端口），
切换项目只切控制台读写的数据目录，不会停掉其它项目已启动的端口。

读取兼容旧 ``app.ini``：``load()`` 在找不到 ``config.jsonc`` 而存在 ``app.ini`` 时
自动迁移，把 ``app.ini`` 改名为 ``app.ini.bak``。显式传 ``--config x.ini`` 时只做
一次性兼容读取，设置页不会写回 INI。

写回是**规范化重写**（pretty JSON + 文件头说明）：JSONC 注释只服务于手写阅读，
设置页保存一次后注释会丢失。写文件用临时文件 + ``os.replace`` 原子覆盖。
"""
from __future__ import annotations

import configparser
import json
import os
import re
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from .paths import app_root

#: 可写项目根目录（exe 模式下是 exe 所在目录）
ROOT = app_root()

#: 默认配置路径
DEFAULT_CONFIG = ROOT / "config.jsonc"
#: 旧配置路径（自动迁移源）
LEGACY_INI = ROOT / "app.ini"

#: 每个中间件节认识的键（``enabled`` / ``port`` 之外）
SECTIONS = {
    "redis": ("requirepass", "dbs"),
    "mongo": ("auth",),
    "es": (),
    "neo4j": ("auth",),
    "pgwire": ("auth", "database"),
    "mysql57": ("auth", "version", "database", "auth_plugin"),
    "mysql80": ("auth", "version", "database", "auth_plugin"),
    "vector": (),
    "s3": ("access_key", "secret_key", "region", "anonymous"),
    "kafka": ("auto_create_topics", "default_partitions", "retention_ms"),
    "mqtt": ("auth",),
    "nacos": ("heartbeat_interval", "heartbeat_timeout",
              "ip_delete_timeout", "listener_min_timeout"),
    "ui": (),
}

#: 项目内可启动的中间件（UI 控制台是进程级，不属于项目）
PROJECT_SERVICES = ("redis", "mongo", "es", "neo4j", "pgwire", "mysql57",
                    "mysql80", "vector", "s3", "kafka", "mqtt", "nacos")

#: 节里没写 ``port`` 时的默认端口
DEFAULT_PORTS = {"redis": 6379, "mongo": 27017, "es": 9200, "neo4j": 7687,
                 "pgwire": 5432, "mysql57": 3307, "mysql80": 3306,
                 "vector": 6333, "s3": 9000, "kafka": 9092, "mqtt": 1883,
                 "nacos": 8848, "ui": 8080}

#: 各中间件的选项默认值（也是类型模板）
SERVICE_DEFAULTS = {
    "redis": {"requirepass": None, "dbs": 16},
    "mongo": {"auth": None},
    "es": {},
    "neo4j": {"auth": None},
    "pgwire": {"auth": None, "database": "postgres"},
    "mysql57": {"auth": None, "version": "5.7", "database": "sqliteany",
                "auth_plugin": None},
    "mysql80": {"auth": None, "version": "8.0", "database": "sqliteany",
                "auth_plugin": None},
    "vector": {},
    "s3": {"access_key": "sqliteany", "secret_key": "sqliteany-secret",
           "region": "us-east-1", "anonymous": False},
    "kafka": {"auto_create_topics": True, "default_partitions": 1,
              "retention_ms": 604_800_000},
    "mqtt": {"auth": None},
    "nacos": {"heartbeat_interval": 5000, "heartbeat_timeout": 15000,
              "ip_delete_timeout": 30000, "listener_min_timeout": 10},
}

#: 需要按布尔/整数/浮点解析的键
_BOOL_KEYS = {"anonymous", "auto_create_topics"}
_INT_KEYS = {"dbs", "default_partitions", "retention_ms",
             "heartbeat_interval", "heartbeat_timeout", "ip_delete_timeout"}
_FLOAT_KEYS = {"listener_min_timeout"}

_HEADER = (
    "// SQLiteAnything 配置（JSONC：支持 //、/* */ 注释与尾逗号）\n"
    "// 本文件由 Web 设置页维护；设置页保存时会规范化重写，手写注释会丢失。\n"
)


class ConfigError(Exception):
    """配置读写错误：消息可直接展示给用户。"""


@dataclass
class ServiceConfig:
    """一个项目里的一个中间件。"""

    name: str
    enabled: bool = False
    port: int = 0
    #: 端口/开关之外的选项（未知键也保留，保存时写回）
    options: dict = field(default_factory=dict)
    #: 配置里是否显式写了这个服务；「全部启动」只启动显式配置过的
    explicit: bool = False

    def option(self, key, default=None):
        return self.options.get(key, default)


@dataclass
class ProjectConfig:
    """一个项目：独立数据目录 + 一组端口。"""

    id: str
    name: str
    #: 绝对路径（加载时已解析）
    data: str
    services: dict[str, ServiceConfig] = field(default_factory=dict)
    #: 配置文件里本项目上的未知字段，保存时原样保留
    extra: dict = field(default_factory=dict)

    def service(self, name: str) -> ServiceConfig | None:
        return self.services.get(name)


@dataclass
class Config:
    """``config.jsonc`` 的解析结果。"""

    path: Path | None = None
    bind: str = "127.0.0.1"
    log: str = "serve.log"
    verbose: bool = False
    ui_enabled: bool = True
    ui_port: int = DEFAULT_PORTS["ui"]
    active_project: str = "default"
    projects: list[ProjectConfig] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    #: 是否来自旧 ``app.ini`` 兼容读取（只读，设置页不能写回）
    legacy: bool = False
    #: 原始 JSON 对象，保存时保留未知顶层字段
    raw: dict = field(default_factory=dict)

    # ------------------------------------------------------------ 查询

    def project(self, project_id: str | None = None) -> ProjectConfig:
        if project_id is None:
            project_id = self.active_project
        for project in self.projects:
            if project.id == project_id:
                return project
        if not self.projects:
            raise ConfigError("配置里没有任何项目")
        return self.projects[0]

    def find_project(self, project_id: str) -> ProjectConfig | None:
        for project in self.projects:
            if project.id == project_id:
                return project
        return None

    def service(self, name: str, project_id: str | None = None) -> ServiceConfig | None:
        return self.project(project_id).service(name)


def _as_bool(value, default: bool) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on", "是"):
        return True
    if text in ("0", "false", "no", "off", "否", ""):
        return False
    return default


def _as_int(value, default: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _as_float(value, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _as_text(value) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _coerce_option(name: str, key: str, value):
    """按默认值的类型把 JSONC/INI 里的值转成中间件认识的形式。"""
    if key in _BOOL_KEYS or isinstance(SERVICE_DEFAULTS[name].get(key), bool):
        return _as_bool(value, bool(SERVICE_DEFAULTS[name].get(key)))
    if key in _INT_KEYS or isinstance(SERVICE_DEFAULTS[name].get(key), int):
        return _as_int(value, int(SERVICE_DEFAULTS[name].get(key) or 0))
    if key in _FLOAT_KEYS or isinstance(SERVICE_DEFAULTS[name].get(key), float):
        return _as_float(value, float(SERVICE_DEFAULTS[name].get(key) or 0.0))
    return _as_text(value)


def _validate_port(value, default: int, where: str, warnings: list[str]) -> int:
    port = _as_int(value, default)
    if not 1 <= port <= 65535:
        warnings.append(f"{where} 的端口 {value!r} 不合法，按 {default} 处理")
        return default
    return port


def _default_service(name: str, enabled: bool = False,
                     explicit: bool = False) -> ServiceConfig:
    return ServiceConfig(name=name, enabled=enabled, port=DEFAULT_PORTS[name],
                          options={key: default for key, default in
                                   SERVICE_DEFAULTS.get(name, {}).items()},
                          explicit=explicit)


def default_config() -> Config:
    """没有配置文件时的一套默认值：一个默认项目，十个中间件全开。"""
    project = ProjectConfig(
        id="default", name="默认项目", data=str(ROOT / "data"),
        services={name: _default_service(name, True, True)
                  for name in PROJECT_SERVICES})
    return Config(projects=[project], active_project="default")


def _strip_jsonc(text: str) -> str:
    """去掉 JSONC 的 ``//`` / ``/* */`` 注释（字符串内部不动），再交给 json。"""
    out: list[str] = []
    index = 0
    length = len(text)
    in_string = False
    escaped = False
    while index < length:
        char = text[index]
        if in_string:
            out.append(char)
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
            index += 1
            continue
        if char == '"':
            in_string = True
            out.append(char)
            index += 1
            continue
        if char == "/" and index + 1 < length and text[index + 1] == "/":
            while index < length and text[index] not in "\r\n":
                index += 1
            continue
        if char == "/" and index + 1 < length and text[index + 1] == "*":
            index += 2
            while index + 1 < length and not (text[index] == "*" and text[index + 1] == "/"):
                index += 1
            index += 2
            continue
        out.append(char)
        index += 1
    return _strip_trailing_commas("".join(out))


def _strip_trailing_commas(text: str) -> str:
    """去掉 ``,]`` / ``}`` 前多余的逗号（字符串内部的逗号不动）。"""
    out: list[str] = []
    index = 0
    length = len(text)
    in_string = False
    escaped = False
    while index < length:
        char = text[index]
        if in_string:
            out.append(char)
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
            index += 1
            continue
        if char == '"':
            in_string = True
            out.append(char)
            index += 1
            continue
        if char == ",":
            look = index + 1
            while look < length and text[look] in " \t\r\n":
                look += 1
            if look < length and text[look] in "}]":
                index += 1
                continue
        out.append(char)
        index += 1
    return "".join(out)


def loads_jsonc(text: str):
    """解析 JSONC 文本；非法时抛 ``ValueError``。"""
    return json.loads(_strip_jsonc(text))


def _resolve_data(value: str, base: Path) -> str:
    path = Path(os.path.expandvars(str(value))).expanduser()
    if not path.is_absolute():
        path = base / path
    return str(path.resolve())


def _data_for_config(value: str, base: Path) -> str:
    """保存时：配置目录下的路径写成相对路径，其余保留绝对路径。"""
    try:
        relative = os.path.relpath(value, base)
    except ValueError:  # Windows 跨盘符
        return value
    if relative == os.pardir or relative.startswith(os.pardir + os.sep):
        return value
    return relative.replace(os.sep, "/")


def _slug(text: str) -> str:
    value = re.sub(r"[^0-9A-Za-z_\-]+", "-", str(text or "")).strip("-").lower()
    return value or "project"


# ---------------------------------------------------------------- 读取 JSONC


def _from_dict(data: dict, path: Path) -> Config:
    cfg = Config(path=path, raw=dict(data))
    if not isinstance(data, dict):
        raise ConfigError("配置顶层必须是 JSON 对象")

    server = data.get("server") or {}
    if not isinstance(server, dict):
        cfg.warnings.append("server 必须是对象，已按默认值处理")
        server = {}
    cfg.bind = str(server.get("bind") or "127.0.0.1")
    raw_log = server.get("log", "serve.log")
    cfg.log = "" if raw_log is None else str(raw_log)
    cfg.verbose = _as_bool(server.get("verbose", False), False)

    ui = data.get("ui") or {}
    if not isinstance(ui, dict):
        cfg.warnings.append("ui 必须是对象，已按默认值处理")
        ui = {}
    cfg.ui_enabled = _as_bool(ui.get("enabled", True), True)
    cfg.ui_port = _validate_port(ui.get("port"), DEFAULT_PORTS["ui"],
                                 "ui.port", cfg.warnings)

    projects = data.get("projects")
    if projects is None:
        projects = []
    if not isinstance(projects, list):
        raise ConfigError("projects 必须是数组")
    seen: set[str] = set()
    for index, item in enumerate(projects):
        if not isinstance(item, dict):
            cfg.warnings.append(f"projects[{index}] 不是对象，已忽略")
            continue
        name = str(item.get("name") or f"项目 {index + 1}")
        project_name = name
        project_id = str(item.get("id") or _slug(name))
        if project_id in seen:
            suffix = 2
            while f"{project_id}-{suffix}" in seen:
                suffix += 1
            cfg.warnings.append(
                f"项目 id {project_id!r} 重复，已改为 {project_id}-{suffix}")
            project_id = f"{project_id}-{suffix}"
        seen.add(project_id)
        data_dir = item.get("data") or f"data/{project_id}"
        services_raw = item.get("services") or {}
        if not isinstance(services_raw, dict):
            cfg.warnings.append(f"项目 {project_id} 的 services 不是对象，已按空处理")
            services_raw = {}
        services: dict[str, ServiceConfig] = {}
        for name in PROJECT_SERVICES:
            raw_service = services_raw.get(name)
            if raw_service is None:
                services[name] = _default_service(name, False)
                continue
            if not isinstance(raw_service, dict):
                cfg.warnings.append(f"项目 {project_id} 的 {name} 不是对象，已忽略")
                services[name] = _default_service(name, False)
                continue
            warnings = cfg.warnings
            enabled = _as_bool(raw_service.get("enabled", False), False)
            port = _validate_port(raw_service.get("port"), DEFAULT_PORTS[name],
                                  f"{project_id}.{name}.port", warnings)
            options = {key: value for key, value in raw_service.items()
                       if key not in ("enabled", "port")}
            for key in list(options):
                if key in SECTIONS[name]:
                    options[key] = _coerce_option(name, key, options[key])
                else:
                    warnings.append(
                        f"配置 {project_id}.{name}.{key} 不是已知选项，已保留但不会生效")
            services[name] = ServiceConfig(name=name, enabled=enabled,
                                           port=port, options=options,
                                           explicit=True)
        for unknown in services_raw:
            if unknown not in PROJECT_SERVICES:
                cfg.warnings.append(f"项目 {project_id} 有不认识的中间件 {unknown}，已忽略")
        project = ProjectConfig(
            id=project_id, name=project_name,
            data=_resolve_data(str(data_dir), path.parent),
            services=services,
            extra={key: value for key, value in item.items()
                   if key not in ("id", "name", "data", "services")})
        cfg.projects.append(project)
    if not cfg.projects:
        cfg.projects.append(ProjectConfig(
            id="default", name="默认项目", data=str(ROOT / "data"),
            services={name: _default_service(name, True) for name in PROJECT_SERVICES}))
        cfg.warnings.append("配置里没有项目，已补一个默认项目")

    active = data.get("activeProject") or data.get("defaultProject")
    cfg.active_project = str(active) if active else cfg.projects[0].id
    if not any(project.id == cfg.active_project for project in cfg.projects):
        cfg.warnings.append(f"activeProject {cfg.active_project!r} 不存在，改用第一个项目")
        cfg.active_project = cfg.projects[0].id
    return cfg


def _load_json(path: Path) -> Config:
    try:
        text = path.read_text(encoding="utf-8-sig")
    except OSError as exc:
        raise ConfigError(f"读取配置文件失败：{exc}") from None
    try:
        data = loads_jsonc(text)
    except ValueError as exc:
        raise ConfigError(f"{path} 不是合法 JSONC：{exc}") from None
    if not isinstance(data, dict):
        raise ConfigError(f"{path} 顶层必须是 JSON 对象")
    return _from_dict(data, path)


# ---------------------------------------------------------------- 读取旧 app.ini


def _ini_bool(value: str, default: bool) -> bool:
    text = value.strip().lower()
    if text in ("1", "true", "yes", "on", "是"):
        return True
    if text in ("0", "false", "no", "off", "否", ""):
        return False
    return default


def _load_ini(path: Path) -> Config:
    """兼容读取旧 ``app.ini``；只读，不写回。"""
    cfg = Config(path=path, legacy=True)
    parser = configparser.ConfigParser(interpolation=None)
    try:
        with path.open(encoding="utf-8-sig") as fh:
            parser.read_file(fh)
    except (OSError, configparser.Error) as exc:
        raise ConfigError(f"读取旧配置 {path} 失败：{exc}") from None

    base = path.parent
    data_value = "data"
    if parser.has_section("server"):
        for key, raw in parser.items("server"):
            value = raw.strip()
            if key == "bind":
                cfg.bind = value or "127.0.0.1"
            elif key == "data":
                data_value = value
            elif key == "log":
                cfg.log = value
            elif key == "verbose":
                cfg.verbose = _ini_bool(value, False)
            else:
                cfg.warnings.append(f"app.ini [server] 有不认识的键 {key}，已忽略")
    data_dir = _resolve_data(str(data_value or "data"), base)

    ui_port = DEFAULT_PORTS["ui"]
    if parser.has_section("ui"):
        raw_port = parser.get("ui", "port", fallback="")
        ui_port = _validate_port(raw_port, DEFAULT_PORTS["ui"], "app.ini [ui] port",
                                 cfg.warnings)
        ui_enabled = _ini_bool(parser.get("ui", "enabled", fallback="true"), True)
    else:
        ui_enabled = False
    cfg.ui_port = ui_port
    cfg.ui_enabled = ui_enabled

    services: dict[str, ServiceConfig] = {}
    for name in PROJECT_SERVICES:
        if not parser.has_section(name):
            services[name] = _default_service(name, False)
            continue
        section = parser[name]
        enabled = _ini_bool(section.get("enabled", "true"), True)
        port = _validate_port(section.get("port"), DEFAULT_PORTS[name],
                              f"app.ini [{name}] port", cfg.warnings)
        options: dict = {}
        for key in SECTIONS[name]:
            if key not in section:
                continue
            raw = section.get(key, "")
            options[key] = _coerce_option(name, key, raw)
        for key in section:
            if key not in SECTIONS[name] and key not in ("enabled", "port"):
                cfg.warnings.append(f"app.ini [{name}] 有不认识的键 {key}，已忽略")
        services[name] = ServiceConfig(name=name, enabled=enabled, port=port,
                                       options=options, explicit=True)
    for name in parser.sections():
        if name not in ("server", "ui") and name not in SECTIONS:
            cfg.warnings.append(
                f"app.ini 有不认识的节 [{name}]，已忽略（可用: server、ui、"
                f"{'、'.join(PROJECT_SERVICES)}）")
    cfg.projects = [ProjectConfig(id="default", name="默认项目",
                                  data=data_dir, services=services)]
    cfg.active_project = "default"
    return cfg


# ---------------------------------------------------------------- 写入


def _to_dict(cfg: Config) -> dict:
    data = dict(cfg.raw) if isinstance(cfg.raw, dict) else {}
    data["version"] = data.get("version", 1)
    server = data.get("server") if isinstance(data.get("server"), dict) else {}
    server = {**server, "bind": cfg.bind, "log": cfg.log, "verbose": cfg.verbose}
    data["server"] = server
    ui = data.get("ui") if isinstance(data.get("ui"), dict) else {}
    data["ui"] = {**ui, "enabled": cfg.ui_enabled, "port": cfg.ui_port}
    data["activeProject"] = cfg.active_project
    base = (cfg.path.parent if cfg.path else ROOT)
    projects = []
    for project in cfg.projects:
        item = dict(project.extra)
        item.update({
            "id": project.id,
            "name": project.name,
            "data": _data_for_config(project.data, base),
            "services": {},
        })
        for name in PROJECT_SERVICES:
            service = project.service(name)
            if service is None or not service.explicit:
                continue
            options = {key: value for key, value in service.options.items()
                       if key not in ("enabled", "port")}
            item["services"][name] = {
                "enabled": bool(service.enabled),
                "port": int(service.port),
                **options,
            }
        projects.append(item)
    data["projects"] = projects
    return data


def save(cfg: Config, path: str | os.PathLike | None = None) -> Path:
    """规范化写回 JSONC（原子覆盖），返回写入路径。"""
    if cfg.legacy:
        raise ConfigError(
            "当前使用旧 app.ini 兼容模式，不能写回；请改用 config.jsonc")
    target = Path(path).expanduser() if path is not None else cfg.path
    if target is None:
        target = DEFAULT_CONFIG
    target = target.resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    data = _to_dict(cfg)
    body = _HEADER + json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    handle, temp_name = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent))
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(body)
        os.replace(temp_name, target)
    except BaseException:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise
    cfg.path = target
    cfg.raw = data
    return target


# ---------------------------------------------------------------- 读入口


def _backup_path(path: Path) -> Path:
    candidate = path.with_name(path.name + ".bak")
    if not candidate.exists():
        return candidate
    index = 1
    while True:
        candidate = path.with_name(f"{path.name}.bak.{index}")
        if not candidate.exists():
            return candidate
        index += 1


def load(path: str | os.PathLike | None = None) -> Config:
    """读配置：默认 ``config.jsonc``；缺失时自动迁移 ``app.ini``。

    显式传 ``.ini`` 时按旧格式只读兼容；显式传不存在的 ``.jsonc`` 时返回一套
    默认配置（不落盘，等设置页第一次保存时创建）。
    """
    auto = path is None
    if auto:
        target = DEFAULT_CONFIG
        if not target.exists() and LEGACY_INI.exists():
            try:
                legacy = _load_ini(LEGACY_INI)
                legacy.legacy = False
                save(legacy, target)
                os.replace(LEGACY_INI, _backup_path(LEGACY_INI))
                loaded = _load_json(target)
                loaded.warnings.insert(
                    0, f"已把 app.ini 迁移为 {target.name}，旧文件备份为 app.ini.bak")
                return loaded
            except (ConfigError, OSError) as exc:
                legacy = _load_ini(LEGACY_INI)
                legacy.warnings.insert(0, f"迁移 app.ini 失败（{exc}），先按旧配置只读运行")
                return legacy
        if not target.exists():
            cfg = default_config()
            cfg.path = target
            try:
                save(cfg)
            except OSError as exc:
                cfg.warnings.append(f"创建默认配置 {target} 失败：{exc}")
            return cfg
        return _load_json(target)

    target = Path(path).expanduser().resolve()
    if not target.exists():
        cfg = default_config()
        cfg.path = target
        if target.suffix.lower() in (".ini", ".cfg"):
            cfg.legacy = True
        cfg.warnings.append(f"配置文件 {target} 不存在，使用默认配置（保存后创建）")
        return cfg
    if target.suffix.lower() in (".ini", ".cfg"):
        return _load_ini(target)
    return _load_json(target)


# ---------------------------------------------------------------- 中间件参数


def middleware_config(cfg: Config, project: ProjectConfig, name: str,
                      port: int | None = None) -> dict:
    """把一个项目的某个服务翻译成中间件构造函数要的 config 字典。"""
    service = project.service(name)
    if service is None:
        raise ConfigError(f"项目 {project.id} 没有 {name} 配置")
    options = {
        "data_dir": project.data,
        "port": int(service.port if port is None else port),
        "bind": cfg.bind,
        "verbose": bool(cfg.verbose),
    }
    defaults = SERVICE_DEFAULTS.get(name, {})
    for key, default in defaults.items():
        options[key] = service.options.get(key, default)
    if name == "mongo":
        options["mongoauth"] = options.pop("auth", None)
    elif name == "neo4j":
        options["neo4jauth"] = options.pop("auth", None)
    elif name == "s3":
        options["allow_anonymous"] = bool(options.pop("anonymous", False))
    return options
