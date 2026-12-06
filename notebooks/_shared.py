"""SQLiteAnything 练习场共用工具：连接参数、健康检查、可选自启动。

``notebooks/`` 下每本笔记本的第一格都会调用 :func:`require`：
端口已经在监听就什么都不做；没开就按 ``config.jsonc`` 的配置把服务拉起来。

环境变量（都可选，优先级高于 ``config.jsonc``）：

==========================  ==============================================
``SA_HOST``                 服务地址，默认 ``127.0.0.1``
``SA_<中间件>_PORT``        覆盖端口，如 ``SA_REDIS_PORT=6380``
``SA_DATA``                 数据目录，默认项目根下的 ``data/``
``SA_AUTOSTART``            ``0`` = 只提示启动命令、不自动拉起；默认 ``1``
``SA_REDIS_PASSWORD``       Redis 密码
``SA_MONGO_AUTH``           Mongo ``user:pass``
``SA_NEO4J_AUTH``           Neo4j ``user:pass``
``SA_PGWIRE_AUTH``          pgwire ``user:pass``
``SA_MQTT_AUTH``            MQTT ``user:pass``
``SA_S3_ACCESS_KEY``        S3 Access Key
``SA_S3_SECRET_KEY``        S3 Secret Key
``SA_S3_REGION``            S3 区域
==========================  ==============================================

练习场约定：只碰带前缀的命名空间——Redis 用 db 15、Mongo 用库 ``notebook``、
ES 用索引 ``nb-*``、pgwire 用表 ``nb_*``、Qdrant 用 collection ``nb-*``、
S3 用桶 ``nb-playground``、Kafka 用 topic ``nb-*``、MQTT 用 ``nb/`` 主题、
Neo4j 用标签 ``NbDemo``、Nacos 用 ``nb-`` 前缀的
服务/配置/命名空间。每本笔记本最后一格只清自己写进去的东西。
"""
from __future__ import annotations

import atexit
import json
import os
import socket
import sqlite3
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.config import load as load_config  # noqa: E402

_CFG = load_config()
_PROJECT = _CFG.project()


def _service(name: str):
    return _PROJECT.service(name)


#: 可启动的中间件
MIDDLEWARES = ("redis", "mongo", "es", "neo4j", "pgwire", "mysql57",
               "mysql80", "vector", "s3", "kafka", "mqtt", "nacos")

#: 与 ``config.jsonc`` / ``server.config.DEFAULT_PORTS`` 对齐的默认端口
DEFAULT_PORTS = {
    "redis": 6379,
    "mongo": 27017,
    "es": 9200,
    "neo4j": 7687,
    "pgwire": 5432,
    "mysql57": 3307,
    "mysql80": 3306,
    "vector": 6333,
    "s3": 9000,
    "kafka": 9092,
    "mqtt": 1883,
    "nacos": 8848,
}

#: 每本练习笔记本用的命名空间
REDIS_DB = 15
MONGO_DB = "notebook"
ES_INDEX = "nb-docs"
PG_TABLE = "nb_people"
MYSQL_TABLE = "nb_people"
VECTOR_COLLECTION = "nb-docs"
S3_BUCKET = "nb-playground"
KAFKA_TOPIC = "nb-topic"
MQTT_TOPIC = "nb/demo"
NEO4J_LABEL = "NbDemo"

_CLIENT_NAMES = {
    "redis": "redis-py",
    "mongo": "pymongo",
    "es": "elasticsearch-py",
    "neo4j": "neo4j",
    "pgwire": "psycopg",
    "mysql57": "pymysql",
    "mysql80": "pymysql",
    "vector": "qdrant-client",
    "s3": "boto3",
    "kafka": "kafka-python",
    "mqtt": "paho-mqtt",
    "nacos": "urllib (HTTP)",
}

_LAUNCHED: list[subprocess.Popen] = []


def _option(name: str, key: str, default=None):
    service = _service(name)
    if service is None:
        return default
    return service.options.get(key, default)


HOST = os.environ.get("SA_HOST", "127.0.0.1")


def _env(*names: str) -> str | None:
    for name in names:
        value = os.environ.get(name)
        if value:
            return value
    return None


def port(name: str) -> int:
    """端口：``SA_<名字>_PORT`` > config.jsonc > 内置默认。"""
    if name not in DEFAULT_PORTS:
        raise KeyError(f"未知中间件：{name}，可选 {', '.join(DEFAULT_PORTS)}")
    raw = _env(f"SA_{name.upper()}_PORT")
    if raw:
        return int(raw)
    service = _service(name)
    return int(service.port) if service is not None else DEFAULT_PORTS[name]


def endpoint(name: str) -> tuple[str, int]:
    return HOST, port(name)


def url(name: str) -> str:
    return f"http://{HOST}:{port(name)}"


#: 认证信息（``user:pass`` 或密码）；没配就是 ``None``
AUTH: dict[str, str | None] = {
    "redis": _env("SA_REDIS_PASSWORD") or _option("redis", "requirepass") or None,
    "mongo": _env("SA_MONGO_AUTH") or _option("mongo", "auth") or None,
    "neo4j": _env("SA_NEO4J_AUTH") or _option("neo4j", "auth") or None,
    "pgwire": _env("SA_PGWIRE_AUTH") or _option("pgwire", "auth") or None,
    "mysql57": _env("SA_MYSQL57_AUTH") or _option("mysql57", "auth") or None,
    "mysql80": _env("SA_MYSQL80_AUTH") or _option("mysql80", "auth") or None,
    "mqtt": _env("SA_MQTT_AUTH") or _option("mqtt", "auth") or None,
}

#: S3 凭据；与 config.jsonc 的 services.s3 保持一致
S3 = {
    "aws_access_key_id": _env("SA_S3_ACCESS_KEY") or _option("s3", "access_key")
    or "sqliteany",
    "aws_secret_access_key": _env("SA_S3_SECRET_KEY")
    or _option("s3", "secret_key") or "sqliteany-secret",
    "region_name": _env("SA_S3_REGION") or _option("s3", "region") or "us-east-1",
}


def mongo_uri() -> str:
    """Mongo 连接串；开了认证就把 ``user:pass`` 拼进去。"""
    if AUTH["mongo"]:
        return f"mongodb://{AUTH['mongo']}@{HOST}:{port('mongo')}"
    return f"mongodb://{HOST}:{port('mongo')}"


def neo4j_auth() -> tuple[str, str] | None:
    """Neo4j 的 ``(user, password)``；服务端没开认证就返回 ``None``。"""
    raw = AUTH["neo4j"]
    if not raw:
        return None
    user, _, password = raw.partition(":")
    return user, password


def pgwire_auth() -> tuple[str, str] | None:
    """pgwire 的 ``(user, password)``；``None`` 表示 Trust 认证。"""
    raw = AUTH["pgwire"]
    if not raw:
        return None
    user, _, password = raw.partition(":")
    return user, password


def mqtt_auth() -> tuple[str, str] | None:
    """MQTT 的 ``(user, password)``；``None`` 表示匿名。"""
    raw = AUTH["mqtt"]
    if not raw:
        return None
    user, _, password = raw.partition(":")
    return user, password


def _data_dir() -> str:
    raw = _env("SA_DATA")
    if raw:
        return os.path.abspath(raw)
    configured = _PROJECT.data
    return os.path.abspath(configured)


#: 服务端数据目录；快速上手笔记本会直接翻这里面的 SQLite 文件
DATA_DIR = _data_dir()


def is_up(name: str, timeout: float = 0.6) -> bool:
    """端口上是否有人在 accept。"""
    try:
        with socket.create_connection((HOST, port(name)), timeout=timeout):
            return True
    except OSError:
        return False


def status(names=None) -> list[dict]:
    """逐个端口探活，返回可直接打印的清单。"""
    selected = list(DEFAULT_PORTS) if names is None else list(names)
    return [{
        "middleware": name,
        "port": port(name),
        "client": _CLIENT_NAMES[name],
        "status": "UP" if is_up(name) else "DOWN",
    } for name in selected]


def pretty(rows, max_width: int = 42) -> None:
    """把 ``list[dict]`` 打成对齐的表；普通对象退化为 ``print``。"""
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        print(rows)
        return
    columns: list[str] = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)

    def cell(value) -> str:
        text = str(value)
        return text if len(text) <= max_width else text[: max_width - 1] + "…"

    widths = {key: len(key) for key in columns}
    rendered = []
    for row in rows:
        line = {key: cell(row.get(key, "")) for key in columns}
        rendered.append(line)
        for key, text in line.items():
            widths[key] = max(widths[key], len(text))
    print("  ".join(key.ljust(widths[key]) for key in columns))
    print("  ".join("-" * widths[key] for key in columns))
    for line in rendered:
        print("  ".join(line[key].ljust(widths[key]) for key in columns))


def _flag(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off", "")


def _command(names) -> list[str]:
    """生成一份临时 config.jsonc 并拼出启动命令（也是 ``SA_AUTOSTART=0`` 时的提示）。"""
    services: dict[str, dict] = {}
    for name in names:
        options: dict = {}
        if name == "redis" and AUTH["redis"]:
            options["requirepass"] = AUTH["redis"]
        if name == "mongo" and AUTH["mongo"]:
            options["auth"] = AUTH["mongo"]
        if name == "neo4j" and AUTH["neo4j"]:
            options["auth"] = AUTH["neo4j"]
        if name == "pgwire":
            if AUTH["pgwire"]:
                options["auth"] = AUTH["pgwire"]
            options["database"] = "postgres"
        if name in ("mysql57", "mysql80"):
            if AUTH[name]:
                options["auth"] = AUTH[name]
            options["version"] = "5.7" if name == "mysql57" else "8.0"
            options["database"] = "sqliteany"
        if name == "mqtt" and AUTH["mqtt"]:
            options["auth"] = AUTH["mqtt"]
        if name == "s3":
            options.update({
                "access_key": S3["aws_access_key_id"],
                "secret_key": S3["aws_secret_access_key"],
                "region": S3["region_name"],
            })
        services[name] = {"enabled": True, "port": port(name), **options}
    config = {
        "version": 1,
        "server": {"bind": HOST, "log": "notebook.log", "verbose": False},
        "ui": {"enabled": False, "port": 8080},
        "activeProject": "default",
        "projects": [{
            "id": "default",
            "name": "练习场",
            "data": DATA_DIR,
            "services": services,
        }],
    }
    os.makedirs(os.path.join(ROOT, "logs"), exist_ok=True)
    path = os.path.join(ROOT, "logs", "notebook-serve.jsonc")
    with open(path, "w", encoding="utf-8") as handle:
        handle.write("// 练习场自动生成，可手改；也可在 Web 设置页管理\n")
        json.dump(config, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    return [sys.executable, os.path.join(ROOT, "main.py"), "serve",
            "--config", path]


def _shutdown() -> None:
    while _LAUNCHED:
        proc = _LAUNCHED.pop()
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


def _launch(names, timeout: float) -> None:
    command = _command(names)
    print("端口没开，按 config.jsonc / 练习场配置启动服务：")
    print("  " + " ".join(command))
    proc = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL)
    _LAUNCHED.append(proc)
    atexit.register(_shutdown)

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if all(is_up(name) for name in names):
            print("已就绪，日志在 logs/notebook.log")
            return
        if proc.poll() is not None:
            break
        time.sleep(0.2)

    _shutdown()
    tail = ""
    log_path = os.path.join(ROOT, "logs", "notebook.log")
    if os.path.exists(log_path):
        with open(log_path, encoding="utf-8", errors="replace") as handle:
            tail = "".join(handle.readlines()[-15:])
    raise RuntimeError(
        "服务没能起来（端口冲突或被占用？）。手动执行并看报错：\n  "
        + " ".join(_command(names))
        + (f"\n\nlogs/notebook.log 末尾：\n{tail}" if tail else "")
    )


def require(names=None, autostart: bool | None = None, timeout: float = 20.0):
    """确保这些端口可用：已开就直接返回，没开就按开关决定是否自动拉起。"""
    selected = list(DEFAULT_PORTS) if names is None else list(names)
    down = [name for name in selected if not is_up(name)]
    if down:
        enabled = _flag("SA_AUTOSTART", True) if autostart is None else autostart
        if not enabled:
            raise RuntimeError(
                "以下端口没有监听：" + ", ".join(down)
                + "\n手动启动：\n  " + " ".join(_command(down))
                + "\n或设 SA_AUTOSTART=1 让笔记本自己拉起。"
            )
        _launch(down, timeout)

    rows = status(selected)
    pretty(rows)
    failed = [row["middleware"] for row in rows if row["status"] != "UP"]
    if failed:
        raise RuntimeError("启动后仍不可用：" + ", ".join(failed))
    return rows


def sqlite_stats() -> list[dict]:
    """翻一遍 ``data/*.db``：文件、大小、表数量，验证“协议端口下面是 SQLite”。"""
    rows = []
    for name in ("redis", "mongodb", "es", "neo4j", "pgwire", "mysql57",
                 "mysql80", "vector", "s3", "kafka", "mqtt", "nacos"):
        path = os.path.join(DATA_DIR, f"{name}.db")
        row = {"db": f"{name}.db", "path": path, "size_kb": None, "tables": None}
        if os.path.exists(path):
            row["size_kb"] = round(os.path.getsize(path) / 1024, 1)
            try:
                con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
                try:
                    row["tables"] = ",".join(
                        item[0] for item in con.execute(
                            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
                    )
                finally:
                    con.close()
            except sqlite3.Error as exc:  # 服务正在写时可能短暂锁住
                row["tables"] = f"读取失败：{exc}"
        rows.append(row)
    return rows
