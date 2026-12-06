"""E2E 测试脚手架：子进程、端口、就绪探测、日志泵、清理、轮询。

设计约定见 ``docs/e2e-plan.md`` 第 3、5、8 节：

- 服务由**独立子进程**提供：脚手架按 targets 生成临时 ``config.jsonc``，再
  ``python main.py serve --config <tmp>/config.jsonc``；
- 测试进程里不 import 中间件实现，也不 import ``tests.*.helper``；
- 端口先 ``bind(0)`` 再释放取得；启动失败自动换端口重试；
- 子进程 stderr 由后台线程持续读取（:class:`LogPump`），失败时输出尾部日志；
- ``verbose`` 日志里的 ``[<名字>] 客户端已连接 / 客户端已断开`` 是连接计数的权威口径。

一个测试类一个 :class:`ServeProcess`；:class:`SingleServeCase` 把
``setUpClass / tearDownClass`` 的样板收在一处。
"""
from __future__ import annotations

import contextlib
import http.client
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid

#: 项目根目录（本文件在 ``tests/e2e/``）
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

#: 启动就绪的最长等待（秒）
START_TIMEOUT = 20.0

#: 单条命令的默认上限（秒）
CMD_TIMEOUT = 5.0


# ---------------------------------------------------------------- 基础工具


def free_port() -> int:
    """先 ``bind(0)`` 再立刻释放，得到一个大概率空闲的本机端口。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
    finally:
        sock.close()


def can_bind(port: int) -> bool:
    """端口现在能否被监听（与 ``serve`` 预检同口径：Windows 用独占绑定）。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        if os.name == "nt":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        sock.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        sock.close()


def unique(prefix: str = "e2e") -> str:
    """给一条用例生成本次运行唯一的命名空间（小写，S3 桶名也能用）。"""
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def poll_until(fn, timeout: float = 5.0, interval: float = 0.05, message: str = ""):
    """反复调用 ``fn()`` 直到返回真值；超时抛 ``AssertionError``，带最后一次异常。"""
    deadline = time.monotonic() + timeout
    last: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            value = fn()
        except Exception as exc:  # noqa: BLE001 - 轮询里任何异常都算「还没好」
            last = exc
            value = None
        if value:
            return value
        time.sleep(interval)
    detail = f"最后一次异常：{type(last).__name__}: {last}" if last else "没有异常，条件始终为假"
    raise AssertionError(f"等待超时（{timeout}s）{('：' + message) if message else ''}；{detail}")


def wait_port_free(port: int, timeout: float = 10.0) -> None:
    """等端口可以重新监听（子进程退出后端口释放）。"""
    poll_until(lambda: can_bind(port), timeout=timeout,
               message=f"端口 {port} 一直没释放（仍被占用）")


def wait_stable(sample, settle: float = 0.2, timeout: float = 3.0):
    """等采样函数 ``sample()`` 连续 ``settle`` 秒不再变化，返回最后采样值。

    连接/断开日志是异步落盘的：上一条用例关闭客户端之后，服务端可能过几毫秒才记
    「已断开」。记录基线前先等计数稳定，避免把上一条用例的尾巴算进这一条。
    """
    deadline = time.monotonic() + timeout
    last = sample()
    stable_since = time.monotonic()
    while time.monotonic() < deadline:
        time.sleep(0.05)
        current = sample()
        if current != last:
            last = current
            stable_since = time.monotonic()
        elif time.monotonic() - stable_since >= settle:
            break
    return last


def remove_tree(path: str, attempts: int = 10) -> None:
    """删临时目录：Windows 上 SQLite 句柄释放可能稍慢，失败就退避重试。"""
    for index in range(attempts):
        shutil.rmtree(path, ignore_errors=True)
        if not os.path.exists(path):
            return
        time.sleep(0.2 * (index + 1))


# ---------------------------------------------------------------- 协议探测


def tcp_connectable(port: int, timeout: float = 0.3) -> bool:
    """TCP 能否连上（只建连，立刻关掉）。"""
    try:
        socket.create_connection(("127.0.0.1", port), timeout=timeout).close()
        return True
    except OSError:
        return False


def _wait_tcp(port: int, timeout: float) -> None:
    """等 TCP 能连上（服务至少已经 ``listen``）。"""
    poll_until(lambda: tcp_connectable(port), timeout=timeout, interval=0.1,
               message=f"127.0.0.1:{port} 一直连不上")


def _recv_until(sock: socket.socket, marker: bytes, timeout: float = 2.0) -> bytes:
    sock.settimeout(timeout)
    data = b""
    while marker not in data:
        chunk = sock.recv(4096)
        if not chunk:
            break
        data += chunk
    return data


def _bson_cstring(value: str) -> bytes:
    return value.encode("utf-8") + b"\x00"


def _bson_simple_doc(elements: list[tuple[str, bytes]]) -> bytes:
    body = b"".join(elements) + b"\x00"
    return struct.pack("<i", len(body) + 4) + body


def _bson_int32(name: str, value: int) -> bytes:
    return b"\x10" + _bson_cstring(name) + struct.pack("<i", value)


def _bson_string(name: str, value: str) -> bytes:
    raw = value.encode("utf-8") + b"\x00"
    return b"\x02" + _bson_cstring(name) + struct.pack("<i", len(raw)) + raw


def _probe_redis(port: int) -> None:
    with socket.create_connection(("127.0.0.1", port), timeout=2.0) as sock:
        sock.sendall(b"PING\r\n")
        reply = _recv_until(sock, b"PONG")
    if b"PONG" not in reply:
        raise OSError(f"Redis 探活失败，收到 {reply!r}")


def _probe_mongo(port: int) -> None:
    """裸 OP_MSG ``ping``（不建驱动连接，免得污染连接计数基线）。"""
    doc = _bson_simple_doc([_bson_int32("ping", 1), _bson_string("$db", "admin")])
    payload = struct.pack("<I", 0) + b"\x00" + doc  # flagBits + section kind 0
    header = struct.pack("<iiii", 16 + len(payload), 1, 0, 2013)
    with socket.create_connection(("127.0.0.1", port), timeout=2.0) as sock:
        sock.sendall(header + payload)
        sock.settimeout(2.0)
        length = sock.recv(4)
        if len(length) < 4:
            raise OSError(f"Mongo 探活失败，读不到响应长度：{length!r}")
        (total,) = struct.unpack("<i", length)
        rest = b""
        while len(rest) < total - 4:
            chunk = sock.recv(total - 4 - len(rest))
            if not chunk:
                break
            rest += chunk
        opcode = struct.unpack("<i", rest[8:12])[0]
    if opcode != 2013:
        raise OSError(f"Mongo 探活失败，opCode={opcode}")


def _probe_es(port: int) -> None:
    status, _, body = http_call(port, "GET", "/", timeout=2.0)
    if status != 200:
        raise OSError(f"ES 探活失败，HTTP {status}: {body[:200]!r}")


def _probe_s3(port: int) -> None:
    # 未签名请求可能 403，但**有 HTTP 响应**就说明服务已就绪
    status, _, body = http_call(port, "GET", "/", timeout=2.0)
    if status <= 0:
        raise OSError(f"S3 探活失败，没有 HTTP 响应：{body[:200]!r}")


def _probe_neo4j(port: int) -> None:
    """Bolt 握手：魔数 + 一组 5.0 报价，服务端回 4 字节版本。"""
    offer = b"\x00\x00\x00\x05" * 4
    with socket.create_connection(("127.0.0.1", port), timeout=2.0) as sock:
        sock.sendall(b"\x60\x60\xb0\x17" + offer)
        sock.settimeout(2.0)
        reply = sock.recv(4)
    if len(reply) < 4 or reply[-1] != 5:
        raise OSError(f"Neo4j Bolt 握手失败，收到 {reply!r}")


def _probe_nacos(port: int) -> None:
    """Nacos 探活：v1 健康检查返回 200 且 body 为 OK。"""
    status, _, body = http_call(
        port, "GET", "/nacos/v1/console/health/liveness", timeout=2.0)
    if status != 200:
        raise OSError(f"Nacos 探活失败，HTTP {status}: {body[:200]!r}")


def _probe_pgwire(port: int) -> None:
    """PG 探活：用 psycopg（若已安装）完成 SCRAM/明文认证后 ``SELECT 1``。

    容器版 PostgreSQL 默认 ``scram-sha-256``，裸 StartupMessage 不鉴别不会收到
    ``ReadyForQuery``；模拟层是 Trust，密码被忽略，两者都能通过。
    """
    try:
        import psycopg
    except ImportError:  # pragma: no cover - 只要求 TCP 可连
        with socket.create_connection(("127.0.0.1", port), timeout=2.0):
            return
    password = os.environ.get("SQLITEANY_REAL_PG_PASSWORD", "postgres")
    with psycopg.connect(
            host="127.0.0.1", port=port, user="postgres", password=password,
            dbname="postgres", connect_timeout=5) as conn:
        conn.execute("select 1")


def _probe_mysql(port: int) -> None:
    """MySQL 探活：PyMySQL 完成认证并 ping（真实容器 root/root，模拟层不校验）。"""
    try:
        import pymysql
    except ImportError:  # pragma: no cover - 只要求能读到 HandshakeV10
        with socket.create_connection(("127.0.0.1", port), timeout=2.0) as sock:
            sock.settimeout(2.0)
            header = sock.recv(4)
        if len(header) < 4:
            raise OSError("MySQL 探活失败：没有握手包")
        return
    password = os.environ.get("SQLITEANY_REAL_MYSQL_PASSWORD", "root")
    conn = pymysql.connect(host="127.0.0.1", port=port, user="root",
                           password=password, database="test",
                           connect_timeout=5)
    try:
        conn.ping()
    finally:
        conn.close()


def _probe_vector(port: int) -> None:
    """Qdrant 探活：``GET /collections`` 返回 200 即就绪。"""
    status, _, body = http_call(port, "GET", "/collections", timeout=2.0)
    if status != 200:
        raise OSError(f"Qdrant 探活失败，HTTP {status}: {body[:200]!r}")


def _probe_mqtt(port: int) -> None:
    """MQTT 探活：发 CONNECT，收到 CONNACK（``0x20``）即就绪。"""
    client_id = b"parity-probe"
    body = (b"\x00\x04MQTT\x04\x02\x00\x3c"
            + struct.pack(">H", len(client_id)) + client_id)
    packet = bytes([0x10, len(body)]) + body
    with socket.create_connection(("127.0.0.1", port), timeout=2.0) as sock:
        sock.sendall(packet)
        sock.settimeout(2.0)
        reply = sock.recv(4)
    if len(reply) < 4 or reply[0] >> 4 != 2:
        raise OSError(f"MQTT 探活失败，收到 {reply!r}")


_PROBES = {
    "redis": _probe_redis,
    "mongo": _probe_mongo,
    "es": _probe_es,
    "s3": _probe_s3,
    "neo4j": _probe_neo4j,
    "nacos": _probe_nacos,
    "pgwire": _probe_pgwire,
    "mysql": _probe_mysql,
    "mysql57": _probe_mysql,
    "mysql80": _probe_mysql,
    "vector": _probe_vector,
    "mqtt": _probe_mqtt,
}


def wait_ready(kind: str, port: int, timeout: float = 20.0) -> None:
    """等某个中间件的端口真正可用：TCP 连得上且完成一次最小协议交互。"""
    _wait_tcp(port, timeout)
    probe = _PROBES.get(kind)
    if probe is None:
        return
    # 端口刚 listen 时握手可能还没准备好，这里自己再轮询一次
    deadline = time.monotonic() + max(timeout, 1.0)
    last: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            probe(port)
            return
        except Exception as exc:  # noqa: BLE001 - 连接被拒/半开都算没就绪
            last = exc
            time.sleep(0.1)
    raise AssertionError(f"{kind} 端口 {port} 探活超时：{type(last).__name__}: {last}")


def http_call(port: int, method: str = "GET", path: str = "/",
              headers: dict | None = None, body: bytes | None = None,
              timeout: float = CMD_TIMEOUT, host: str = "127.0.0.1",
              host_header: str | None = None) -> tuple[int, dict, bytes]:
    """发一条 HTTP 请求并读完响应（默认 ``Connection: close``）。

    返回 ``(status, headers, body)``；连接失败抛 ``OSError``。
    裸 HTTP 用例（ES / S3 的 C07）也用它，避免依赖客户端连接池行为。
    """
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        merged = {"Connection": "close"}
        merged.update(headers or {})
        if "Host" not in merged:
            merged["Host"] = host_header or f"{host}:{port}"
        conn.request(method, path, body=body, headers=merged)
        response = conn.getresponse()
        raw = response.read()
        return response.status, {key.lower(): value for key, value in response.getheaders()}, raw
    finally:
        conn.close()


# ---------------------------------------------------------------- 日志泵


class LogPump:
    """后台读取子进程 stderr，提供尾部日志与按模式计数。

    一个子进程一个泵；:meth:`view` 返回按中间件名字绑定的视图
    （:class:`LogView`），避免每条断言都传名字。
    """

    def __init__(self, stream) -> None:
        self._stream = stream
        self._lines: list[str] = []
        self._lock = threading.Lock()
        self._done = threading.Event()
        self._thread = threading.Thread(target=self._run, name="e2e-logpump", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            for raw in self._stream:
                line = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
                with self._lock:
                    self._lines.append(line.rstrip("\r\n"))
        except (ValueError, OSError):
            pass
        finally:
            self._done.set()

    def wait_closed(self, timeout: float = 5.0) -> bool:
        """等读取线程看到 EOF（子进程退出、管道关闭）。"""
        return self._done.wait(timeout)

    def lines(self) -> list[str]:
        with self._lock:
            return list(self._lines)

    def count(self, pattern: str) -> int:
        return sum(1 for line in self.lines() if pattern in line)

    def connected(self, name: str) -> int:
        return self.count(f"[{name}] 客户端已连接")

    def disconnected(self, name: str) -> int:
        return self.count(f"[{name}] 客户端已断开")

    def wait_count(self, pattern: str, count: int = 1, timeout: float = 10.0) -> None:
        poll_until(lambda: self.count(pattern) >= count, timeout=timeout,
                   interval=0.05,
                   message=f"日志里没有累计到 {count} 次 {pattern!r}")

    def tail(self, lines: int = 80) -> str:
        return "\n".join(self.lines()[-lines:])

    def view(self, name: str) -> "LogView":
        return LogView(self, name)


class LogView:
    """按中间件名字绑定的日志视图：``connected()`` / ``disconnected()`` 不用再传名字。

    ``pump`` 可以是 :class:`LogPump`，也可以是「返回当前泵」的可调用对象：后者让视图在
    :meth:`ServeProcess.restart` 之后仍指向新进程的日志（重启用新泵，计数从 0 重新开始）。
    """

    def __init__(self, pump, name: str) -> None:
        self._resolve = pump if callable(pump) else (lambda: pump)
        self.name = name

    @property
    def pump(self) -> LogPump:
        pump = self._resolve()
        assert pump is not None, "serve 尚未启动，日志泵还没建"
        return pump

    def lines(self) -> list[str]:
        return self.pump.lines()

    def count(self, pattern: str) -> int:
        return self.pump.count(pattern)

    def connected(self) -> int:
        return self.pump.connected(self.name)

    def disconnected(self) -> int:
        return self.pump.disconnected(self.name)

    def net(self) -> int:
        """当前「已连接 - 已断开」的净值（近似在线连接数）。"""
        return self.connected() - self.disconnected()

    def baseline(self) -> tuple[int, int]:
        return self.connected(), self.disconnected()

    def wait_connected(self, count: int = 1, timeout: float = 10.0) -> None:
        self.pump.wait_count(f"[{self.name}] 客户端已连接", count, timeout)

    def wait_disconnected(self, count: int = 1, timeout: float = 10.0) -> None:
        self.pump.wait_count(f"[{self.name}] 客户端已断开", count, timeout)

    def wait_count(self, pattern: str, count: int = 1, timeout: float = 10.0) -> None:
        self.pump.wait_count(pattern, count, timeout)

    def tail(self, lines: int = 80) -> str:
        return self.pump.tail(lines)


# ---------------------------------------------------------------- 子进程

#: 旧测试里的 CLI 参数 → 新 config.jsonc 里的服务选项
_EXTRA_OPTIONS = {
    "--requirepass": ("redis", "requirepass"),
    "--dbs": ("redis", "dbs"),
    "--mongoauth": ("mongo", "auth"),
    "--neo4jauth": ("neo4j", "auth"),
    "--neojauth": ("neo4j", "auth"),
    "--pgwireauth": ("pgwire", "auth"),
    "--pgwire-database": ("pgwire", "database"),
    "--mqttauth": ("mqtt", "auth"),
    "--s3-access-key": ("s3", "access_key"),
    "--s3-secret-key": ("s3", "secret_key"),
    "--s3-region": ("s3", "region"),
    "--kafka-auto-create": ("kafka", "auto_create_topics"),
    "--kafka-partitions": ("kafka", "default_partitions"),
    "--kafka-retention-ms": ("kafka", "retention_ms"),
    "--nacos-heartbeat-interval": ("nacos", "heartbeat_interval"),
    "--nacos-heartbeat-timeout": ("nacos", "heartbeat_timeout"),
    "--nacos-ip-delete-timeout": ("nacos", "ip_delete_timeout"),
    "--nacos-listener-min-timeout": ("nacos", "listener_min_timeout"),
}
_EXTRA_FLAGS = {"--s3-anonymous": ("s3", "anonymous")}


def _parse_extra(extra: list[str]) -> dict[str, dict]:
    """把旧式 CLI 参数转成服务选项，仅供测试脚手架兼容。"""
    options: dict[str, dict] = {}
    index = 0
    while index < len(extra):
        token = extra[index]
        if token in _EXTRA_FLAGS:
            service, key = _EXTRA_FLAGS[token]
            options.setdefault(service, {})[key] = True
            index += 1
            continue
        if token in _EXTRA_OPTIONS:
            service, key = _EXTRA_OPTIONS[token]
            value = extra[index + 1] if index + 1 < len(extra) else ""
            options.setdefault(service, {})[key] = value
            index += 2
            continue
        index += 1
    return options


class ServeProcess:
    """一个 ``python main.py serve`` 子进程，可启动 / 停止 / 重启多个端口。"""

    def __init__(self, targets: dict[str, int], data_dir: str,
                 verbose: bool = False, extra: list[str] | None = None,
                 retries: int = 3, flags: dict[str, str] | None = None,
                 service_options: dict[str, dict] | None = None) -> None:
        self.targets = dict(targets)
        self.data_dir = data_dir
        self.verbose = verbose
        self.extra = list(extra or [])
        self.service_options = dict(service_options or {})
        for service, options in _parse_extra(self.extra).items():
            self.service_options.setdefault(service, {}).update(options)
        self.retries = retries
        #: 逻辑端口名 -> CLI 开关名（保留参数以兼容旧调用，已不再使用）
        self.flags = dict(flags or {})
        self.proc: subprocess.Popen | None = None
        self.cmd: list[str] = []
        self.pump: LogPump | None = None
        self.logs: dict[str, LogView] = {}
        self.config_path = os.path.join(self.data_dir, "config.jsonc")

    # -------------------------------------------------------- 命令行

    def write_config(self) -> None:
        """按当前 targets/选项生成一份临时 config.jsonc。"""
        services = {}
        for name, port in self.targets.items():
            services[name] = {
                "enabled": True,
                "port": int(port),
                **self.service_options.get(name, {}),
            }
        data = {
            "version": 1,
            "server": {"bind": "127.0.0.1", "log": "",
                       "verbose": bool(self.verbose)},
            "ui": {"enabled": False, "port": 8080},
            "activeProject": "default",
            "projects": [{
                "id": "default",
                "name": "测试项目",
                "data": self.data_dir,
                "services": services,
            }],
        }
        os.makedirs(self.data_dir, exist_ok=True)
        with open(self.config_path, "w", encoding="utf-8") as fh:
            fh.write("// 测试脚手架生成的配置\n")
            json.dump(data, fh, ensure_ascii=False, indent=2)
            fh.write("\n")

    def command(self) -> list[str]:
        self.write_config()
        return [
            sys.executable, os.path.join(ROOT, "main.py"), "serve",
            "--config", self.config_path,
        ]

    def _popen(self) -> None:
        self.cmd = self.command()
        env = dict(os.environ)
        # 子进程日志是中文：强制 stdout/stderr 用 UTF-8，免得按系统代码页（GBK）解码成乱码
        env["PYTHONUNBUFFERED"] = "1"
        env["PYTHONIOENCODING"] = "utf-8"
        env["PYTHONUTF8"] = "1"
        self.proc = subprocess.Popen(
            self.cmd, cwd=ROOT, env=env,
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            text=True, encoding="utf-8", errors="replace", bufsize=1,
        )
        self.pump = LogPump(self.proc.stderr)
        # 视图绑定到「当前泵」而不是某个泵实例：restart 之后仍指向新进程的日志
        self.logs = {name: LogView(lambda: self.pump, name) for name in self.targets}

    # -------------------------------------------------------- 生命周期

    def start(self, kind: str | None = None) -> None:
        """启动并等到所有端口就绪；端口冲突 / 提前退出时换端口重试。

        已经在跑就什么都不做（幂等）：重复 ``start()`` 绝不能把旧进程丢在后台。
        """
        if self.alive():
            return
        kind = kind or next(iter(self.targets))
        last_error = ""
        for attempt in range(1, self.retries + 1):
            try:
                self._popen()
                self._await_ready()
                return
            except Exception as exc:  # noqa: BLE001 - 统一转成带诊断的断言失败
                last_error = f"{type(exc).__name__}: {exc}"
                diagnostics = self.diagnostics()
                self._terminate()
                if attempt >= self.retries:
                    raise AssertionError(
                        f"{kind} 启动失败（第 {attempt} 次尝试）：{last_error}\n{diagnostics}"
                    ) from exc
                # 换一批端口再来：free_port() 释放后被抢占是最常见的偶发原因
                self.targets = {name: free_port() for name in self.targets}
                time.sleep(0.3)

    def _await_ready(self) -> None:
        assert self.proc is not None
        deadline = time.monotonic() + START_TIMEOUT
        pending = dict(self.targets)
        last: BaseException | None = None
        while time.monotonic() < deadline:
            code = self.proc.poll()
            if code is not None:
                raise RuntimeError(
                    f"serve 子进程提前退出，returncode={code}；stderr 尾部见诊断信息")
            for name, port in list(pending.items()):
                try:
                    wait_ready(name, port, timeout=2.0)
                except AssertionError as exc:
                    last = exc
                else:
                    pending.pop(name)
            if not pending:
                return
            time.sleep(0.2)
        raise RuntimeError(
            f"serve 未在 {START_TIMEOUT}s 内就绪，仍等待 "
            f"{', '.join(f'{n}:{p}' for n, p in pending.items())}；最后一次：{last}")

    def restart(self, kind: str | None = None) -> None:
        """停掉再启动，数据目录不变（用于 C09 持久化验证）。"""
        self.stop()
        time.sleep(0.3)
        self.start(kind)

    def stop(self, timeout: float = 10.0) -> int | None:
        """先 ``terminate()``，超时再 ``kill()``；返回子进程退出码。"""
        code = self._terminate(timeout)
        return code

    def _terminate(self, timeout: float = 10.0) -> int | None:
        proc = self.proc
        if proc is None:
            return None
        if proc.poll() is None:
            with contextlib.suppress(OSError):
                proc.terminate()
            try:
                proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                with contextlib.suppress(OSError):
                    proc.kill()
                with contextlib.suppress(subprocess.TimeoutExpired):
                    proc.wait(timeout=5)
        code = proc.returncode
        if self.pump is not None:
            self.pump.wait_closed(timeout=5.0)
        if proc.stderr is not None:
            with contextlib.suppress(OSError, ValueError):
                proc.stderr.close()
        self.proc = None
        return code

    # -------------------------------------------------------- 查询

    def port(self, name: str) -> int:
        return self.targets[name]

    def alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def returncode(self) -> int | None:
        return None if self.proc is None else self.proc.poll()

    def tail(self, lines: int = 80) -> str:
        return self.pump.tail(lines) if self.pump is not None else "<无日志>"

    def diagnostics(self) -> str:
        """失败诊断：完整命令、端口、数据目录、退出码、stderr 尾部。"""
        code = self.returncode()
        ports = ", ".join(f"{name}:{port}" for name, port in self.targets.items())
        parts = [
            "===== E2E 失败诊断 =====",
            f"命令: {' '.join(self.cmd) if self.cmd else '<未启动>'}",
            f"工作目录: {ROOT}",
            f"端口: {ports}",
            f"数据目录: {self.data_dir}",
            f"子进程退出码: {code}",
            "----- stderr 尾部 80 行 -----",
            self.tail(80),
        ]
        return "\n".join(parts)

    # -------------------------------------------------------- 上下文

    def __enter__(self) -> "ServeProcess":
        self.start()
        return self

    def __exit__(self, *exc) -> None:
        self.stop()


# ---------------------------------------------------------------- 测试基类


class SingleServeCase(unittest.TestCase):
    """一个测试类一个 ``serve`` 子进程的样板。

    子类只需给 ``KIND``，再按需覆盖 ``VERBOSE`` / ``EXTRA`` / ``DATA_PREFIX``。
    生命周期类把 ``VERBOSE`` 设成 ``True``，用服务端日志统计连接/断开。
    """

    KIND: str = ""
    VERBOSE: bool = False
    EXTRA: list[str] = []
    DATA_PREFIX: str | None = None
    START_TIMEOUT = START_TIMEOUT

    @classmethod
    def setUpClass(cls) -> None:
        if not cls.KIND:
            raise unittest.SkipTest("SingleServeCase 子类必须指定 KIND")
        prefix = cls.DATA_PREFIX or f"sqliteany_e2e_{cls.KIND}_"
        cls.tmp = tempfile.mkdtemp(prefix=prefix)
        cls.serve = ServeProcess(
            {cls.KIND: free_port()}, cls.tmp,
            verbose=cls.VERBOSE, extra=list(cls.EXTRA),
        )
        try:
            cls.serve.start(cls.KIND)
        except Exception:
            cls.serve.stop()
            remove_tree(cls.tmp)
            raise
        cls.log = cls.serve.logs[cls.KIND]
        cls.port = cls.serve.port(cls.KIND)

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls.serve.stop()
        finally:
            time.sleep(0.2)
            remove_tree(cls.tmp)

    def setUp(self) -> None:
        self.prefix = unique(f"e2e-{self.KIND or 'e2e'}")
        self.rebaseline()

    def rebaseline(self) -> None:
        """记录一次连接计数基线（就绪探测 / 驱动后台连接都算进基线）。

        用例内重启过 ``serve`` 之后必须重新调用一次：重启用新日志泵，计数从 0 开始。
        记录前先等计数稳定，避免把上一条用例关闭连接时迟到的「已断开」算进来。
        """
        if self.VERBOSE and self.serve.pump is not None:
            wait_stable(self.log.baseline)
            self.conn_base, self.disc_base = self.log.baseline()
        else:
            self.conn_base = 0
            self.disc_base = 0

    # -------------------------------------------------------- 断言辅助

    def assert_alive(self) -> None:
        self.assertTrue(self.serve.alive(), "serve 子进程已退出\n" + self.serve.diagnostics())

    def net(self) -> int:
        """当前在线连接数（日志口径）。"""
        return self.log.connected() - self.log.disconnected()

    def conn_delta(self) -> int:
        return self.log.connected() - self.conn_base

    def disc_delta(self) -> int:
        return self.log.disconnected() - self.disc_base

    def assert_conn_delta(self, expected: int, timeout: float = 10.0) -> None:
        poll_until(lambda: self.conn_delta() >= expected, timeout=timeout,
                   message=f"连接日志增量未到 {expected}（实际 {self.conn_delta()}）\n"
                           + self.serve.diagnostics())

    def assert_disc_delta(self, expected: int, timeout: float = 10.0) -> None:
        poll_until(lambda: self.disc_delta() >= expected, timeout=timeout,
                   message=f"断开日志增量未到 {expected}（实际 {self.disc_delta()}）\n"
                           + self.serve.diagnostics())

    def assert_port_free(self, port: int, timeout: float = 10.0) -> None:
        wait_port_free(port, timeout=timeout)

    def diagnostic(self) -> str:
        return self.serve.diagnostics()
