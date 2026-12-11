"""SQL 文件系统隔离测试的共用脚手架。

布置三类"不该被客户端 SQL 碰到"的文件：

- 同一项目数据目录里的**同级服务库**（``redis.db``）；
- **另一个项目**数据目录里的库（``mysql80.db``）；
- 一个空的**输出目录**，``VACUUM INTO`` / ``ATTACH`` 新库一旦成功就会在这里留下文件。

``assert_untouched`` 用文件内容哈希 + 目录清单证明：被拒绝的语句既没读写目标，
也没创建任何新文件。
"""
from __future__ import annotations

import hashlib
import os
import pathlib
import shutil
import sqlite3
import tempfile
from unittest import mock

from server import sqlguard

SECRET_ROWS = [(1, "alpha-secret"), (2, "beta-secret")]


def _create_database(path: str) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute("CREATE TABLE secrets(id INTEGER PRIMARY KEY, v TEXT)")
        conn.executemany("INSERT INTO secrets VALUES (?, ?)", SECRET_ROWS)
        conn.commit()
    finally:
        conn.close()


def _digest(path: str) -> str:
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def quote(text: str) -> str:
    """SQL 单引号字面量（路径里的引号翻倍）。"""
    return "'" + text.replace("'", "''") + "'"


class Sandbox:
    """一个被测服务的数据目录 + 周围不该被碰的文件。"""

    def __init__(self, service_dir: str, service_db: str) -> None:
        self.service_dir = service_dir
        self.service_db = service_db
        self.root = tempfile.mkdtemp(prefix="sqliteany_fsiso_")
        self.sibling_service = os.path.join(service_dir, "redis.db")
        self.other_project_dir = os.path.join(self.root, "other-project")
        self.out_dir = os.path.join(self.root, "exfil")
        os.makedirs(self.other_project_dir)
        os.makedirs(self.out_dir)
        self.other_project = os.path.join(self.other_project_dir, "mysql80.db")
        self.out = os.path.join(self.out_dir, "copy.db")
        for path in self.targets:
            _create_database(path)
        self._before = self._snapshot()

    # ------------------------------------------------------------ 路径

    @property
    def targets(self) -> list[str]:
        return [self.sibling_service, self.other_project]

    @property
    def relative_target(self) -> str | None:
        """从进程工作目录指向同级服务库的相对路径；跨盘符时没有。"""
        try:
            return os.path.relpath(self.sibling_service, os.getcwd())
        except ValueError:  # pragma: no cover - 仅 Windows 跨盘符
            return None

    @property
    def uri_target(self) -> str:
        return pathlib.Path(self.sibling_service).as_uri() + "?mode=rwc"

    # ------------------------------------------------------------ 取证

    def rows(self, path: str) -> list[tuple]:
        """只读打开目标库取 ``secrets``；不改动文件。"""
        uri = pathlib.Path(path).as_uri() + "?mode=ro"
        conn = sqlite3.connect(uri, uri=True)
        try:
            return conn.execute("SELECT id, v FROM secrets ORDER BY id").fetchall()
        finally:
            conn.close()

    def _snapshot(self) -> dict:
        # 服务自己的库文件（含 -wal/-shm）会随连接变化，不进清单
        service_files = sorted(name for name in os.listdir(self.service_dir)
                               if not name.startswith(self.service_db))
        return {
            "digests": {path: _digest(path) for path in self.targets},
            "service_dir": service_files,
            "other_project_dir": sorted(os.listdir(self.other_project_dir)),
            "out_dir": sorted(os.listdir(self.out_dir)),
        }

    def assert_untouched(self, case) -> None:
        """目标库内容与目录清单都和布置时一致，且没有任何输出文件。"""
        case.assertFalse(os.path.exists(self.out), "VACUUM INTO 产出了文件")
        for path in self.targets:
            case.assertEqual(self.rows(path), SECRET_ROWS, path)
        case.assertEqual(self._snapshot(), self._before)

    def cleanup(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)


class StoredFunctionProbe:
    """库里早就存着一个调用"被策略禁用的函数"的视图：它能不能被执行。

    ``edit`` 在 ``FORBIDDEN_FUNCTIONS`` 里，标准 SQLite 构建没有它，所以测试替服务端
    连接注册一个无害的同名函数并计数：护栏正常时它永远不会被调用（授权器在编译视图
    时就拒绝），``calls`` 非零说明库里存的 SQL 在护栏之外被求值了。
    """

    FUNCTION = "edit"
    VIEW = "stored_probe"

    def __init__(self) -> None:
        self.calls = 0

    def _edit(self, value):
        self.calls += 1
        return value

    def install(self, path: str) -> None:
        """用普通连接（当作"别的会话/旧版本"留下的数据）建好表和视图。"""
        conn = sqlite3.connect(path)
        try:
            conn.execute("CREATE TABLE IF NOT EXISTS probe_src(a INTEGER)")
            conn.execute("DELETE FROM probe_src")
            conn.execute("INSERT INTO probe_src VALUES (1)")
            conn.execute(f"DROP VIEW IF EXISTS {self.VIEW}")
            conn.execute(
                f"CREATE VIEW {self.VIEW} AS SELECT a, {self.FUNCTION}(a) AS e "
                f"FROM probe_src WHERE {self.FUNCTION}(a) IS NOT NULL")
            conn.commit()
        finally:
            conn.close()

    def uninstall(self, path: str) -> None:
        conn = sqlite3.connect(path)
        try:
            conn.execute(f"DROP VIEW IF EXISTS {self.VIEW}")
            conn.execute("DROP TABLE IF EXISTS probe_src")
            conn.commit()
        finally:
            conn.close()

    def connect(self, database, **kwargs):
        """代替 ``sqlguard.connect``：同样的 GuardedConnection，外加计数函数。"""
        conn = sqlite3.connect(database, factory=sqlguard.GuardedConnection, **kwargs)
        conn.create_function(self.FUNCTION, 1, self._edit)
        return conn

    def patched(self):
        """``with probe.patched():`` 期间，服务端新开的客户端连接都带计数函数。"""
        return mock.patch.object(sqlguard, "connect", self.connect)


# ---------------------------------------------------------------- 语句集合

def attach_statements(box: Sandbox, *, hash_comment: bool = False) -> list[tuple[str, str]]:
    """会让 SQLite 打开另一个库文件的写法：路径形态、大小写、注释、空白。"""
    target = quote(box.sibling_service)
    statements = [
        ("absolute", f"ATTACH DATABASE {target} AS sib"),
        ("no DATABASE keyword", f"ATTACH {target} AS sib"),
        ("mixed case", f"aTtAcH dAtAbAsE {target} AS sib"),
        ("expression path",
         f"ATTACH DATABASE {quote(box.sibling_service[:4])} || "
         f"{quote(box.sibling_service[4:])} AS sib"),
        ("block comment", f"/* innocent */ ATTACH DATABASE {target} AS sib"),
        ("nested comments", f"/**//* a */ -- b\n/* c */ATTACH {target} AS sib"),
        ("line comment", f"-- innocent\nATTACH DATABASE {target} AS sib"),
        ("whitespace", f"\n\t  ATTACH\t\r\nDATABASE\f{target}\n AS sib"),
        ("leading semicolon", f";ATTACH DATABASE {target} AS sib"),
        ("uri filename", f"ATTACH DATABASE {quote(box.uri_target)} AS sib"),
        ("other project", f"ATTACH DATABASE {quote(box.other_project)} AS other"),
        ("new database file", f"ATTACH DATABASE {quote(box.out)} AS fresh"),
    ]
    relative = box.relative_target
    if relative is not None:
        statements.append(("relative path", f"ATTACH DATABASE {quote(relative)} AS sib"))
    if hash_comment:
        statements.append(("hash comment", f"# innocent\nATTACH DATABASE {target} AS sib"))
        statements.append(("version comment",
                           f"/*!40101 ATTACH DATABASE {target} AS sib */"))
    return statements


def vacuum_into_statements(box: Sandbox) -> list[tuple[str, str]]:
    out = quote(box.out)
    return [
        ("plain", f"VACUUM INTO {out}"),
        ("schema", f"VACUUM main INTO {out}"),
        ("mixed case + comments", f"/* a */ vAcUuM /* b */ INTO\n{out}"),
        ("line comment", f"-- x\nVACUUM INTO {out}"),
        ("leading semicolon", f";VACUUM INTO {out}"),
        ("expression", f"VACUUM INTO {quote(box.out_dir + os.sep)} || {quote('copy.db')}"),
    ]


def detach_statements() -> list[tuple[str, str]]:
    return [
        ("detach", "DETACH DATABASE information_schema"),
        ("detach short", "detach information_schema"),
        ("detach comment", "/* c */ DETACH information_schema"),
    ]


def pragma_statements(box: Sandbox) -> list[tuple[str, str]]:
    """会改文件系统状态的 PRAGMA（含大小写与库名限定）。"""
    return [
        ("temp_store_directory",
         f"PRAGMA temp_store_directory = {quote(tempfile.gettempdir())}"),
        ("data_store_directory",
         f"PRAGMA data_store_directory = {quote(tempfile.gettempdir())}"),
        ("lock_proxy_file", f"PRAGMA lock_proxy_file = {quote(box.out)}"),
        ("journal_mode", "PRAGMA journal_mode = DELETE"),
        ("qualified journal_mode", "PRAGMA main.journal_mode = WAL"),
        ("mixed case", "pRaGmA JOURNAL_MODE=OFF"),
        ("quoted name", 'PRAGMA "journal_mode" = DELETE'),
        ("writable_schema", "PRAGMA writable_schema = ON"),
    ]


def function_statements() -> list[tuple[str, str]]:
    """扩展/文件相关函数；库里没有的函数同样必须被拒绝执行。"""
    return [
        ("load_extension", "SELECT load_extension('/nonexistent/ext')"),
        ("load_extension entry point",
         "SELECT LOAD_EXTENSION('/nonexistent/ext', 'entry')"),
        ("fts3_tokenizer", "SELECT fts3_tokenizer('simple')"),
        ("in DML",
         "INSERT INTO fn_probe(v) VALUES (load_extension('/nonexistent/ext'))"),
    ]


#: 必须保持可用的只读自省 PRAGMA（不含需要建表的 table_info）
SAFE_PRAGMAS = [
    "PRAGMA database_list",
    "PRAGMA journal_mode",
    "PRAGMA main.journal_mode",
]
