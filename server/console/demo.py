"""控制台「试跑数据」：一键写入 / 清理可辨识的示例数据。

设计目标：

- **可辨识**：每条中间件都使用固定命名（``demo:*`` / ``demo-notes`` /
  ``Demo`` 标签 / ``demo_particles`` 表 / ``demo-bucket`` 等），清理时只删示例数据，
  不碰用户自己造的数据；
- **现代物理主题**：示例内容统一取粒子物理、引力波、量子信息、宇宙学等公开常识
  （希格斯玻色子、GW150914、顶夸克……），不使用任何单位、项目或地理数据；
- **幂等**：重复点「载入示例数据」不会重复堆数据，会先清掉旧的示例数据再写；
- **需要服务在运行**：走控制台同源接口，由 ``api.py`` 的 ``_guard_running`` 统一拦截，
  服务停止时返回 ``503 ServiceNotRunning``；
- **统一返回**：``{"middleware": "...", "action": "seed|clear", "summary": "...",
  "count": n}``，前端只需要一个按钮。

路由由各控制台模块转进来：``POST /api/<name>/demo`` 写入，
``DELETE /api/<name>/demo`` 清理。
"""
from __future__ import annotations

import os
import sqlite3
import time

from ..es.store import EsStore
from ..kafka.engine import KafkaEngine
from ..kafka.records import Record
from ..mongo.engine import MongoEngine
from ..mqtt.engine import MqttEngine
from ..nacos.engine import NacosEngine
from ..neo4j.engine import GraphEngine
from ..redis.engine import Engine as RedisEngine
from ..s3.engine import S3Engine
from ..vector.engine import VectorEngine
from .base import ApiError, ok

__all__ = ["handle", "SUPPORTED"]

SUPPORTED = ("redis", "mongo", "es", "neo4j", "pgwire", "mysql57",
             "mysql80", "vector", "s3", "kafka", "mqtt", "nacos")

#: 示例数据的固定命名（清理逻辑与写入逻辑共用）
REDIS_PREFIX = b"demo:"
ES_INDEX = "demo-notes"
NEO_LABEL = "Demo"
PG_TABLE = "demo_particles"
MYSQL_TABLE = "demo_users"
VECTOR_COLLECTION = "demo_concepts"
S3_BUCKET = "demo-bucket"
KAFKA_TOPIC = "demo-events"
MQTT_CLIENT = "demo-console"
MQTT_TOPICS = ("demo/status", "demo/detectors/atlas/temperature", "demo/notice")
NACOS_GROUP = "DEFAULT_GROUP"
NACOS_SERVICE = "demo-service"
NACOS_DATA_ID = "demo.properties"

#: 旧版本示例数据的命名：清空时顺带删掉，避免升级后残留
LEGACY_PG_TABLES = ("demo_people",)
LEGACY_VECTOR_COLLECTIONS = ("demo_places",)
LEGACY_MQTT_TOPICS = ("demo/sensors/temperature",)


def handle(middleware, request, name: str):
    """统一入口：POST=写入示例数据，DELETE=清理示例数据。"""
    if name not in SUPPORTED:
        raise ApiError(f"未知的示例数据目标：{name}", status=404, code="NotFound")
    method = (request.method or "GET").upper()
    if method == "POST":
        summary, count = _SEEDERS[name](middleware)
        return ok({"middleware": name, "action": "seed",
                   "summary": summary, "count": count})
    if method == "DELETE":
        summary, count = _CLEARERS[name](middleware)
        return ok({"middleware": name, "action": "clear",
                   "summary": summary, "count": count})
    raise ApiError(f"示例数据接口只支持 POST / DELETE，收到 {method}",
                   status=405, code="MethodNotAllowed")


# ---------------------------------------------------------------- 公共


def _path(middleware, filename: str) -> str:
    data_dir = os.path.abspath(middleware.data_dir)
    os.makedirs(data_dir, exist_ok=True)
    return os.path.join(data_dir, filename)


def _sqlite(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


# ---------------------------------------------------------------- Redis


def _redis(middleware):
    conn = _sqlite(_path(middleware, "redis.db"))
    return conn, RedisEngine(conn, 0)


def _redis_seed(middleware):
    _redis_clear(middleware)
    conn, engine = _redis(middleware)
    try:
        engine.set(REDIS_PREFIX + b"detector:status", b"acquiring")
        engine.hset(REDIS_PREFIX + b"run:104729", [
            (b"beam", b"pp"), (b"energy_tev", b"13.6"),
            (b"luminosity", b"1.8e34"),
        ])
        engine.lpush(REDIS_PREFIX + b"trigger:queue", [
            b"evt-0001", b"evt-0002", b"evt-0003",
        ])
        engine.sadd(REDIS_PREFIX + b"tags", [b"higgs", b"gravity", b"neutrino"])
        engine.zadd(REDIS_PREFIX + b"luminosity", [
            (100.0, b"ATLAS"), (92.0, b"CMS"), (18.0, b"LHCb"),
        ])
        engine.xadd(REDIS_PREFIX + b"events", [
            (b"event", b"collision"), (b"channel", "H→γγ".encode("utf-8")),
        ])
        return "6 个 demo:* 键：探测器状态 / 运行参数 / 触发队列 / 标签 / 亮度榜 / 事件流", 6
    finally:
        conn.close()


def _redis_clear(middleware):
    path = _path(middleware, "redis.db")
    if not os.path.exists(path):
        return "没有 redis.db，无需清理", 0
    conn, engine = _redis(middleware)
    try:
        keys = engine.keys(REDIS_PREFIX + b"*")
        if keys:
            engine.delete(*keys)
        return f"删除 {len(keys)} 个 demo:* 键", len(keys)
    finally:
        conn.close()


# ---------------------------------------------------------------- MongoDB


def _mongo_seed(middleware):
    _mongo_clear(middleware)
    engine = MongoEngine(_path(middleware, "mongodb.db"))
    try:
        engine.insert("demo", "particles", [
            {"name": "电子", "symbol": "e-", "kind": "lepton",
             "mass_MeV": 0.511, "charge": -1, "spin": 0.5},
            {"name": "μ 子", "symbol": "μ-", "kind": "lepton",
             "mass_MeV": 105.66, "charge": -1, "spin": 0.5},
            {"name": "顶夸克", "symbol": "t", "kind": "quark",
             "mass_MeV": 172_700, "charge": 0.667, "spin": 0.5},
        ])
        engine.insert("demo", "notes", [
            {"title": "示例数据说明",
             "body": "这些文档由控制台示例数据写入，内容取自现代物理的公开常识。",
             "tags": ["demo", "physics"]},
        ])
        return "demo 库：particles 3 条、notes 1 条", 4
    finally:
        engine.close()


def _mongo_clear(middleware):
    path = _path(middleware, "mongodb.db")
    if not os.path.exists(path):
        return "没有 mongodb.db，无需清理", 0
    engine = MongoEngine(path)
    try:
        collections = engine.list_collections("demo", name_only=True) \
            if hasattr(engine, "list_collections") else []
        dropped = engine.drop_database("demo")
        return f"删除 demo 库（{len(collections)} 个集合）", len(collections) if dropped else 0
    finally:
        engine.close()


# ---------------------------------------------------------------- Elasticsearch


def _es_seed(middleware):
    _es_clear(middleware)
    store = EsStore(_path(middleware, "es.db"))
    try:
        store.create_index(ES_INDEX, settings={"number_of_replicas": 0})
        docs = [
            ("note-1", {"title": "希格斯玻色子的发现",
                        "body": "2012 年 ATLAS 与 CMS 在大型强子对撞机上观测到质量约 125 GeV 的新玻色子。",
                        "tags": ["demo", "higgs", "lhc"], "level": "info"}),
            ("note-2", {"title": "引力波的首次直接探测",
                        "body": "LIGO 于 2015 年 9 月 14 日探测到双黑洞并合事件 GW150914。",
                        "tags": ["demo", "ligo", "gravity"], "level": "info"}),
            ("note-3", {"title": "示例数据可以随时清理",
                        "body": "右上角「清空示例数据」只删除 demo-notes 索引。",
                        "tags": ["demo"], "level": "notice"}),
        ]
        for doc_id, source in docs:
            store.put_doc(ES_INDEX, doc_id, source)
        return f"索引 {ES_INDEX}：3 条文档（0 副本，健康 green）", len(docs)
    finally:
        store.close()


def _es_clear(middleware):
    path = _path(middleware, "es.db")
    if not os.path.exists(path):
        return "没有 es.db，无需清理", 0
    store = EsStore(path)
    try:
        if not store.index_exists(ES_INDEX):
            return "没有 demo-notes 索引，无需清理", 0
        store.delete_index(ES_INDEX)
        return f"删除索引 {ES_INDEX}", 1
    finally:
        store.close()


# ---------------------------------------------------------------- Neo4j


def _neo4j_seed(middleware):
    _neo4j_clear(middleware)
    engine = GraphEngine(_path(middleware, "neo4j.db"))
    try:
        nodes = {}
        particles = [
            ("希格斯玻色子", {"name": "希格斯玻色子", "symbol": "H",
                          "mass_GeV": 125.25, "spin": 0}),
            ("顶夸克", {"name": "顶夸克", "symbol": "t",
                     "mass_GeV": 172.7, "spin": 0.5}),
            ("光子", {"name": "光子", "symbol": "γ",
                    "mass_GeV": 0, "spin": 1}),
        ]
        for name, props in particles:
            nodes[name] = engine.create_node([NEO_LABEL, "Particle"], props)
        atlas = engine.create_node(
            [NEO_LABEL, "Experiment"],
            {"name": "ATLAS", "facility": "LHC", "started": 2008})
        ligo = engine.create_node(
            [NEO_LABEL, "Experiment"],
            {"name": "LIGO", "facility": "LIGO Hanford", "started": 2015})
        event = engine.create_node(
            [NEO_LABEL, "Event"],
            {"name": "GW150914", "date": "2015-09-14", "type": "双黑洞并合"})
        engine.create_rel(atlas.id, nodes["希格斯玻色子"].id, "OBSERVED",
                          {"year": 2012})
        engine.create_rel(nodes["希格斯玻色子"].id, nodes["光子"].id,
                          "DECAYS_TO", {"channel": "H→γγ"})
        engine.create_rel(nodes["顶夸克"].id, nodes["希格斯玻色子"].id,
                          "COUPLES_TO", {"coupling": "Yukawa"})
        engine.create_rel(ligo.id, event.id, "DETECTED", {"strain": 1.0e-21})
        return "6 个 Demo 节点、4 条关系（Particle / Experiment / Event）", 10
    finally:
        engine.close()


def _neo4j_clear(middleware):
    path = _path(middleware, "neo4j.db")
    if not os.path.exists(path):
        return "没有 neo4j.db，无需清理", 0
    engine = GraphEngine(path)
    try:
        nodes = engine.all_nodes([NEO_LABEL])
        for node in nodes:
            engine.delete_node(node.id, detach=True)
        return f"删除 {len(nodes)} 个 Demo 节点及其关系", len(nodes)
    finally:
        engine.close()


# ---------------------------------------------------------------- PostgreSQL (pgwire)


def _pgwire_seed(middleware):
    _pgwire_clear(middleware)
    conn = _sqlite(_path(middleware, "pgwire.db"))
    try:
        conn.execute(
            "CREATE TABLE demo_particles ("
            "id INTEGER PRIMARY KEY, name TEXT NOT NULL, symbol TEXT, kind TEXT, "
            "mass_MeV REAL, charge REAL)")
        conn.executemany(
            "INSERT INTO demo_particles(id, name, symbol, kind, mass_MeV, charge) "
            "VALUES(?, ?, ?, ?, ?, ?)",
            [(1, "电子", "e-", "lepton", 0.511, -1),
             (2, "μ 子", "μ-", "lepton", 105.66, -1),
             (3, "质子", "p+", "baryon", 938.272, 1)])
        return "表 demo_particles：3 行", 3
    finally:
        conn.close()


def _pgwire_clear(middleware):
    path = _path(middleware, "pgwire.db")
    if not os.path.exists(path):
        return "没有 pgwire.db，无需清理", 0
    conn = _sqlite(path)
    try:
        dropped = []
        for table in (PG_TABLE, *LEGACY_PG_TABLES):
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (table,)).fetchone()
            if exists:
                conn.execute(f'DROP TABLE IF EXISTS "{table}"')
                dropped.append(table)
        if not dropped:
            return "没有示例表，无需清理", 0
        return f"删除表 {', '.join(dropped)}", len(dropped)
    finally:
        conn.close()


# ---------------------------------------------------------------- MySQL


def _mysql_seed_file(middleware, service: str):
    _mysql_clear_file(middleware, service)
    conn = _sqlite(_path(middleware, f"{service}.db"))
    try:
        conn.execute(
            "CREATE TABLE demo_users ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "name TEXT NOT NULL, email TEXT, "
            "created TEXT DEFAULT CURRENT_TIMESTAMP)")
        conn.executemany(
            "INSERT INTO demo_users(name, email) VALUES(?, ?)",
            [("张三", "zhang@example.com"),
             ("李四", "li@example.com"),
             ("王五", "wang@example.com")])
        return f"表 demo_users：3 行（{service}）", 3
    finally:
        conn.close()


def _mysql57_seed(middleware):
    return _mysql_seed_file(middleware, "mysql57")


def _mysql80_seed(middleware):
    return _mysql_seed_file(middleware, "mysql80")


def _mysql_clear_file(middleware, service: str):
    path = _path(middleware, f"{service}.db")
    if not os.path.exists(path):
        return f"没有 {service}.db，无需清理", 0
    conn = _sqlite(path)
    try:
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (MYSQL_TABLE,)).fetchone()
        if not exists:
            return "没有示例表，无需清理", 0
        conn.execute(f'DROP TABLE IF EXISTS "{MYSQL_TABLE}"')
        return f"删除表 {MYSQL_TABLE}（{service}）", 1
    finally:
        conn.close()


def _mysql57_clear(middleware):
    return _mysql_clear_file(middleware, "mysql57")


def _mysql80_clear(middleware):
    return _mysql_clear_file(middleware, "mysql80")


# ---------------------------------------------------------------- Qdrant (vector)


def _vector_seed(middleware):
    _vector_clear(middleware)
    engine = VectorEngine(_path(middleware, "vector.db"))
    try:
        engine.create_collection(VECTOR_COLLECTION, 4, "Cosine")
        engine.upsert(VECTOR_COLLECTION, [
            {"id": 1, "vector": [1.0, 0.0, 0.0, 0.0],
             "payload": {"name": "希格斯机制", "topic": "粒子物理", "note": "对称性自发破缺"}},
            {"id": 2, "vector": [0.9, 0.1, 0.0, 0.0],
             "payload": {"name": "量子纠缠", "topic": "量子信息", "note": "贝尔不等式"}},
            {"id": 3, "vector": [0.0, 1.0, 0.0, 0.0],
             "payload": {"name": "引力波", "topic": "广义相对论", "note": "时空涟漪"}},
            {"id": 4, "vector": [0.0, 0.0, 1.0, 0.0],
             "payload": {"name": "暗物质", "topic": "宇宙学", "note": "星系旋转曲线"}},
        ])
        return f"collection {VECTOR_COLLECTION}：4 个点（4 维 Cosine）", 4
    finally:
        engine.close()


def _vector_clear(middleware):
    path = _path(middleware, "vector.db")
    if not os.path.exists(path):
        return "没有 vector.db，无需清理", 0
    engine = VectorEngine(path)
    try:
        dropped = []
        for name in (VECTOR_COLLECTION, *LEGACY_VECTOR_COLLECTIONS):
            if engine.collection_exists(name):
                engine.delete_collection(name)
                dropped.append(name)
        if not dropped:
            return "没有示例 collection，无需清理", 0
        return f"删除 collection {', '.join(dropped)}", len(dropped)
    finally:
        engine.close()


# ---------------------------------------------------------------- S3


def _s3_seed(middleware):
    _s3_clear(middleware)
    engine = S3Engine(_path(middleware, "s3.db"))
    try:
        engine.create_bucket(S3_BUCKET, "us-east-1")
        files = {
            "samples/higgs-event.json": (
                '{"event":"H→γγ","mass_GeV":125.25,"detector":"ATLAS"}\n'
            ).encode("utf-8"),
            "samples/gw150914.txt": (
                "GW150914 双黑洞并合\n应变峰值约 1.0e-21\n"
            ).encode("utf-8"),
            "samples/notes.md": ("# 示例数据\n\n- 这个桶由控制台示例数据创建，内容取自现代物理\n"
                                 "- 清理时只删除 demo-bucket\n").encode("utf-8"),
        }
        for key, data in files.items():
            engine.put_object(S3_BUCKET, key, data, {
                "content-type": "text/plain; charset=utf-8",
            })
        return f"桶 {S3_BUCKET}：3 个对象（samples/）", len(files)
    finally:
        engine.close()


def _s3_clear(middleware):
    path = _path(middleware, "s3.db")
    if not os.path.exists(path):
        return "没有 s3.db，无需清理", 0
    engine = S3Engine(path)
    try:
        buckets = {item["name"] for item in engine.list_buckets()}
        if S3_BUCKET not in buckets:
            return f"没有 {S3_BUCKET} 桶，无需清理", 0
        keys = engine.list_keys(S3_BUCKET)
        for item in keys:
            engine.delete_object(S3_BUCKET, item["key"])
        engine.delete_bucket(S3_BUCKET)
        return f"删除桶 {S3_BUCKET}（{len(keys)} 个对象）", len(keys) + 1
    finally:
        engine.close()


# ---------------------------------------------------------------- Kafka


def _kafka_seed(middleware):
    _kafka_clear(middleware)
    engine = KafkaEngine(_path(middleware, "kafka.db"))
    try:
        engine.create_topic(KAFKA_TOPIC, partitions=2)
        now = int(time.time() * 1000)
        records = [
            (0, b"evt-0001",
             '{"channel":"H→γγ","energyGeV":125.25,"status":"reconstructed"}'.encode("utf-8")),
            (0, b"evt-0002",
             '{"channel":"H→4l","energyGeV":124.90,"status":"reconstructed"}'.encode("utf-8")),
            (1, b"evt-0003",
             '{"channel":"ttbar","energyGeV":172.50,"status":"triggered"}'.encode("utf-8")),
            (1, b"evt-0004",
             '{"channel":"Z→μμ","energyGeV":91.19,"status":"reconstructed"}'.encode("utf-8")),
            (0, b"evt-0005",
             '{"channel":"H→bb","energyGeV":125.10,"status":"triggered"}'.encode("utf-8")),
        ]
        for index, (partition, key, value) in enumerate(records):
            engine.append(KAFKA_TOPIC, partition, [
                Record(timestamp=now + index, key=key, value=value)])
        return f"topic {KAFKA_TOPIC}：2 分区、{len(records)} 条对撞事件", len(records)
    finally:
        engine.close()


def _kafka_clear(middleware):
    path = _path(middleware, "kafka.db")
    if not os.path.exists(path):
        return "没有 kafka.db，无需清理", 0
    engine = KafkaEngine(path)
    try:
        if not engine.topic_exists(KAFKA_TOPIC):
            return f"没有 {KAFKA_TOPIC} topic，无需清理", 0
        engine.delete_topic(KAFKA_TOPIC)
        try:
            engine.delete_group_offsets(["demo-consumer"])
        except Exception:  # noqa: BLE001 - 消费组不存在不影响清理
            pass
        return f"删除 topic {KAFKA_TOPIC}", 1
    finally:
        engine.close()


# ---------------------------------------------------------------- MQTT


def _mqtt_seed(middleware):
    _mqtt_clear(middleware)
    engine = MqttEngine(_path(middleware, "mqtt.db"), reset_connected=False)
    try:
        engine.retained_put(MQTT_TOPICS[0], b"acquiring", 0)
        engine.retained_put(MQTT_TOPICS[1], b"1.9", 1)
        engine.retained_put(MQTT_TOPICS[2],
                            "示例数据：LHC 束流状态正常".encode("utf-8"), 0)
        engine.begin_session(MQTT_CLIENT, clean=False)
        engine.save_subscription(MQTT_CLIENT, "demo/#", 1)
        engine.mark_disconnected(MQTT_CLIENT)
        return "3 条 retained 消息 + 1 个持久会话（demo/#）", 4
    finally:
        engine.close()


def _mqtt_clear(middleware):
    path = _path(middleware, "mqtt.db")
    if not os.path.exists(path):
        return "没有 mqtt.db，无需清理", 0
    engine = MqttEngine(path, reset_connected=False)
    try:
        for topic in (*MQTT_TOPICS, *LEGACY_MQTT_TOPICS):
            engine.retained_delete(topic)
        engine.begin_session(MQTT_CLIENT, clean=True)
        engine.end_session(MQTT_CLIENT, clean=True)
        return "删除 3 条 retained 消息与 demo-console 会话", 4
    finally:
        engine.close()


# ---------------------------------------------------------------- Nacos


def _nacos_seed(middleware):
    _nacos_clear(middleware)
    engine = NacosEngine(_path(middleware, "nacos.db"))
    try:
        engine.create_service("", NACOS_GROUP, NACOS_SERVICE,
                              ephemeral=False,
                              metadata={"source": "demo", "detector": "ATLAS"})
        engine.register_instance(
            "", NACOS_GROUP, NACOS_SERVICE, "127.0.0.1", 18081,
            cluster="DEFAULT", weight=1.0, enabled=True, healthy=True,
            ephemeral=False, metadata={"version": "1.0.0", "role": "reader"})
        engine.register_instance(
            "", NACOS_GROUP, NACOS_SERVICE, "127.0.0.1", 18082,
            cluster="DEFAULT", weight=1.0, enabled=True, healthy=True,
            ephemeral=False, metadata={"version": "1.0.1", "role": "writer"})
        engine.publish_config(
            "", NACOS_GROUP, NACOS_DATA_ID,
            "app.name=demo-detector\napp.owner=SQLiteAnything\n"
            "detector=ATLAS\nbeam_energy_tev=13.6\nfeature.demo=true\n",
            type_="properties", app_name="demo", tags="demo",
            src_user="console", src_ip="127.0.0.1")
        return "服务 demo-service（2 个持久实例）+ 配置 demo.properties", 4
    finally:
        engine.close()


def _nacos_clear(middleware):
    path = _path(middleware, "nacos.db")
    if not os.path.exists(path):
        return "没有 nacos.db，无需清理", 0
    engine = NacosEngine(path)
    try:
        removed = 0
        config = engine.get_config("", NACOS_GROUP, NACOS_DATA_ID)
        if config is not None:
            engine.delete_config("", NACOS_GROUP, NACOS_DATA_ID,
                                 src_user="console")
            removed += 1
        instances = engine.list_instances("", NACOS_GROUP, NACOS_SERVICE)
        for item in instances:
            engine.delete_instance("", NACOS_GROUP, NACOS_SERVICE,
                                   item["ip"], item["port"])
            removed += 1
        if engine.get_service("", NACOS_GROUP, NACOS_SERVICE) is not None:
            engine.delete_service("", NACOS_GROUP, NACOS_SERVICE)
            removed += 1
        return f"删除 demo-service 与 demo.properties（{removed} 项）", removed
    finally:
        engine.close()


_SEEDERS = {
    "redis": _redis_seed,
    "mongo": _mongo_seed,
    "es": _es_seed,
    "neo4j": _neo4j_seed,
    "pgwire": _pgwire_seed,
    "mysql57": _mysql57_seed,
    "mysql80": _mysql80_seed,
    "vector": _vector_seed,
    "s3": _s3_seed,
    "kafka": _kafka_seed,
    "mqtt": _mqtt_seed,
    "nacos": _nacos_seed,
}

_CLEARERS = {
    "redis": _redis_clear,
    "mongo": _mongo_clear,
    "es": _es_clear,
    "neo4j": _neo4j_clear,
    "pgwire": _pgwire_clear,
    "mysql57": _mysql57_clear,
    "mysql80": _mysql80_clear,
    "vector": _vector_clear,
    "s3": _s3_clear,
    "kafka": _kafka_clear,
    "mqtt": _mqtt_clear,
    "nacos": _nacos_clear,
}
