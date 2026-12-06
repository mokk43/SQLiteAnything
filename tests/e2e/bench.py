#!/usr/bin/env python
"""E2E 性能基准：SQLiteAnything 五个端口 vs 真实单节点中间件。

用途：给「功能与性能接近度」结论提供可复现数据，不作为 unittest 用例被 discover
（文件名不带 ``test_`` 前缀）。

口径：

- **同一台机器、同一套官方客户端、同一份负载**；每线程一个独立客户端，
  分别测「单线程延迟」与「8 线程吞吐」，报告 ops/s 与 p50/p95/p99；
- SQLiteAnything 全部由 ``python main.py serve`` 子进程提供（临时 ``--data``，``--no-log``）；
- **真实对照**只对 Redis 做（本机装了 Redis 3.0.504，能同机对打）；
  Mongo/ES/Neo4j/S3 没有本地真实实例，报告里只用本脚本实测，量级对照引用公开基准并标注；
- 预热若干次再计时；数据集规模写在 scenario 名里；失败场景记 error 继续跑。

运行::

    python tests/e2e/bench.py                       # 全量，打印 Markdown 表
    python tests/e2e/bench.py --json out.json       # 同时落 JSON
    python tests/e2e/bench.py --skip-real-redis     # 不跑真实 Redis 对照
    python tests/e2e/bench.py --quick               # 快速档（迭代数减半，只用于冒烟）
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import random
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from tests.e2e.harness import (  # noqa: E402
    ServeProcess, free_port, remove_tree, unique, wait_ready,
)

KB = 1024
MB = 1024 * 1024

#: 真实 Redis 可执行文件（Windows 版；没有就跳过对照）
REDIS_SERVER = r"C:\Program Files\Redis\redis-server.exe"


# ---------------------------------------------------------------- 度量


@dataclass
class Sample:
    middleware: str
    scenario: str
    target: str
    threads: int
    ops: int
    seconds: float
    latencies: list[float] = field(repr=False, default_factory=list)
    error: str | None = None

    @property
    def ops_per_sec(self) -> float:
        return self.ops / self.seconds if self.seconds > 0 else 0.0

    def pct(self, q: float) -> float:
        if not self.latencies:
            return 0.0
        ordered = sorted(self.latencies)
        index = min(len(ordered) - 1, max(0, int(round((len(ordered) - 1) * q))))
        return ordered[index]

    def row(self) -> dict:
        return {
            "middleware": self.middleware,
            "scenario": self.scenario,
            "target": self.target,
            "threads": self.threads,
            "ops": self.ops,
            "seconds": round(self.seconds, 3),
            "ops_per_sec": round(self.ops_per_sec, 1),
            "mean_ms": round(statistics.fmean(self.latencies), 3) if self.latencies else 0.0,
            "p50_ms": round(self.pct(0.50), 3),
            "p95_ms": round(self.pct(0.95), 3),
            "p99_ms": round(self.pct(0.99), 3),
            "error": self.error,
        }


def log(message: str) -> None:
    """进度打到 stderr：长基准跑起来能看到卡在哪个场景。"""
    print(f"[bench] {message}", file=sys.stderr, flush=True)


def measure(middleware: str, scenario: str, target: str, factory,
            ops: int, warmup: int = 10, threads: int = 1) -> Sample:
    """跑一个场景：``factory()`` 每线程返回 ``fn(i)``（i 是该线程内的序号）。"""
    log(f"开始 {target}/{middleware}/{scenario}（{ops} ops, {threads} 线程）")
    if threads == 1:
        latencies: list[float] = []
        try:
            fn = factory()
            for i in range(min(warmup, max(0, ops // 10))):
                fn(i)
            started = time.perf_counter()
            for i in range(ops):
                begin = time.perf_counter()
                fn(i)
                latencies.append((time.perf_counter() - begin) * 1000.0)
            elapsed = time.perf_counter() - started
            sample = Sample(middleware, scenario, target, 1, ops, elapsed, latencies)
            log(f"完成 {target}/{middleware}/{scenario}: {sample.ops_per_sec:.0f} ops/s")
            return sample
        except Exception as exc:  # noqa: BLE001 - 基准不因单个场景失败中断
            log(f"失败 {target}/{middleware}/{scenario}: {type(exc).__name__}: {exc}")
            return Sample(middleware, scenario, target, 1, ops, 0.0, [],
                          f"{type(exc).__name__}: {exc}")

    per_thread = max(1, ops // threads)
    lock = threading.Lock()
    latencies = []
    error: list[str] = []

    def worker() -> None:
        try:
            fn = factory()
            for i in range(min(warmup, max(0, per_thread // 10))):
                fn(i)
            local: list[float] = []
            for i in range(per_thread):
                begin = time.perf_counter()
                fn(i)
                local.append((time.perf_counter() - begin) * 1000.0)
            with lock:
                latencies.extend(local)
        except Exception as exc:  # noqa: BLE001
            with lock:
                error.append(f"{type(exc).__name__}: {exc}")

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=threads) as pool:
        list(pool.map(lambda _: worker(), range(threads)))
    elapsed = time.perf_counter() - started
    sample = Sample(middleware, scenario, target, threads, per_thread * threads,
                    elapsed, latencies, "; ".join(error) or None)
    state = "失败" if sample.error else "完成"
    log(f"{state} {target}/{middleware}/{scenario}: {sample.ops_per_sec:.0f} ops/s")
    return sample


# ---------------------------------------------------------------- Redis 负载


def redis_scenarios(client_factory, target: str, quick: bool = False) -> list[Sample]:
    """Redis 负载：写/读/流水线/哈希/有序集合/扫描/自增。真实 Redis 与兼容层共用。"""
    scale = 0.5 if quick else 1.0
    samples: list[Sample] = []
    prefix = unique("bench")
    n_keys = int(10_000 * (0.1 if quick else 1.0))

    keys = [f"{prefix}:str:{i}" for i in range(n_keys)]
    hash_key = f"{prefix}:hash"
    zset_key = f"{prefix}:zset"
    counter = f"{prefix}:counter"

    client = client_factory()
    pipe = client.pipeline(transaction=False)
    for index, key in enumerate(keys):
        pipe.set(key, b"v" * 32)
        if index % 1000 == 0:
            pipe.execute()
    pipe.execute()
    pipe = client.pipeline(transaction=False)
    for index in range(n_keys):
        pipe.zadd(zset_key, {f"m{index}": index})
        if index % 1000 == 0:
            pipe.execute()
    pipe.execute()
    # 注意：Redis 3.0 的 HSET 只接受单个 field/value（多字段是 4.0 才加的），
    # 对照用的真实 Redis 是本机的 3.0.504，所以这里逐字段写，两边都兼容。
    for index in range(10):
        client.hset(hash_key, f"f{index}", f"v{index}")
    client.close()

    def one_client():
        c = client_factory()

        def set_op(i: int):
            c.set(keys[i % len(keys)], b"v" * 32)

        return set_op

    def get_client():
        c = client_factory()

        def get_op(i: int):
            c.get(keys[i % len(keys)])

        return get_op

    def pipe_client():
        c = client_factory()

        def pipe_op(i: int):
            p = c.pipeline(transaction=False)
            base = (i * 100) % len(keys)
            for offset in range(100):
                p.set(keys[(base + offset) % len(keys)], b"v" * 32)
            p.execute()

        return pipe_op

    def hset_client():
        c = client_factory()

        def hset_op(i: int):
            c.hset(hash_key, f"f{i % 10}", f"v{i}")

        return hset_op

    def hgetall_client():
        c = client_factory()

        def hgetall_op(i: int):
            c.hgetall(hash_key)

        return hgetall_op

    def zadd_client():
        c = client_factory()

        def zadd_op(i: int):
            c.zadd(zset_key, {f"m{i % n_keys}": i})

        return zadd_op

    def zrange_client():
        c = client_factory()

        def zrange_op(i: int):
            c.zrange(zset_key, 0, 9)

        return zrange_op

    def scan_client():
        c = client_factory()

        def scan_op(i: int):
            c.scan(cursor=0, match=f"{prefix}:str:*", count=1000)

        return scan_op

    def incr_client():
        c = client_factory()

        def incr_op(i: int):
            c.incr(counter)

        return incr_op

    samples.append(measure("redis", "SET 32B（单线程）", target, one_client,
                           int(5000 * scale), warmup=100))
    samples.append(measure("redis", "GET 32B（单线程）", target, get_client,
                           int(5000 * scale), warmup=100))
    samples.append(measure("redis", "SET pipeline×100（单线程）", target, pipe_client,
                           int(100 * scale), warmup=5))
    samples.append(measure("redis", "HSET（单线程）", target, hset_client,
                           int(3000 * scale), warmup=50))
    samples.append(measure("redis", "HGETALL 10 字段（单线程）", target, hgetall_client,
                           int(2000 * scale), warmup=50))
    samples.append(measure("redis", "ZADD（单线程）", target, zadd_client,
                           int(3000 * scale), warmup=50))
    # 10k 成员的 ZRANGE 会按分数排序全量成员，单次约百毫秒级，ops 必须压小
    samples.append(measure("redis", "ZRANGE top10（单线程）", target, zrange_client,
                           int(100 * scale), warmup=5))
    samples.append(measure("redis", "SCAN MATCH count=1000（单线程）", target, scan_client,
                           int(50 * scale), warmup=3))
    samples.append(measure("redis", "INCR（单线程）", target, incr_client,
                           int(3000 * scale), warmup=50))
    samples.append(measure("redis", "SET 32B（8 线程）", target, one_client,
                           int(8000 * scale), warmup=100, threads=8))
    samples.append(measure("redis", "GET 32B（8 线程）", target, get_client,
                           int(8000 * scale), warmup=100, threads=8))
    return samples


# ---------------------------------------------------------------- Mongo 负载


def mongo_scenarios(port: int, quick: bool = False) -> list[Sample]:
    import pymongo

    scale = 0.5 if quick else 1.0
    samples: list[Sample] = []
    db_name = unique("bench_mongo").replace("-", "_")
    docs_n = int(10_000 * (0.1 if quick else 1.0))

    def new_client():
        return pymongo.MongoClient(
            host="127.0.0.1", port=port, serverSelectionTimeoutMS=3000,
            connectTimeoutMS=3000, socketTimeoutMS=30000, retryWrites=False)

    client = new_client()
    coll = client[db_name]["bench"]
    coll.drop()
    batch = [{"_id": i, "name": f"用户{i}", "age": 18 + i % 60,
              "city": ["重庆", "成都", "北京", "上海"][i % 4],
              "tags": ["a", "b", "c"][: (i % 3) + 1]} for i in range(docs_n)]
    for start in range(0, len(batch), 2000):
        coll.insert_many(batch[start:start + 2000], ordered=True)
    coll.create_index([("age", 1)])
    client.close()

    def insert_client():
        c = new_client()
        collection = c[db_name]["insert"]

        def insert_op(i: int):
            collection.insert_one({"i": i, "name": f"新增{i}", "age": 20 + i % 50})

        return insert_op

    def bulk_client():
        c = new_client()
        collection = c[db_name]["bulk"]

        def bulk_op(i: int):
            collection.insert_many(
                [{"i": i * 1000 + j, "v": j} for j in range(1000)], ordered=True)

        return bulk_op

    def find_one_client():
        c = new_client()
        collection = c[db_name]["bench"]

        def find_one_op(i: int):
            collection.find_one({"_id": random.randrange(docs_n)})

        return find_one_op

    def find_filter_client():
        c = new_client()
        collection = c[db_name]["bench"]

        def find_filter_op(i: int):
            list(collection.find({"age": {"$gte": 30}, "city": "重庆"})
                 .sort("age", -1).limit(20))

        return find_filter_op

    def update_client():
        c = new_client()
        collection = c[db_name]["bench"]

        def update_op(i: int):
            collection.update_one({"_id": i % docs_n}, {"$inc": {"age": 1}})

        return update_op

    def count_client():
        c = new_client()
        collection = c[db_name]["bench"]

        def count_op(i: int):
            collection.count_documents({"age": {"$gte": 30}})

        return count_op

    def agg_client():
        c = new_client()
        collection = c[db_name]["bench"]

        def agg_op(i: int):
            list(collection.aggregate([
                {"$group": {"_id": "$city", "n": {"$sum": 1}, "avg": {"$avg": "$age"}}},
                {"$sort": {"n": -1}},
            ]))

        return agg_op

    samples.append(measure("mongo", "insert_one 小文档（单线程）", "sqliteany",
                           insert_client, int(2000 * scale), warmup=50))
    samples.append(measure("mongo", "insert_many 1000 条/批（单线程）", "sqliteany",
                           bulk_client, int(10 * scale), warmup=1))
    samples.append(measure("mongo", "find_one by _id（单线程）", "sqliteany",
                           find_one_client, int(5000 * scale), warmup=100))
    samples.append(measure("mongo", "find 条件+排序+limit20（单线程）", "sqliteany",
                           find_filter_client, int(60 * scale), warmup=5))
    samples.append(measure("mongo", "update_one（单线程）", "sqliteany",
                           update_client, int(2000 * scale), warmup=50))
    samples.append(measure("mongo", "count_documents 全扫（单线程）", "sqliteany",
                           count_client, int(50 * scale) + 1, warmup=2))
    samples.append(measure("mongo", "aggregate $group（单线程）", "sqliteany",
                           agg_client, int(50 * scale) + 1, warmup=2))
    samples.append(measure("mongo", "find_one by _id（8 线程）", "sqliteany",
                           find_one_client, int(8000 * scale), warmup=100, threads=8))
    return samples


# ---------------------------------------------------------------- ES 负载


def es_scenarios(port: int, quick: bool = False) -> list[Sample]:
    import elasticsearch

    scale = 0.5 if quick else 1.0
    samples: list[Sample] = []
    index = unique("bench-es")
    docs_n = int(10_000 * (0.1 if quick else 1.0))

    def new_client():
        return elasticsearch.Elasticsearch(
            hosts=f"http://127.0.0.1:{port}", request_timeout=60,
            max_retries=0, verify_certs=False)

    client = new_client()
    client.indices.create(index=index, mappings={"properties": {
        "title": {"type": "text"}, "city": {"type": "keyword"},
        "views": {"type": "long"}, "price": {"type": "double"},
    }})
    batch = [{"title": f"标题 {i} 数据 中间件", "city": ["重庆", "成都", "北京", "上海"][i % 4],
              "views": i % 500, "price": round(i * 0.5, 2)} for i in range(docs_n)]
    for start in range(0, len(batch), 1000):
        chunk = batch[start:start + 1000]
        operations: list[dict] = []
        for offset, doc in enumerate(chunk):
            operations.append({"index": {"_index": index, "_id": str(start + offset)}})
            operations.append(doc)
        client.bulk(operations=operations, refresh=False)
    client.indices.refresh(index=index)
    client.close()

    def bulk_client():
        c = new_client()
        counter = {"n": 0}

        def bulk_op(i: int):
            base = counter["n"] = counter["n"] + 500
            operations: list[dict] = []
            for offset in range(500):
                operations.append({"index": {"_index": index, "_id": f"b{base + offset}"}})
                operations.append({"title": f"批量文档 {base + offset}", "city": "重庆",
                                   "views": offset, "price": 1.5})
            response = c.bulk(operations=operations, refresh=False)
            if response.get("errors"):
                raise RuntimeError(f"bulk errors: {response}")

        return bulk_op

    def get_client():
        c = new_client()

        def get_op(i: int):
            c.get(index=index, id=str(random.randrange(docs_n)))

        return get_op

    def search_client():
        c = new_client()

        def search_op(i: int):
            c.search(index=index, query={"match": {"title": "中间件"}},
                     size=10, sort=[{"views": "desc"}])

        return search_op

    def filter_client():
        c = new_client()

        def filter_op(i: int):
            c.search(index=index, query={"bool": {"must": [
                {"term": {"city": "重庆"}},
                {"range": {"views": {"gte": 100}}},
            ]}}, size=20)

        return filter_op

    def agg_client():
        c = new_client()

        def agg_op(i: int):
            c.search(index=index, size=0, aggs={
                "by_city": {"terms": {"field": "city", "size": 10}},
                "avg_views": {"avg": {"field": "views"}},
            })

        return agg_op

    samples.append(measure("es", "_bulk 500 条/批（单线程）", "sqliteany", bulk_client,
                           int(20 * scale), warmup=1))
    samples.append(measure("es", "GET _doc by id（单线程）", "sqliteany", get_client,
                           int(3000 * scale), warmup=50))
    samples.append(measure("es", "match 搜索 top10（单线程）", "sqliteany", search_client,
                           int(40 * scale), warmup=5))
    samples.append(measure("es", "bool+term+range 过滤（单线程）", "sqliteany", filter_client,
                           int(40 * scale), warmup=5))
    samples.append(measure("es", "terms+avg 聚合（单线程）", "sqliteany", agg_client,
                           int(20 * scale), warmup=3))
    samples.append(measure("es", "match 搜索 top10（8 线程）", "sqliteany", search_client,
                           int(60 * scale), warmup=3, threads=8))
    return samples


# ---------------------------------------------------------------- Neo4j 负载


def neo4j_scenarios(port: int, quick: bool = False) -> list[Sample]:
    import neo4j

    scale = 0.5 if quick else 1.0
    samples: list[Sample] = []
    label = "Bench" + unique("x").split("-")[-1].upper()
    rel = "KNOWS"
    nodes_n = int(5_000 * (0.1 if quick else 1.0))
    linked = max(2, int(nodes_n * 0.05))

    def new_driver():
        return neo4j.GraphDatabase.driver(
            f"bolt://127.0.0.1:{port}", auth=("neo4j", "secret"),
            connection_timeout=5, connection_acquisition_timeout=10,
            max_connection_lifetime=60)

    driver = new_driver()
    with driver.session() as session:
        session.run(f"UNWIND range(0, $n - 1) AS i CREATE (a:{label} {{i: i, "
                    f"name: 'node' + toString(i), score: i % 100}})", n=nodes_n)
        # 关系只建 5%：MATCH 无索引，一次匹配要全表扫，建太多关系会让预热变成小时级
        session.run(f"UNWIND range(0, $m - 1) AS i "
                    f"MATCH (a:{label} {{i: i}}) MATCH (b:{label} {{i: i + 1}}) "
                    f"CREATE (a)-[:{rel}]->(b)", m=linked)
    driver.close()

    def create_client():
        d = new_driver()
        session = d.session()

        def create_op(i: int):
            session.run(f"CREATE (n:{label} {{i: -1, name: $name}})", name=f"new{i}")

        return create_op

    def batch_client():
        d = new_driver()
        session = d.session()

        def batch_op(i: int):
            session.run(f"UNWIND range(0, 99) AS j CREATE (n:{label} {{i: -2, j: j}})")

        return batch_op

    def match_client():
        d = new_driver()
        session = d.session()

        def match_op(i: int):
            session.run(f"MATCH (n:{label} {{i: $i}}) RETURN n.i AS i, n.name AS name",
                        i=random.randrange(nodes_n)).single()

        return match_op

    def traversal_client():
        d = new_driver()
        session = d.session()

        def traversal_op(i: int):
            session.run(f"MATCH (a:{label} {{i: $i}})-[:{rel}]->(b:{label}) "
                        f"RETURN b.i LIMIT 10", i=random.randrange(max(1, linked - 1))).data()

        return traversal_op

    def rel_client():
        d = new_driver()
        session = d.session()

        def rel_op(i: int):
            session.run(f"MATCH (a:{label} {{i: 0}}), (b:{label} {{i: 1}}) "
                        f"CREATE (a)-[:{rel}]->(b)")

        return rel_op

    samples.append(measure("neo4j", "CREATE 单节点（单线程）", "sqliteany", create_client,
                           int(2000 * scale), warmup=50))
    samples.append(measure("neo4j", "UNWIND 批量 100 节点/事务（单线程）", "sqliteany",
                           batch_client, int(20 * scale), warmup=1))
    samples.append(measure("neo4j", "MATCH 按属性取单点（单线程）", "sqliteany", match_client,
                           int(60 * scale), warmup=5))
    samples.append(measure("neo4j", "MATCH 一跳遍历 LIMIT 10（单线程）", "sqliteany",
                           traversal_client, int(40 * scale), warmup=5))
    samples.append(measure("neo4j", "CREATE 关系（单线程）", "sqliteany", rel_client,
                           int(40 * scale), warmup=5))
    samples.append(measure("neo4j", "MATCH 取单点（8 线程）", "sqliteany", match_client,
                           int(300 * scale), warmup=20, threads=8))
    return samples


# ---------------------------------------------------------------- S3 负载


def s3_scenarios(port: int, quick: bool = False) -> list[Sample]:
    import boto3
    from botocore.config import Config

    scale = 0.5 if quick else 1.0
    samples: list[Sample] = []
    bucket = unique("bench")
    small = b"x" * (4 * KB)
    large = b"y" * MB

    def new_client():
        return boto3.client(
            "s3", endpoint_url=f"http://127.0.0.1:{port}",
            aws_access_key_id="sqliteany", aws_secret_access_key="sqliteany-secret",
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"},
                          signature_version="s3v4",
                          max_pool_connections=32,
                          retries={"max_attempts": 0},
                          connect_timeout=5, read_timeout=60))

    client = new_client()
    client.create_bucket(Bucket=bucket)
    list_n = int(1000 * (0.1 if quick else 1.0))
    for index in range(list_n):
        client.put_object(Bucket=bucket, Key=f"list/{index:04d}.txt", Body=b"v")
    client.close()

    def put_client():
        c = new_client()

        def put_op(i: int):
            c.put_object(Bucket=bucket, Key=f"small/{i % 5000}.bin", Body=small)

        return put_op

    def get_client():
        c = new_client()

        def get_op(i: int):
            c.get_object(Bucket=bucket, Key=f"small/{i % 5000}.bin")["Body"].read()

        return get_op

    def large_client():
        c = new_client()

        def large_op(i: int):
            c.put_object(Bucket=bucket, Key=f"large/{i}.bin", Body=large)

        return large_op

    def list_client():
        c = new_client()

        def list_op(i: int):
            c.list_objects_v2(Bucket=bucket, Prefix="list/", MaxKeys=1000)

        return list_op

    def head_client():
        c = new_client()

        def head_op(i: int):
            c.head_object(Bucket=bucket, Key=f"list/{i % list_n:04d}.txt")

        return head_op

    samples.append(measure("s3", "PUT 4KB（单线程）", "sqliteany", put_client,
                           int(2000 * scale), warmup=50))
    samples.append(measure("s3", "GET 4KB（单线程）", "sqliteany", get_client,
                           int(2000 * scale), warmup=50))
    samples.append(measure("s3", "PUT 1MB（单线程）", "sqliteany", large_client,
                           int(100 * scale) + 5, warmup=2))
    samples.append(measure("s3", "LIST prefix 1000 键（单线程）", "sqliteany", list_client,
                           int(50 * scale) + 2, warmup=2))
    samples.append(measure("s3", "HEAD object（单线程）", "sqliteany", head_client,
                           int(2000 * scale), warmup=50))
    samples.append(measure("s3", "PUT 4KB（8 线程）", "sqliteany", put_client,
                           int(4000 * scale), warmup=50, threads=8))
    return samples


# ---------------------------------------------------------------- 真实 Redis


def start_real_redis(tmp: str) -> tuple[subprocess.Popen, int]:
    port = free_port()
    conf = os.path.join(tmp, "redis-bench.conf")
    with open(conf, "w", encoding="utf-8") as handle:
        handle.write(
            f"port {port}\n"
            "bind 127.0.0.1\n"
            f"dir {tmp}\n"
            'save ""\n'
            "appendonly no\n"
            "daemonize no\n"
        )
    proc = subprocess.Popen(
        [REDIS_SERVER, conf], cwd=tmp,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    wait_ready("redis", port, timeout=20)
    return proc, port


# ---------------------------------------------------------------- 主流程


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="SQLiteAnything E2E 性能基准")
    parser.add_argument("--json", default=None, help="把结果写到 JSON 文件")
    parser.add_argument("--markdown", default=None, help="把 Markdown 表写到文件")
    parser.add_argument("--skip-real-redis", action="store_true",
                        help="不跑真实 Redis 对照")
    parser.add_argument("--skip", default="", help="逗号分隔，跳过某几个中间件，如 s3,neo4j")
    parser.add_argument("--quick", action="store_true", help="快速档，仅用于冒烟")
    args = parser.parse_args(argv)
    skip = {item.strip() for item in args.skip.split(",") if item.strip()}

    import psutil

    tmp = tempfile.mkdtemp(prefix="sqliteany_bench_")
    targets = {kind: free_port() for kind in ("redis", "mongo", "es", "neo4j", "s3")}
    serve = ServeProcess(targets, tmp, verbose=False)

    samples: list[Sample] = []
    meta: dict = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "host": platform.node(),
        "cpu": platform.processor(),
        "cores_logical": os.cpu_count(),
        "platform": platform.platform(),
        "python": platform.python_version(),
    }
    try:
        import elasticsearch
        import neo4j
        import pymongo
        import redis

        meta.update({
            "redis_py": getattr(redis, "__version__", "?"),
            "pymongo": getattr(pymongo, "__version__", "?"),
            "elasticsearch_py": "8.11.0",
            "neo4j_driver": getattr(neo4j, "__version__", "?"),
        })
    except Exception:  # noqa: BLE001 - 版本信息拿不到不影响基准
        pass
    try:
        import boto3
        meta["boto3"] = boto3.__version__
    except Exception:  # noqa: BLE001
        pass

    # 启动耗时：五端口单进程
    started = time.perf_counter()
    serve.start("multiport")
    meta["startup_seconds_5_ports"] = round(time.perf_counter() - started, 3)
    process = psutil.Process(serve.proc.pid)
    meta["rss_mb_after_startup"] = round(process.memory_info().rss / MB, 1)

    try:
        if "redis" not in skip:
            import redis

            def sqliteany_client():
                return redis.Redis(host="127.0.0.1", port=serve.port("redis"),
                                   socket_timeout=60, protocol=2)

            samples.extend(redis_scenarios(sqliteany_client, "sqliteany"))

            if not args.skip_real_redis and os.path.exists(REDIS_SERVER):
                redis_proc, redis_port = None, 0
                try:
                    redis_proc, redis_port = start_real_redis(tmp)
                    real_version = subprocess.run(
                        [REDIS_SERVER, "--version"], capture_output=True, text=True,
                        timeout=10).stdout.strip().splitlines()[0]
                    meta["real_redis_version"] = real_version

                    def real_client():
                        return redis.Redis(host="127.0.0.1", port=redis_port,
                                           socket_timeout=60, protocol=2)

                    # 真实 Redis 用独立的 key 前缀，避免和兼容层混在一起
                    samples.extend(redis_scenarios(real_client, "redis-real", quick=args.quick))
                finally:
                    if redis_proc is not None:
                        redis_proc.terminate()
                        try:
                            redis_proc.wait(timeout=10)
                        except subprocess.TimeoutExpired:  # pragma: no cover
                            redis_proc.kill()

        if "mongo" not in skip:
            samples.extend(mongo_scenarios(serve.port("mongo"), quick=args.quick))
        if "es" not in skip:
            samples.extend(es_scenarios(serve.port("es"), quick=args.quick))
        if "neo4j" not in skip:
            samples.extend(neo4j_scenarios(serve.port("neo4j"), quick=args.quick))
        if "s3" not in skip:
            samples.extend(s3_scenarios(serve.port("s3"), quick=args.quick))

        meta["rss_mb_after_bench"] = round(process.memory_info().rss / MB, 1)
        data_bytes = sum(
            os.path.getsize(os.path.join(tmp, name))
            for name in os.listdir(tmp) if os.path.isfile(os.path.join(tmp, name)))
        meta["data_dir_mb"] = round(data_bytes / MB, 1)
    finally:
        code = serve.stop()
        meta["serve_exit_code"] = code
        time.sleep(0.2)
        remove_tree(tmp)

    rows = [sample.row() for sample in samples]
    payload = {"meta": meta, "results": rows}

    if args.json:
        with open(args.json, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
        print(f"JSON 已写入 {args.json}")

    markdown = render_markdown(rows, meta)
    print(markdown)
    if args.markdown:
        with open(args.markdown, "w", encoding="utf-8") as handle:
            handle.write(markdown)
        print(f"Markdown 已写入 {args.markdown}")

    errors = [row for row in rows if row["error"]]
    if errors:
        print(f"\n!! {len(errors)} 个场景失败：", file=sys.stderr)
        for row in errors:
            print(f"  - {row['middleware']}/{row['scenario']}: {row['error']}", file=sys.stderr)
        return 1
    return 0


def render_markdown(rows: list[dict], meta: dict) -> str:
    lines: list[str] = []
    lines.append("# 性能基准原始数据\n")
    lines.append("## 环境\n")
    for key in ("generated_at", "platform", "python", "cores_logical",
                "startup_seconds_5_ports", "rss_mb_after_startup",
                "rss_mb_after_bench", "data_dir_mb", "real_redis_version",
                "redis_py", "pymongo", "elasticsearch_py", "neo4j_driver", "boto3"):
        if key in meta:
            lines.append(f"- {key}: {meta[key]}")
    lines.append("")

    for middleware in ("redis", "mongo", "es", "neo4j", "s3"):
        group = [row for row in rows if row["middleware"] == middleware]
        if not group:
            continue
        lines.append(f"## {middleware}\n")
        lines.append("| 场景 | 线程 | ops | ops/s | 均值 ms | p50 | p95 | p99 | 目标 |")
        lines.append("|---|---|---|---|---|---|---|---|---|")
        for row in group:
            lines.append(
                f"| {row['scenario']} | {row['threads']} | {row['ops']} | "
                f"{row['ops_per_sec']:.0f} | {row['mean_ms']} | {row['p50_ms']} | "
                f"{row['p95_ms']} | {row['p99_ms']} | {row['target']} |")
        lines.append("")

    real = {(row["middleware"], row["scenario"]): row
            for row in rows if row["target"] == "redis-real"}
    if real:
        lines.append("## Redis 同机对照（SQLiteAny vs 真实 Redis）\n")
        lines.append("| 场景 | SQLiteAny ops/s | 真实 Redis ops/s | 倍率（真实/兼容层） |")
        lines.append("|---|---|---|---|")
        for row in rows:
            if row["middleware"] != "redis" or row["target"] != "sqliteany":
                continue
            other = real.get((row["middleware"], row["scenario"]))
            if other is None or not other["ops_per_sec"]:
                continue
            ratio = other["ops_per_sec"] / row["ops_per_sec"] if row["ops_per_sec"] else 0
            lines.append(f"| {row['scenario']} | {row['ops_per_sec']:.0f} | "
                         f"{other['ops_per_sec']:.0f} | {ratio:.1f}× |")
        lines.append("")
    return "\n".join(lines)


if __name__ == "__main__":
    sys.exit(main())
