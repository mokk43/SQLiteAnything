"""引擎级用例：点数上限保护、并发写入。"""
from __future__ import annotations

import concurrent.futures
import os
import shutil
import tempfile
import unittest

from server.vector import engine as engine_module
from server.vector.engine import VectorEngine
from server.vector.errors import LimitExceeded
from tests.vector.helper import VectorTestServer


class PointCapCase(unittest.TestCase):
    """单 collection 100 万点的上限：用临时把常量改小来验证保护逻辑。"""

    def test_limit_is_enforced(self) -> None:
        tmp = tempfile.mkdtemp(prefix="sqliteany_vector_cap_")
        original = engine_module.MAX_POINTS
        engine_module.MAX_POINTS = 2
        engine = VectorEngine(os.path.join(tmp, "vector.db"))
        try:
            engine.create_collection("c", 2, "Dot")
            with self.assertRaises(LimitExceeded):
                engine.upsert("c", [
                    {"id": 1, "vector": [1, 0]},
                    {"id": 2, "vector": [1, 0]},
                    {"id": 3, "vector": [1, 0]},
                ])
            engine.upsert("c", [
                {"id": 1, "vector": [1, 0]},
                {"id": 2, "vector": [1, 0]},
            ])
            with self.assertRaises(LimitExceeded):
                engine.upsert("c", [{"id": 3, "vector": [1, 0]}])
        finally:
            engine_module.MAX_POINTS = original
            engine.close()
            shutil.rmtree(tmp, ignore_errors=True)


class ConcurrencyCase(unittest.TestCase):
    def setUp(self) -> None:
        self.srv = VectorTestServer()
        self.srv.ok("PUT", "/collections/notes",
                    {"vectors": {"size": 4, "distance": "Dot"}})

    def tearDown(self) -> None:
        self.srv.stop()

    def test_concurrent_upserts_do_not_lose_points(self) -> None:
        def write(worker: int) -> int:
            points = [
                {"id": worker * 100 + index, "vector": [float(index), 0, 0, 0],
                 "payload": {"worker": worker, "index": index}}
                for index in range(10)
            ]
            status, data = self.srv.json(
                "PUT", "/collections/notes/points?wait=true", {"points": points})
            self.assertEqual(status, 200, msg=str(data))
            return len(points)

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            written = sum(pool.map(write, range(8)))
        count = self.srv.ok("POST", "/collections/notes/points/count", {})["count"]
        self.assertEqual(written, 80)
        self.assertEqual(count, 80)


if __name__ == "__main__":
    unittest.main()
