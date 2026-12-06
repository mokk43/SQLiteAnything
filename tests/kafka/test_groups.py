"""``server.kafka.groups`` 用例：join/sync 状态机、代际、超时、offset。"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server.kafka.engine import KafkaEngine
from server.kafka.errors import (GROUP_ID_NOT_FOUND, ILLEGAL_GENERATION,
                                 INCONSISTENT_GROUP_PROTOCOL,
                                 INVALID_SESSION_TIMEOUT, REBALANCE_IN_PROGRESS,
                                 UNKNOWN_MEMBER_ID)
from server.kafka.groups import (COMPLETING, EMPTY, PREPARING, STABLE,
                                 GroupCoordinator)

PROTOCOLS = [("range", b"meta")]


class _GroupCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_kafka_groups_")
        self.engine = KafkaEngine(os.path.join(self.tmp, "kafka.db"))
        self.engine.create_topic("t", 2)
        self.groups = GroupCoordinator(self.engine, rebalance_timeout_cap_ms=3000)

    def tearDown(self):
        self.groups.close()
        self.engine.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def join(self, member_id="", group="g", session=6000, rebalance=3000,
             protocols=PROTOCOLS, client="c", protocol_type="consumer"):
        return self.groups.join(group, member_id, client, "127.0.0.1", session,
                                rebalance, protocol_type, protocols)

    def join_thread(self, member_id="", group="g", **kwargs):
        box = {}

        def target():
            box["result"] = self.join(member_id, group, **kwargs)

        thread = threading.Thread(target=target)
        thread.start()
        return thread, box

    def member(self, group_id, member_id):
        return self.groups._groups[group_id].members[member_id]

    def join_two(self, group_id="g", **kwargs):
        """两个成员先后 join，并把落后的成员追到当前代际；返回 Group。"""
        thread_a, _box_a = self.join_thread(client="a", group=group_id, **kwargs)
        thread_b, _box_b = self.join_thread(client="b", group=group_id, **kwargs)
        thread_a.join(5)
        thread_b.join(5)
        group = self.groups._groups[group_id]
        for member_id in list(group.members):
            member = group.members[member_id]
            if member.last_generation < group.generation:
                self.join(member_id, group_id, **kwargs)
        return group


class JoinTest(_GroupCase):
    def test_single_member(self):
        result = self.join()
        self.assertEqual(result["error_code"], 0)
        self.assertEqual(result["generation_id"], 1)
        self.assertEqual(result["leader_id"], result["member_id"])
        self.assertEqual(len(result["members"]), 1)
        self.assertEqual(self.groups._groups["g"].state, COMPLETING)

    def test_empty_member_id_generated(self):
        result = self.join()
        self.assertTrue(result["member_id"].startswith("c-"))

    def test_rejoin_starts_new_generation(self):
        first = self.join()
        self.groups.sync("g", first["generation_id"], first["member_id"], [])
        second = self.join(first["member_id"])
        self.assertEqual(second["generation_id"], first["generation_id"] + 1)
        self.assertEqual(second["member_id"], first["member_id"])

    def test_invalid_session_timeout(self):
        result = self.join(session=100)
        self.assertEqual(result["error_code"], INVALID_SESSION_TIMEOUT)

    def test_invalid_group_id(self):
        result = self.groups.join("", "", "c", "h", 6000, 3000, "consumer", PROTOCOLS)
        self.assertEqual(result["error_code"], 24)

    def test_inconsistent_protocol_type(self):
        self.join(protocol_type="consumer")
        result = self.groups.join("g", "", "c", "h", 6000, 3000, "connect", PROTOCOLS)
        self.assertEqual(result["error_code"], INCONSISTENT_GROUP_PROTOCOL)

    def test_two_members_join_concurrently(self):
        group = self.join_two()
        self.assertEqual(len(group.members), 2)
        self.assertGreaterEqual(group.generation, 1)
        self.assertIn(group.leader_id, group.members)
        self.assertEqual(group.state, COMPLETING)

    def test_join_after_stable_reuses_or_bumps_generation(self):
        first = self.join()
        group = self.groups._groups["g"]
        self.groups.sync("g", first["generation_id"], first["member_id"], [])
        second = self.join(client="b")
        self.assertEqual(len(group.members), 2)
        self.assertGreater(second["generation_id"], first["generation_id"])


class SyncTest(_GroupCase):
    def _two_members(self):
        group = self.join_two(rebalance=1000)
        members = list(group.members)
        leader = group.leader_id
        follower = next(mid for mid in members if mid != leader)
        return group.generation, leader, follower

    def test_leader_sync_then_follower(self):
        generation, leader, follower = self._two_members()
        result = self.groups.sync("g", generation, leader,
                                  [(leader, b"L"), (follower, b"F")])
        self.assertEqual(result["error_code"], 0)
        self.assertEqual(self.groups._groups["g"].state, STABLE)
        follower_result = self.groups.sync("g", generation, follower, [])
        self.assertEqual(follower_result, {"error_code": 0, "assignment": b"F"})

    def test_follower_waits_for_leader(self):
        generation, leader, follower = self._two_members()
        box = {}

        def target():
            box["result"] = self.groups.sync("g", generation, follower, [])

        thread = threading.Thread(target=target)
        thread.start()
        time.sleep(0.2)
        self.assertTrue(thread.is_alive())
        self.groups.sync("g", generation, leader, [(follower, b"waited")])
        thread.join(3)
        self.assertEqual(box["result"]["assignment"], b"waited")

    def test_follower_sync_timeout(self):
        generation, leader, follower = self._two_members()
        started = time.monotonic()
        result = self.groups.sync("g", generation, follower, [])
        self.assertEqual(result["error_code"], REBALANCE_IN_PROGRESS)
        self.assertLess(time.monotonic() - started, 2.5)

    def test_sync_unknown_member(self):
        self.join()
        result = self.groups.sync("g", 1, "nope", [])
        self.assertEqual(result["error_code"], UNKNOWN_MEMBER_ID)

    def test_sync_bad_generation(self):
        member = self.join()
        result = self.groups.sync("g", 99, member["member_id"], [])
        self.assertEqual(result["error_code"], ILLEGAL_GENERATION)


class HeartbeatTest(_GroupCase):
    def _stable(self):
        leader = self.join()
        self.groups.sync("g", leader["generation_id"], leader["member_id"], [])
        return leader

    def test_ok(self):
        leader = self._stable()
        self.assertEqual(self.groups.heartbeat("g", leader["generation_id"],
                                               leader["member_id"]), 0)

    def test_unknown_member(self):
        self.assertEqual(self.groups.heartbeat("g", 1, "nope"), UNKNOWN_MEMBER_ID)

    def test_bad_generation(self):
        leader = self._stable()
        self.assertEqual(self.groups.heartbeat("g", 99, leader["member_id"]),
                         ILLEGAL_GENERATION)

    def test_rebalance_in_progress(self):
        leader = self.join()
        self.assertEqual(self.groups.heartbeat("g", leader["generation_id"],
                                               leader["member_id"]),
                         0)

    def test_heartbeat_during_preparing(self):
        leader = self.join()
        self.groups._groups["g"].state = PREPARING
        self.assertEqual(self.groups.heartbeat("g", leader["generation_id"],
                                               leader["member_id"]),
                         REBALANCE_IN_PROGRESS)

    def test_session_expiry_triggers_rebalance(self):
        leader = self._stable()
        member = self.member("g", leader["member_id"])
        member.last_seen -= 10  # 会话超时 6 秒
        self.groups.expire()
        group = self.groups._groups["g"]
        self.assertEqual(group.state, EMPTY)
        self.assertEqual(self.groups.heartbeat("g", 1, leader["member_id"]),
                         UNKNOWN_MEMBER_ID)


class LeaveTest(_GroupCase):
    def test_leave_last_member(self):
        leader = self.join()
        self.assertEqual(self.groups.leave("g", leader["member_id"]), 0)
        self.assertEqual(self.groups._groups["g"].state, EMPTY)

    def test_leave_unknown(self):
        self.assertEqual(self.groups.leave("g", "nope"), UNKNOWN_MEMBER_ID)

    def test_leave_triggers_rejoin(self):
        group = self.join_two(rebalance=1000)
        generation = group.generation
        leader = group.leader_id
        follower = next(mid for mid in group.members if mid != leader)
        self.groups.sync("g", generation, leader,
                         [(leader, b"A"), (follower, b"B")])
        self.assertEqual(self.groups.leave("g", follower), 0)
        self.assertEqual(self.groups.heartbeat("g", generation, leader),
                         ILLEGAL_GENERATION)
        result = self.join(leader)
        self.assertEqual(result["generation_id"], self.groups._groups["g"].generation)
        self.assertEqual(result["leader_id"], leader)


class OffsetTest(_GroupCase):
    def test_commit_and_fetch(self):
        self.groups.commit_offsets("g", [("t", 0, 42, "meta"), ("t", 1, 7, "")])
        offsets = self.groups.fetch_offsets("g", [("t", 0), ("t", 1), ("t", 2)])
        self.assertEqual(offsets[("t", 0)], (42, "meta"))
        self.assertEqual(offsets[("t", 1)], (7, ""))
        self.assertNotIn(("t", 2), offsets)

    def test_commit_overwrites(self):
        self.groups.commit_offsets("g", [("t", 0, 1, "")])
        self.groups.commit_offsets("g", [("t", 0, 2, "x")])
        self.assertEqual(self.groups.fetch_offsets("g", [("t", 0)])[("t", 0)], (2, "x"))

    def test_offsets_survive_restart(self):
        self.groups.commit_offsets("g", [("t", 0, 9, "")])
        self.groups.close()
        self.groups = GroupCoordinator(self.engine)
        self.assertEqual(self.groups.fetch_offsets("g", [("t", 0)])[("t", 0)], (9, ""))

    def test_delete_group_offsets(self):
        self.groups.commit_offsets("g", [("t", 0, 9, "")])
        result = self.groups.delete_groups(["g", "missing"])
        self.assertEqual(result["g"], 0)
        self.assertEqual(result["missing"], GROUP_ID_NOT_FOUND)
        self.assertEqual(self.groups.fetch_offsets("g", [("t", 0)]), {})


class DescribeTest(_GroupCase):
    def test_describe_active_and_dead(self):
        leader = self.join()
        self.groups.sync("g", leader["generation_id"], leader["member_id"],
                         [(leader["member_id"], b"A")])
        described = self.groups.describe(["g", "missing"])
        self.assertEqual(described[0]["state"], STABLE)
        self.assertEqual(described[0]["protocol_name"], "range")
        self.assertEqual(described[0]["members"][0]["assignment"], b"A")
        self.assertEqual(described[1]["state"], "Dead")

    def test_describe_offset_only_group(self):
        self.groups.commit_offsets("ghost", [("t", 0, 1, "")])
        described = self.groups.describe(["ghost"])
        self.assertEqual(described[0]["state"], EMPTY)

    def test_list_groups(self):
        self.join()
        self.groups.commit_offsets("ghost", [("t", 0, 1, "")])
        ids = [item["group_id"] for item in self.groups.list_groups()]
        self.assertEqual(ids, ["g", "ghost"])

    def test_delete_active_group(self):
        leader = self.join()
        self.assertEqual(self.groups.delete_groups(["g"])["g"], 0)
        self.assertEqual(self.groups.list_groups(), [])
        self.assertEqual(self.groups.heartbeat("g", leader["generation_id"],
                                               leader["member_id"]), UNKNOWN_MEMBER_ID)


if __name__ == "__main__":
    unittest.main()
