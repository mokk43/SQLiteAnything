"""消费组协调器（单 broker 版）。

Kafka 的消费组协议是一个「服务端先攒人、再发牌」的状态机：

    EMPTY ──join──▶ PREPARING_REBALANCE ──全员到齐──▶ COMPLETING_REBALANCE
                                                              │ leader SyncGroup
                                                              ▼
                                                           STABLE
                            ▲                                 │
                            └────── join / leave / 超时 ───────┘

- **JoinGroup 会阻塞**：第一个成员发起 rebalance 后，协调器等其余成员也来 join，
  或等到 ``min(rebalance_timeout, 30s)``，然后统一回包（leader 拿全员 subscription）。
- **SyncGroup 也会阻塞**：follower 要等 leader 把分区分配提交上来；leader 提交后
  状态变 STABLE，所有人被唤醒。
- 代际（generation）每轮 +1；成员心跳带旧代际会收到 ``REBALANCE_IN_PROGRESS``，
  客户端据此重新 join。会话超时在 join/heartbeat/sync/describe 入口惰性清理。
- **组元数据只在内存**（与真 Kafka 一致：重启后成员重新 join）；committed offset
  落 SQLite，重启不丢。

所有等待都带超时，且等待期间刷新 ``last_seen``，不会把正在等 rebalance 的活成员判死。
"""
from __future__ import annotations

import threading
import time
import uuid

from .errors import (GROUP_ID_NOT_FOUND, ILLEGAL_GENERATION,
                     INCONSISTENT_GROUP_PROTOCOL, INVALID_GROUP_ID,
                     INVALID_SESSION_TIMEOUT, MAX_SESSION_TIMEOUT_MS,
                     MIN_SESSION_TIMEOUT_MS, REBALANCE_IN_PROGRESS,
                     UNKNOWN_MEMBER_ID)

__all__ = ["GroupCoordinator", "EMPTY", "PREPARING", "COMPLETING", "STABLE"]

EMPTY = "Empty"
PREPARING = "PreparingRebalance"
COMPLETING = "CompletingRebalance"
STABLE = "Stable"


class Member:
    __slots__ = ("member_id", "client_id", "client_host", "session_timeout_ms",
                 "rebalance_timeout_ms", "protocol_type", "protocols",
                 "assignment", "last_seen", "last_generation")

    def __init__(self, member_id: str, client_id: str, client_host: str,
                 session_timeout_ms: int, rebalance_timeout_ms: int) -> None:
        self.member_id = member_id
        self.client_id = client_id
        self.client_host = client_host
        self.session_timeout_ms = session_timeout_ms
        self.rebalance_timeout_ms = rebalance_timeout_ms
        self.protocol_type = "consumer"
        self.protocols: list[tuple[str, bytes]] = []
        self.assignment = b""
        self.last_seen = time.monotonic()
        self.last_generation = 0

    @property
    def protocol_map(self) -> dict[str, bytes]:
        return dict(self.protocols)


class Group:
    __slots__ = ("group_id", "generation", "state", "protocol_type", "protocol_name",
                 "leader_id", "members", "joined", "assignments", "error", "delay_until")

    def __init__(self, group_id: str) -> None:
        self.group_id = group_id
        self.generation = 0
        self.state = EMPTY
        self.protocol_type = ""
        self.protocol_name = ""
        self.leader_id = ""
        self.members: dict[str, Member] = {}
        self.joined: set[str] = set()
        self.assignments: dict[str, bytes] = {}
        self.error = 0
        self.delay_until = 0.0


class GroupCoordinator:
    """进程内单 broker 协调器；线程安全。"""

    def __init__(self, engine, *, rebalance_timeout_cap_ms: int = 30_000,
                 wait_slice: float = 0.5) -> None:
        self.engine = engine
        self.rebalance_timeout_cap_ms = int(rebalance_timeout_cap_ms)
        self.wait_slice = float(wait_slice)
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._groups: dict[str, Group] = {}

    # ------------------------------------------------------------ 内部
    def _get(self, group_id: str) -> Group:
        group = self._groups.get(group_id)
        if group is None:
            group = Group(group_id)
            self._groups[group_id] = group
        return group

    @staticmethod
    def _new_member_id(client_id: str) -> str:
        prefix = (client_id or "consumer").replace(" ", "_")[:80]
        return f"{prefix}-{uuid.uuid4().hex[:8]}"

    def _start_rebalance(self, group: Group, leader_id: str | None = None) -> None:
        group.generation += 1
        group.state = PREPARING
        group.joined = set()
        group.assignments = {}
        group.protocol_name = ""
        group.error = 0
        group.delay_until = 0.0
        if leader_id is not None:
            group.leader_id = leader_id
        elif group.leader_id not in group.members:
            group.leader_id = next(iter(group.members), "")
        # 唤醒还卡在旧代际 SyncGroup 上的 follower，让它们立刻回 27 重新 join；
        # 否则「旧 sync 等 leader / leader 等新 join」会互相等死。
        self._cond.notify_all()

    def _expire(self, now: float) -> None:
        """清理会话超时的成员；必要时开启新一轮 rebalance。"""
        for group in list(self._groups.values()):
            expired = [member_id for member_id, member in group.members.items()
                       if (now - member.last_seen) * 1000 > member.session_timeout_ms]
            if not expired:
                continue
            for member_id in expired:
                group.members.pop(member_id, None)
                group.joined.discard(member_id)
            if not group.members:
                group.state = EMPTY
                group.assignments = {}
                group.leader_id = ""
                self._cond.notify_all()
                continue
            if group.leader_id not in group.members:
                group.leader_id = (next(iter(group.joined)) if group.joined
                                   else next(iter(group.members)))
            if group.state == PREPARING:
                self._finalize(group)
            else:
                self._start_rebalance(group, group.leader_id)
                self._cond.notify_all()

    def _finalize(self, group: Group) -> None:
        """所有人到齐（或超时清理后）→ 选协议、定 leader、进入 COMPLETING。"""
        if group.state != PREPARING:
            return
        members = list(group.members.values())
        if not members:
            group.state = EMPTY
            self._cond.notify_all()
            return
        if any(member.protocol_type != group.protocol_type for member in members):
            group.error = INCONSISTENT_GROUP_PROTOCOL
            self._cond.notify_all()
            return
        leader = group.members.get(group.leader_id)
        if leader is None:
            group.leader_id = next(iter(group.members))
            leader = group.members[group.leader_id]
        chosen = ""
        for name, _metadata in leader.protocols:
            if all(name in member.protocol_map for member in members):
                chosen = name
                break
        if not chosen:
            group.error = INCONSISTENT_GROUP_PROTOCOL
            self._cond.notify_all()
            return
        group.protocol_name = chosen
        group.state = COMPLETING
        group.assignments = {}
        self._cond.notify_all()

    def _join_response(self, group: Group, member_id: str) -> dict:
        member = group.members.get(member_id)
        if member is None:
            return {"error_code": UNKNOWN_MEMBER_ID, "member_id": member_id}
        member.last_generation = group.generation
        members = []
        if member_id == group.leader_id:
            for other in group.members.values():
                members.append({
                    "member_id": other.member_id,
                    "group_instance_id": None,
                    "metadata": other.protocol_map.get(group.protocol_name, b""),
                })
        return {
            "error_code": 0,
            "generation_id": group.generation,
            "protocol_name": group.protocol_name,
            "leader_id": group.leader_id,
            "member_id": member_id,
            "members": members,
        }

    def _deadline(self, member: Member) -> float:
        cap = min(member.rebalance_timeout_ms or self.rebalance_timeout_cap_ms,
                  self.rebalance_timeout_cap_ms)
        return time.monotonic() + max(1.0, cap / 1000.0)

    # ------------------------------------------------------------ 对外
    def join(self, group_id: str, member_id: str, client_id: str, client_host: str,
             session_timeout_ms: int, rebalance_timeout_ms: int,
             protocol_type: str, protocols) -> dict:
        if not group_id:
            return {"error_code": INVALID_GROUP_ID, "member_id": member_id or ""}
        if not (MIN_SESSION_TIMEOUT_MS <= session_timeout_ms <= MAX_SESSION_TIMEOUT_MS):
            return {"error_code": INVALID_SESSION_TIMEOUT, "member_id": member_id or ""}
        now = time.monotonic()
        with self._cond:
            self._expire(now)
            group = self._get(group_id)
            if not group.protocol_type:
                group.protocol_type = protocol_type
            elif group.protocol_type != protocol_type:
                return {"error_code": INCONSISTENT_GROUP_PROTOCOL,
                        "member_id": member_id or ""}
            member = group.members.get(member_id) if member_id else None
            is_new = member is None
            if member is None:
                member_id = member_id or self._new_member_id(client_id)
                member = Member(member_id, client_id, client_host,
                                session_timeout_ms, rebalance_timeout_ms)
                group.members[member_id] = member
            member.client_id = client_id or member.client_id
            member.client_host = client_host or member.client_host
            member.session_timeout_ms = session_timeout_ms
            member.rebalance_timeout_ms = rebalance_timeout_ms
            member.protocol_type = protocol_type
            member.protocols = list(protocols or [])
            member.last_seen = now

            # 只有「真正需要换一代」的 join 才加代：新成员、空组、或已经同步过
            # 当前代际的老成员主动重入。落后一代的成员是在追赶当前代际，直接
            # 复用当前代的成员表（metadata 可能略旧），不再加代——否则两个消费者
            # 会互相把对方踢进下一轮 rebalance，形成永动机。
            if (is_new or group.state == EMPTY
                    or (group.state == STABLE
                        and member.last_generation >= group.generation)):
                self._start_rebalance(group, member_id)
            group.joined.add(member_id)
            self._finalize(group)
            if group.error:
                return {"error_code": group.error, "member_id": member_id}
            return self._join_response(group, member_id)

    def sync(self, group_id: str, generation_id: int, member_id: str,
             assignments) -> dict:
        now = time.monotonic()
        with self._cond:
            self._expire(now)
            group = self._groups.get(group_id)
            member = group.members.get(member_id) if group else None
            if member is None:
                return {"error_code": UNKNOWN_MEMBER_ID, "assignment": b""}
            member.last_seen = now
            if generation_id != group.generation:
                return {"error_code": ILLEGAL_GENERATION, "assignment": b""}
            if group.state == PREPARING:
                return {"error_code": REBALANCE_IN_PROGRESS, "assignment": b""}
            if group.state == COMPLETING:
                if member_id == group.leader_id:
                    group.assignments = {mid: data for mid, data in (assignments or [])}
                    group.state = STABLE
                    self._cond.notify_all()
                else:
                    deadline = self._deadline(member)
                    while group.state == COMPLETING:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return {"error_code": REBALANCE_IN_PROGRESS, "assignment": b""}
                        self._cond.wait(min(remaining, self.wait_slice))
                        member.last_seen = time.monotonic()
                        self._expire(time.monotonic())
                        if member_id not in group.members:
                            return {"error_code": UNKNOWN_MEMBER_ID, "assignment": b""}
                        if group.generation != generation_id:
                            return {"error_code": ILLEGAL_GENERATION, "assignment": b""}
            if group.state != STABLE:
                return {"error_code": REBALANCE_IN_PROGRESS, "assignment": b""}
            member.last_generation = group.generation
            return {"error_code": 0,
                    "assignment": group.assignments.get(member_id, b"")}

    def heartbeat(self, group_id: str, generation_id: int, member_id: str) -> int:
        now = time.monotonic()
        with self._cond:
            self._expire(now)
            group = self._groups.get(group_id)
            member = group.members.get(member_id) if group else None
            if member is None:
                return UNKNOWN_MEMBER_ID
            member.last_seen = now
            if generation_id != group.generation:
                if generation_id < group.generation and member.last_generation == group.generation:
                    return 0
                return ILLEGAL_GENERATION
            if group.state == COMPLETING:
                # JoinGroup 已回、SyncGroup 还没到的短暂窗口。真实 broker 会回
                # REBALANCE_IN_PROGRESS，但客户端此时可能有重复心跳在飞，一句 27
                # 会让刚 join 好的成员再次 rejoin，形成「每 3 秒一轮」的抖动。
                # 成员已在当前代际里，按存活处理，等它 Sync 即可。
                return 0
            if group.state != STABLE:
                return REBALANCE_IN_PROGRESS
            return 0

    def leave(self, group_id: str, member_id: str) -> int:
        with self._cond:
            self._expire(time.monotonic())
            group = self._groups.get(group_id)
            if group is None or member_id not in group.members:
                return UNKNOWN_MEMBER_ID
            group.members.pop(member_id, None)
            group.joined.discard(member_id)
            if not group.members:
                group.state = EMPTY
                group.assignments = {}
                group.leader_id = ""
            else:
                if group.leader_id == member_id or group.leader_id not in group.members:
                    group.leader_id = next(iter(group.members))
                self._start_rebalance(group, group.leader_id)
            self._cond.notify_all()
            return 0

    # ------------------------------------------------------------ offset
    def commit_offsets(self, group_id: str, items, generation: int = -1,
                       member_id: str = "") -> None:
        """只存不校验代际：自动提交与简单消费者都能用（文档已写明）。"""
        if group_id:
            self.engine.commit_offsets(group_id, items)

    def fetch_offsets(self, group_id: str, partitions) -> dict:
        if not group_id:
            return {}
        return self.engine.fetch_offsets(group_id, partitions)

    # ------------------------------------------------------------ 诊断
    def describe(self, group_ids) -> list[dict]:
        with self._cond:
            self._expire(time.monotonic())
            result = []
            committed = set(self.engine.committed_group_ids())
            for group_id in group_ids:
                group = self._groups.get(group_id)
                if group is None:
                    # 协调器里没有这个组：只有提交过 offset 的组算 Empty，其余是 Dead。
                    # 两者都没有 consumer 协议（真实 broker 的 protocol_type 为空串）。
                    if group_id in committed:
                        result.append({"group_id": group_id, "error_code": 0,
                                       "state": EMPTY, "protocol_type": "",
                                       "protocol_name": "", "members": []})
                    else:
                        result.append({"group_id": group_id, "error_code": 0,
                                       "state": "Dead", "protocol_type": "",
                                       "protocol_name": "", "members": []})
                    continue
                if not group.members:
                    # 成员全退出（JoinGroup 过、现在空）：状态 Empty，协议类型保留。
                    result.append({"group_id": group_id, "error_code": 0,
                                   "state": EMPTY,
                                   "protocol_type": group.protocol_type or "consumer",
                                   "protocol_name": "", "members": []})
                    continue
                members = [{
                    "member_id": member.member_id,
                    "client_id": member.client_id,
                    "client_host": member.client_host,
                    "metadata": member.protocol_map.get(group.protocol_name, b""),
                    "assignment": member.assignment or
                                  group.assignments.get(member.member_id, b""),
                } for member in group.members.values()]
                result.append({"group_id": group_id, "error_code": 0,
                               "state": group.state,
                               "protocol_type": group.protocol_type or "consumer",
                               "protocol_name": group.protocol_name,
                               "members": members})
            return result

    def list_groups(self) -> list[dict]:
        with self._cond:
            self._expire(time.monotonic())
            groups = []
            seen = set()
            for group_id, group in self._groups.items():
                seen.add(group_id)
                # 真实 broker 把「曾经有成员、现在空」的组也列出来（state=Empty），
                # 直到 offset 过期/删除组才消失；这里同样保留内存里的空组。
                groups.append({"group_id": group_id, "state": group.state,
                               "protocol_type": group.protocol_type or "consumer"})
            for group_id in self.engine.committed_group_ids():
                if group_id not in seen:
                    # 只提交过 offset、从未入组的组：真实 broker 的协议类型为空串。
                    groups.append({"group_id": group_id, "state": EMPTY,
                                   "protocol_type": ""})
            groups.sort(key=lambda item: item["group_id"])
            return groups

    def delete_groups(self, group_ids) -> dict[str, int]:
        with self._cond:
            result = {}
            known = set(self.engine.committed_group_ids())
            for group_id in group_ids:
                existed = group_id in self._groups or group_id in known
                self._groups.pop(group_id, None)
                self.engine.delete_group_offsets([group_id])
                result[group_id] = 0 if existed else GROUP_ID_NOT_FOUND
            self._cond.notify_all()
            return result

    def expire(self) -> None:
        with self._cond:
            self._expire(time.monotonic())

    def close(self) -> None:
        with self._cond:
            self._groups.clear()
            self._cond.notify_all()
