"""SCRAM-SHA-256 认证（MongoDB 4.0+ 驱动默认机制）。

只实现 SCRAM-SHA-256：密码按 UTF-8 原样参与 PBKDF2（不做 SASLprep 归一），
SCRAM-SHA-1 与 X.509 明确不支持。启启方式：``serve --mongo 27017 --mongoauth user:pass``。
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import os
from typing import Any

from .bson import Binary
from .errors import MongoError

#: PBKDF2 迭代次数（MongoDB 默认 15000）
ITERATIONS = 15000


def _auth_failed(message: str = "Authentication failed.") -> MongoError:
    return MongoError(message, 18, "AuthenticationFailed")


def _payload(cmd: dict) -> bytes:
    value = cmd.get("payload")
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    raise _auth_failed("payload 必须是二进制")


def _attrs(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for part in text.split(","):
        if "=" in part:
            key, value = part.split("=", 1)
            out[key] = value
    return out


def _saslname(text: str) -> str:
    """SCRAM 用户名反转义：``=2C`` -> ``,``，``=3D`` -> ``=``。"""
    return text.replace("=2C", ",").replace("=3D", "=")


def sasl(ctx, cmd: dict[str, Any]) -> dict[str, Any]:
    """``saslStart`` / ``saslContinue`` 分发。"""
    auth = getattr(ctx.middleware, "auth", None)
    if not auth:
        raise _auth_failed("服务端未启启认证")
    if "saslStart" in cmd:
        return _start(ctx, cmd, auth)
    return _continue(ctx, cmd, auth)


def _start(ctx, cmd: dict, auth: tuple[str, str]) -> dict[str, Any]:
    mechanism = str(cmd.get("mechanism") or "")
    if mechanism != "SCRAM-SHA-256":
        raise _auth_failed(f"不支持的认证机制: {mechanism}（仅 SCRAM-SHA-256）")
    payload = _payload(cmd)
    try:
        first = payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise _auth_failed("payload 不是 UTF-8") from exc
    if not first.startswith("n,,"):
        raise _auth_failed("不支持的 SCRAM 通道绑定")
    client_first_bare = first[3:]
    attrs = _attrs(client_first_bare)
    user = _saslname(attrs.get("n", ""))
    client_nonce = attrs.get("r", "")
    if not user or not client_nonce:
        raise _auth_failed("SCRAM 首包缺少用户名或 nonce")
    if user != auth[0]:
        raise _auth_failed("用户名或密码错误")

    salt = os.urandom(16)
    server_nonce = base64.b64encode(os.urandom(18)).decode("ascii")
    nonce = client_nonce + server_nonce
    server_first = (f"r={nonce},s={base64.b64encode(salt).decode('ascii')},"
                    f"i={ITERATIONS}")
    ctx.auth_state.update({
        "nonce": nonce, "salt": salt, "user": user,
        "client_first_bare": client_first_bare,
        "server_first": server_first,
        "conversation": int(cmd.get("conversationId") or 1),
    })
    return {"conversationId": ctx.auth_state["conversation"], "done": False,
            "payload": Binary(server_first.encode("utf-8")), "ok": 1.0}


def _continue(ctx, cmd: dict, auth: tuple[str, str]) -> dict[str, Any]:
    state = ctx.auth_state
    if not state:
        raise _auth_failed("没有进行中的 SCRAM 会话")
    conversation = int(cmd.get("conversationId") or state["conversation"])
    raw = _payload(cmd)
    text = raw.decode("utf-8", "replace")

    # 客户端收尾后 pymongo 可能再发一个空 payload 的 saslContinue，直接确认
    if not text.strip():
        if not state.get("verified"):
            raise _auth_failed("SCRAM 会话未完成校验")
        ctx.authenticated = True
        return {"conversationId": conversation, "done": True,
                "payload": Binary(b""), "ok": 1.0}

    marker = text.rfind(",p=")
    if marker < 0:
        raise _auth_failed("SCRAM 收尾包缺少 proof")
    client_final_without_proof = text[:marker]
    try:
        proof = base64.b64decode(text[marker + 3:])
    except (ValueError, TypeError) as exc:
        raise _auth_failed("SCRAM proof 不是合法 base64") from exc
    attrs = _attrs(client_final_without_proof)
    if attrs.get("r") != state["nonce"]:
        raise _auth_failed("SCRAM nonce 不匹配")

    password = auth[1].encode("utf-8")
    salted = hashlib.pbkdf2_hmac("sha256", password, state["salt"], ITERATIONS)
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    auth_message = ",".join((state["client_first_bare"], state["server_first"],
                             client_final_without_proof)).encode("utf-8")
    client_signature = hmac.new(stored_key, auth_message, hashlib.sha256).digest()
    expected = bytes(a ^ b for a, b in zip(client_key, client_signature))
    if not hmac.compare_digest(expected, proof):
        raise _auth_failed("用户名或密码错误")

    server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    server_signature = base64.b64encode(
        hmac.new(server_key, auth_message, hashlib.sha256).digest()).decode("ascii")
    state["verified"] = True
    ctx.authenticated = True
    return {"conversationId": conversation, "done": True,
            "payload": Binary(f"v={server_signature}".encode("utf-8")), "ok": 1.0}
