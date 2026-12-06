"""MySQL 认证插件：``mysql_native_password`` 与 ``caching_sha2_password``。

两个插件都只需要校验客户端发来的 20 字节 scramble，不需要存储明文。
``caching_sha2_password`` 的分支按“命中缓存”处理：服务端在收到 scramble 后
回 ``AuthMoreData(0x01 0x03)``，客户端不再走 RSA 公钥交换——这是 MySQL 自己
的 fast-auth 路径，JDBC 8 / PyMySQL / mysql-connector 都能接受。
"""
from __future__ import annotations

import hashlib
import hmac
import os

MYSQL_NATIVE_PASSWORD = "mysql_native_password"
CACHING_SHA2_PASSWORD = "caching_sha2_password"

#: 5.7 默认 native，8.0 默认 caching_sha2；配置里可以显式覆盖。
DEFAULT_PLUGINS = {
    "5.7": MYSQL_NATIVE_PASSWORD,
    "8.0": CACHING_SHA2_PASSWORD,
}


def generate_scramble() -> bytes:
    """生成 20 字节 nonce；MySQL 要求其中不能出现 ``0x00``。"""
    raw = bytearray(os.urandom(20))
    for index, value in enumerate(raw):
        if value == 0:
            raw[index] = 1
    return bytes(raw)


def classic_scramble(password: str, nonce: bytes) -> bytes:
    """``mysql_native_password``：SHA1(pw) XOR SHA1(nonce + SHA1(SHA1(pw)))。"""
    stage1 = hashlib.sha1(password.encode("utf-8")).digest()
    stage2 = hashlib.sha1(stage1).digest()
    seeded = hashlib.sha1(nonce + stage2).digest()
    return bytes(a ^ b for a, b in zip(stage1, seeded))


def caching_sha2_scramble(password: str, nonce: bytes) -> bytes:
    """``caching_sha2_password``：SHA256(pw) XOR SHA256(SHA256(SHA256(pw)) + nonce)。"""
    stage1 = hashlib.sha256(password.encode("utf-8")).digest()
    stage2 = hashlib.sha256(stage1).digest()
    seeded = hashlib.sha256(stage2 + nonce).digest()
    return bytes(a ^ b for a, b in zip(stage1, seeded))


def scramble(plugin: str, password: str, nonce: bytes) -> bytes:
    if plugin == CACHING_SHA2_PASSWORD:
        return caching_sha2_scramble(password, nonce)
    return classic_scramble(password, nonce)


def verify(plugin: str, password: str, nonce: bytes, token: bytes) -> bool:
    """常数时间比较客户端 token 与期望值。"""
    expected = scramble(plugin, password, nonce)
    return hmac.compare_digest(expected, token)


def default_plugin(version: str) -> str:
    """按大版本取默认插件；未知版本按 8.0 处理。"""
    return DEFAULT_PLUGINS.get(version, CACHING_SHA2_PASSWORD)
