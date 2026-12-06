"""MQTT 模块的异常类型与 CONNACK 返回码文案。

协议错误分两类：

- :class:`ProtocolError`：报文本身不合 MQTT 3.1.1 规范（保留位、字段长度、
  QoS 2 等）。服务端**不回任何错误包**，直接断开连接——规范里没有「错误响应」
  这种报文，唯一正确的反馈就是关连接；
- :class:`ConnectError`：CONNECT 的语义校验失败（协议版本、client id、认证）。
  这种错误要先回一个带 return code 的 CONNACK，再断开，客户端才能把原因显示出来。

认证失败用 ``ConnectError(4)``（用户名或密码错误）或 ``ConnectError(5)``（未授权，
例如配置了账号但客户端根本没带用户名）；两者都写进文档第 3、5 节。
"""
from __future__ import annotations

__all__ = ["MqttError", "ProtocolError", "ConnectError", "RETURN_CODE_TEXT",
           "return_code_text"]


class MqttError(Exception):
    """MQTT 模块所有业务异常的基类。"""


class ProtocolError(MqttError):
    """报文不合规范：接日志后直接断开连接（不发送任何响应包）。"""


class ConnectError(MqttError):
    """CONNECT 校验失败：先回 CONNACK（带 return code）再断开。"""

    def __init__(self, return_code: int, message: str) -> None:
        super().__init__(message)
        self.return_code = int(return_code)


#: CONNACK return code → 中文说明（0/1/2/4/5 是本模块实际会回的，3 保留）
RETURN_CODE_TEXT = {
    0: "已接受",
    1: "协议版本不支持",
    2: "client id 无效",
    3: "服务不可用",
    4: "用户名或密码错误",
    5: "未授权",
}


def return_code_text(code: int) -> str:
    """把 return code 翻成中文；未知值原样展示，避免日志里出现空白。"""
    return RETURN_CODE_TEXT.get(int(code), f"未知返回码 {code}")
