"""控制台请求策略：在分发到任何接口之前，挡住来自其它网页的浏览器请求。

威胁模型：开发者开着 SQLiteAnything，同时在浏览器里打开了不相干（甚至恶意）的网页。
控制台监听回环地址且没有登录，网页可以让浏览器替它向 ``127.0.0.1:<port>`` 发请求：

- 普通表单 POST、``Content-Type: text/plain`` 的 ``fetch``（「简单请求」，无需 CORS 预检，
  请求一定会送达，只是网页读不到响应）——停服务、建/删项目、改设置、写数据都是写请求，
  不需要读响应就能造成破坏；
- DNS rebinding：攻击者域名解析到 ``127.0.0.1``，浏览器认为是同源，响应也读得到。

不做登录或 token：策略完全由请求头决定，**所有请求**（含静态页）经
:func:`check` 一次判定，通过才进入路由；各接口模块不需要、也不应该各自再判断。

规则（任一不满足即拒绝，没有任何 CORS 响应头，预检也拿不到授权）：

1. **Host** 必须存在，且是本机控制台地址：``localhost`` / ``127.0.0.1`` / ``[::1]``，
   外加 ``server.bind`` 指定的具体地址（``0.0.0.0`` / ``::`` 不额外信任任何地址）；
   目前监听器只有 IPv4（``daemon.new_listener``），IPv6 写法只是解析器认得，不是可用入口；
   端口必须等于控制台实际监听端口（缺省端口按 ``http`` 的 80 处理）。不回显、不反射
   请求里的 Host，也不做后缀/前缀匹配，``localhost.evil.example`` 之类一律不通过。
2. **Origin** 若出现（任何方法），必须是 ``http://`` + 已通过校验的 Host：scheme、主机、
   端口都比较，主机名忽略大小写、缺省端口按 80 算，不做别的宽松匹配。
   ``null``、空值、带路径/用户信息/多值的畸形值、
   ``https://`` 一律拒绝。没有 Origin 的请求按「非浏览器客户端」放行（curl、脚本），
   因为浏览器对所有 GET/HEAD 之外的请求都会带 Origin。
3. **写请求**（GET/HEAD 之外的方法）另外要求：

   - ``Sec-Fetch-Site`` 若出现，只能是 ``same-origin`` / ``none``（浏览器自己加、页面脚本
     改不了；兜住「Origin 被代理剥掉」之类的情形）；
   - 有请求体或声明了 ``Content-Type`` 时，必须恰好是一个 ``application/json``——表单和
     ``text/plain`` 是浏览器不预检就能发出的类型，``application/json`` 则必须先过 CORS
     预检，而本服务从不授权预检；合并成 ``a, b`` 的多值一律拒绝。例外：接收原始字节的
     上传接口（:func:`_is_raw_upload`），它的方法是 ``PUT``，跨站页面同样必须先预检。
     没有请求体、也没声明 ``Content-Type`` 的写请求（停服务、激活项目、DELETE 等无输入
     操作）放行，保持脚本可用；会读 JSON 的接口再由 ``base.read_json`` 要求
     ``Content-Type: application/json``，空 body 也一样。

GET/HEAD 不改状态（路由表里所有写操作都只挂在 POST/PUT/PATCH/DELETE 上，Redis 的键查看
也不做过期清理，``tests/console/test_request_protection.py`` 锁住了这一点）。
"""
from __future__ import annotations

import ipaddress
import re

from .base import ApiError, require_json_media_type

__all__ = ["check", "trusted_hosts"]

#: 无论怎么绑定都信任的本机别名（IPv6 带方括号，与浏览器发出的 Host 写法一致）
LOOPBACK_ALIASES = ("localhost", "127.0.0.1", "[::1]")

#: 浏览器页面能直接发出、不改状态的方法
_SAFE_METHODS = frozenset({"GET", "HEAD"})
#: ``Sec-Fetch-Site`` 里代表「不是别的网站发起」的取值
_OWN_FETCH_SITES = frozenset({"same-origin", "none"})

#: ``host[:port]``：主机名/IPv4/带方括号的 IPv6；端口不允许前导 0、空值
_AUTHORITY = re.compile(
    r"(?P<host>\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9.-]+)(?::(?P<port>[1-9][0-9]{0,4}))?")
_HTTP_ORIGIN_PREFIX = "http://"
_DEFAULT_HTTP_PORT = 80


def _parse_authority(text: str) -> tuple[str, int] | None:
    """``host[:port]`` → ``(小写主机, 端口)``；格式不严格匹配返回 None。"""
    match = _AUTHORITY.fullmatch(text)
    if match is None:
        return None
    port = int(match["port"]) if match["port"] else _DEFAULT_HTTP_PORT
    if port > 65535:
        return None
    return match["host"].lower(), port


def _parse_origin(text: str) -> tuple[str, int] | None:
    """``http://host[:port]`` → ``(小写主机, 端口)``；``null``、路径、多值等一律 None。"""
    if not text.startswith(_HTTP_ORIGIN_PREFIX):
        return None
    return _parse_authority(text[len(_HTTP_ORIGIN_PREFIX):])


def trusted_hosts(bind) -> frozenset[str]:
    """控制台信任的主机名集合：本机别名 + ``bind`` 指定的具体地址（通配地址不算）。"""
    hosts = set(LOOPBACK_ALIASES)
    text = str(bind or "").strip().lower()
    if text and text != "*":
        try:
            address = ipaddress.ip_address(text.strip("[]"))
        except ValueError:
            hosts.add(text)  # 主机名形式的 bind
        else:
            if not address.is_unspecified:
                hosts.add(f"[{address.compressed}]" if address.version == 6
                          else str(address))
    return frozenset(hosts)


def _is_raw_upload(request) -> bool:
    """``PUT /api/s3/buckets/<bucket>/objects``：请求体是原始文件字节，不是 JSON。"""
    if request.method != "PUT":
        return False
    parts = [part for part in (request.path or "").strip("/").split("/") if part]
    return (len(parts) == 5 and parts[:3] == ["api", "s3", "buckets"]
            and parts[4] == "objects")


def _check_host(request, hosts: frozenset[str], port: int) -> tuple[str, int]:
    raw = request.header("host")
    parsed = _parse_authority(raw) if raw else None
    if parsed is None or parsed[0] not in hosts or parsed[1] != port:
        raise ApiError(
            f"拒绝请求：Host 必须是本机控制台地址（localhost / 127.0.0.1 / [::1]"
            f" 或 server.bind 指定的地址，端口 {port}）",
            status=403, code="UntrustedHost")
    return parsed


def _check_origin(request, host: tuple[str, int]) -> None:
    origin = request.header("origin")
    if origin is not None and _parse_origin(origin) != host:
        raise ApiError(
            "拒绝请求：Origin 与控制台地址不一致（浏览器里其它网页不能操作控制台）",
            status=403, code="UntrustedOrigin")


def _check_fetch_site(request) -> None:
    site = request.header("sec-fetch-site")
    if site is not None and site.strip().lower() not in _OWN_FETCH_SITES:
        raise ApiError("拒绝请求：写请求不能由其它网站发起",
                       status=403, code="CrossSiteRequest")


def _check_media_type(request) -> None:
    if _is_raw_upload(request):
        return
    if request.header("content-type") is None and not request.body:
        return  # 无请求体的脚本调用 / UI 的 DELETE；要读 JSON 的接口由 read_json 再要求
    require_json_media_type(request)


def check(middleware, request) -> None:
    """按上面的规则校验一个请求；不通过抛 :class:`ApiError`（403 / 415）。"""
    host = _check_host(request, trusted_hosts(getattr(middleware, "bind", "")),
                       int(getattr(middleware, "port", 0) or 0))
    _check_origin(request, host)
    if request.method not in _SAFE_METHODS:
        _check_fetch_site(request)
        _check_media_type(request)
