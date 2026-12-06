# MQTT 兼容中间件（SQLiteAnything / mqtt）

> **配置/入口已更新**：`serve` 只读 `config.jsonc`（多项目），不再支持 `--redis` 等端口参数。
> 本文命令里的 `--xxx PORT` / 鉴权开关请改为 `projects[].services.xxx.port` / `enabled` / 对应选项，
> 或直接在 Web 设置页修改；字段说明与迁移见 [config.md](config.md)。


用**一个 Python 进程 + 一个 SQLite 文件**提供 MQTT 3.1.1 broker：
`paho-mqtt`、`mosquitto_pub/sub` 等客户端改一个端口就能连，不需要安装
Mosquitto / EMQX。服务端只用 Python 标准库，无第三方依赖。

```
python main.py serve
# [mqtt] 已监听 127.0.0.1:1883，数据 data/mqtt.db
```

---

## 1. 概览

| 项目 | 值 |
| --- | --- |
| 协议 | MQTT 3.1.1（protocol level 4），兼容接受 MQTT 3.1（`MQIsdp` / level 3） |
| 默认端口 | `1883` |
| 数据文件 | `<data_dir>/mqtt.db`（WAL 模式，另有 `-wal` / `-shm` 临时文件） |
| 传输 | 纯 TCP；不做 TLS、WebSocket |
| QoS | 0 与 1；QoS 2 明确不支持（见第 5 节） |
| 会话 | clean session 0/1；持久会话把**订阅**存进 SQLite |
| 认证 | 单个 `user:pass`，或匿名；密码明文写在 `app.ini` / 命令行 |

已经实现的行为：

- 14 种 MQTT 控制报文的解析/编码（其中 QoS 2 三种报文明确拒绝）；
- CONNECT 的协议版本、client id、connect flags、will、username/password 解析；
- PUBLISH 的 QoS 0/1、retain、DUP；QoS 1 回 PUBACK；
- SUBSCRIBE 多过滤器、SUBACK、`+` / `#` 通配符、`$` 主题保护；
- UNSUBSCRIBE / UNSUBACK、PINGREQ / PINGRESP、DISCONNECT；
- retained 消息落库、新订阅补发、空 payload 删除；
- clean session=1 断开即清理；clean=0 恢复订阅并回 `session_present=1`；
- 同 client id 顶号、keepalive 超时、异常断开触发 will；
- 控制台概览 / retained / 会话 / 发布测试消息四个接口；
- 78 个进程内用例（不依赖 paho-mqtt）。

代码位置：

| 文件 | 行数 | 职责 |
| --- | ---: | --- |
| `server/mqtt/__init__.py` | 18 | 包导出：`MqttMiddleware`、`find_live_broker` |
| `server/mqtt/errors.py` | 49 | 异常类型、CONNACK 返回码中文文案 |
| `server/mqtt/session.py` | 125 | 主题名校验、过滤器校验、通配符匹配、内存会话对象 |
| `server/mqtt/packets.py` | 362 | 固定头 / 剩余长度 / 14 种报文的编解码 |
| `server/mqtt/engine.py` | 276 | SQLite 三张表、写事务、会话与 retained 查询 |
| `server/mqtt/core.py` | 572 | `MqttMiddleware` / `MqttHandler`：连接循环、认证、will、keepalive、投递 |
| `server/console/mqtt.py` | 198 | `/api/mqtt/*` 控制台接口 |
| `ui/mqtt/index.js` | 197 | 控制台页面 |

---

## 2. 快速开始

### 2.1 启动

```powershell
# 只起 MQTT
python main.py serve

# 同时起 MQTT 与 Web 控制台
python main.py serve

# 不写端口：用 app.ini 里 [mqtt] 的 port
python main.py serve

# 一次起 app.ini 里开着的全部中间件（[mqtt] 节默认存在）
python main.py serve
```

`app.ini` 里的 `[mqtt]` 节：

```ini
[mqtt]
port = 1883
; 账号密码，形如 user:pass；留空表示允许匿名
auth =
```

命令行优先：

```powershell
python main.py serve
```

数据默认落在 `./data/mqtt.db`；日志会打印实际路径：

```
[mqtt] 已监听 127.0.0.1:1883，数据 data/mqtt.db
```

### 2.2 paho-mqtt 示例

先装客户端库（只装在客户端侧，broker 不需要）：

```powershell
pip install paho-mqtt
```

订阅：

```python
import paho.mqtt.client as mqtt

def on_message(client, userdata, message):
    print(message.topic, message.qos, message.payload)

client = mqtt.Client(client_id="demo-sub")
client.on_message = on_message
client.connect("127.0.0.1", 1883, keepalive=60)
client.subscribe("sensors/#", qos=1)
client.loop_forever()
```

发布（QoS 1 + retained）：

```python
import paho.mqtt.client as mqtt

client = mqtt.Client(client_id="demo-pub")
client.connect("127.0.0.1", 1883, keepalive=60)
client.publish("sensors/room1/temp", "21.5", qos=1, retain=True)
client.disconnect()
```

带认证：

```python
client.username_pw_set("alice", "secret")
```

> `paho-mqtt` 1.x 与 2.x 的 `Client()` 构造参数不同；本 broker 只关心线上的
> CONNECT 字段，两种版本都可以用。

### 2.3 mosquitto_pub / mosquitto_sub 示例

```powershell
# 订阅（-v 显示 topic 名，-q 指定 QoS）
mosquitto_sub -h 127.0.0.1 -p 1883 -t "sensors/#" -q 1 -v

# 发布一条保留消息
mosquitto_pub -h 127.0.0.1 -p 1883 -t "sensors/room1/temp" -m "21.5" -q 1 -r

# 删除保留消息：retained 且 payload 为空
mosquitto_pub -h 127.0.0.1 -p 1883 -t "sensors/room1/temp" -m "" -q 1 -r

# 带认证
mosquitto_pub -h 127.0.0.1 -p 1883 -u alice -P secret -t demo -m hello
```

### 2.4 Web 控制台

```powershell
python main.py serve
```

浏览器打开 `http://127.0.0.1:8080/#/mqtt`：

- 顶部统计卡：在线会话、订阅数、保留消息、数据文件大小；
- 「保留消息」表：topic / payload / QoS / 时间；
- 「会话与订阅」表：client id、在线状态、clean 标志、订阅清单；
- 「发布测试消息」面板：直接调 `/api/mqtt/publish`，不经过 1883 端口。

### 2.5 不装客户端也能验证

最省事的是跑本模块测试（不依赖任何第三方库）：

```powershell
python -m unittest discover -s tests/mqtt -t .
```

只想确认端口活着，可以用标准库发一个手写 CONNECT，看到
`20020000`（CONNACK、session_present=0、rc=0）就说明 broker 正常：

```python
import socket

# CONNECT：MQTT / level 4 / clean session / keepalive 60 / client id "demo"
packet = bytes.fromhex("101000044d5154540402003c000464656d6f")
sock = socket.create_connection(("127.0.0.1", 1883), timeout=3)
sock.sendall(packet)
print(sock.recv(4).hex())   # 期望 20020000
sock.close()
```

---

## 3. 协议

### 3.1 报文表

MQTT 3.1.1 的固定头是 1 字节 `类型 << 4 | 标志位`，后面跟 1–4 字节
「剩余长度」变长整数（每字节低 7 位有效、最高位表示继续），再跟报文体；
所有多字节整数都是大端。剩余长度上限 `268435455`，本实现单报文实际限制
4 MiB（`MqttMiddleware` 的构造参数 `max_packet_bytes` 可调，命令行暂未暴露）。

| 类型 | 报文 | 方向 | 本实现 |
| ---: | --- | --- | --- |
| 1 | CONNECT | 客户端 → 服务端 | 完整解析；`MQTT`/4 与 `MQIsdp`/3 均接受；其它协议名直接断开 |
| 2 | CONNACK | 服务端 → 客户端 | `session_present` + return code |
| 3 | PUBLISH | 双向 | QoS 0/1；QoS 2 记日志后断开 |
| 4 | PUBACK | 双向 | 入站 QoS 1 回确认；出站 QoS 1 的确认被消费 |
| 5 | PUBREC | 双向 | **不支持**：收到即断开 |
| 6 | PUBREL | 双向 | **不支持**：收到即断开 |
| 7 | PUBCOMP | 双向 | **不支持**：收到即断开 |
| 8 | SUBSCRIBE | 客户端 → 服务端 | 多过滤器；请求 QoS 2 降级为 1 |
| 9 | SUBACK | 服务端 → 客户端 | 每个过滤器一个 granted QoS |
| 10 | UNSUBSCRIBE | 客户端 → 服务端 | 多过滤器 |
| 11 | UNSUBACK | 服务端 → 客户端 | 回显报文标识符 |
| 12 | PINGREQ | 客户端 → 服务端 | 空报文体 |
| 13 | PINGRESP | 服务端 → 客户端 | 空报文体 |
| 14 | DISCONNECT | 客户端 → 服务端 | 正常断开，**不**触发 will |

固定头标志位校验：SUBSCRIBE / UNSUBSCRIBE 必须是 `0010`；PUBACK、PINGREQ、
DISCONNECT 必须为 `0`；PUBLISH 的低 4 位承载 DUP / QoS / RETAIN。违反即断开。

### 3.2 连接时序

```
客户端                                   broker
  |-- CONNECT (MQTT/4, clean, keepalive, will?) -->|
  |<---------------------- CONNACK (sp, rc=0) -----|
  |-- SUBSCRIBE sensors/#, qos=1 ----------------->|
  |<----------------------------- SUBACK [1] ------|
  |<---------------- PUBLISH retained (retain=1) --|  命中保留消息时补发
  |-- PUBLISH sensors/room1/temp qos=1 ----------->|
  |<----------------------------- PUBACK ----------|
  |                                    （转发给其它订阅者）
  |-- PINGREQ ------------------------------------->|
  |<----------------------------- PINGRESP --------|
  |-- DISCONNECT --------------------------------->|   正常断开，不发 will
```

keepalive：

- 服务端在 **1.5 × keepalive** 内没有收到任何报文就断开（异常断开，触发 will）；
- `keepalive=0` 表示关闭该超时；
- 刚连上但 10 秒内没发 CONNECT 的连接也会被断开。

### 3.3 错误处理

MQTT 3.1.1 没有「错误响应」报文，所以错误分两类：

**A. 能回 CONNACK 的（return code）**

| rc | 含义 | 触发条件 |
| ---: | --- | --- |
| 0 | 接受 | 认证通过（或允许匿名） |
| 1 | 协议版本不支持 | protocol name 是 `MQTT` 或 `MQIsdp`，但 level 不是 4 / 3 |
| 2 | client id 无效 | 空 client id 且 `clean session=0`；client id 超过字段上限 65535 字节（实际不可达） |
| 4 | 用户名或密码错误 | 配置了 `auth` 但凭据不匹配；或配置了 `auth` 时只带用户名没带密码 |
| 5 | 未授权 | 配置了 `auth`，客户端完全没带用户名 |

`rc=3`（服务不可用）本实现不会返回。

`protocol name` 不是 `MQTT` / `MQIsdp`（包括大小写不符）时，按真实 Mosquitto 的行为
**不回 CONNACK，直接断开**（见 B 类）。匿名 broker 不校验凭据，只带用户名、不带密码
也接受（`rc=0`）。

**B. 直接断开的（协议违规，不回任何包）**

- CONNECT 的保留位 bit0 非 0、will flag 与 will QoS/retain 不一致、
  password flag 置位但 username flag 未置位；
- protocol name 不是 `MQTT` / `MQIsdp`（含大小写不符）；
- 同一连接发第二次 CONNECT；
- PUBLISH 的 topic 为空或含 `+` / `#`、QoS 位为 3、QoS 2；
- SUBSCRIBE / UNSUBSCRIBE 的标志位不是 `0010`、过滤器非法、报文标识符为 0；
- PINGREQ / DISCONNECT 带标志位或报文体；
- 收到 PUBREC / PUBREL / PUBCOMP；
- 收到类型 0（保留）或客户端方向不该出现的 CONNACK / SUBACK / UNSUBACK /
  PINGRESP；
- 报文体截断、剩余长度超过 4 字节、单报文超过 4 MiB。

对端在**报文边界**关闭 socket（`recv` 返回 `b''`）属于正常断开，不是协议错误：
服务端安静地结束连接循环，verbose 下只记一条 INFO「对端关闭」。CONNECT 之前
收到 `0x00`–`0x0f` 的单个字节（端口探活/扫描常见）同样按对端关闭处理，
不写 WARN。

所有拒绝都会写日志（含 peer 地址；连接已建立时还带 client id），不会静默
「假装成功」。

### 3.4 已验证客户端

`paho-mqtt` 已用 `tests/e2e/test_mqtt.py` 的 `PahoE2E` 做过真实客户端回归；本轮新增的
`tests/realenv/test_mqtt.py` 用同一份用例分别跑真实 Mosquitto 2.0.20 与模拟层，
paho + 手写字节两条链路都覆盖（QoS 0/1、通配符、retained、会话、will、错误路径）。
其余行为由 `tests/mqtt` 里手写字节的原始 socket 客户端覆盖（CONNECT / SUBSCRIBE /
PUBLISH、retained、会话、will 等）。
`mosquitto_pub/sub` 本机未安装，没有 CLI 回归；它走同一套 MQTT 3.1.1 报文，
接入前建议按 2.2 / 2.3 各跑一遍。

---

## 4. 接口清单

### 4.1 14 种报文支持情况

| 类型 | 支持度 | 说明 |
| --- | --- | --- |
| CONNECT | 完整 | 3.1.1 与 3.1；will、username、password、clean session、keepalive |
| CONNACK | 完整 | 只由服务端发送 |
| PUBLISH | QoS 0/1 | topic 通配符直接断开；QoS 2 直接断开；retain / DUP 解析 |
| PUBACK | 完整 | 入站 QoS 1 的 PUBACK 在落库 + 推送后发出 |
| PUBREC / PUBREL / PUBCOMP | 无 | 收到即断开（QoS 2 未实现） |
| SUBSCRIBE | 完整 | 多过滤器；请求 QoS 2 → 授予 1 |
| SUBACK | 完整 | 与请求过滤器一一对应的 granted QoS |
| UNSUBSCRIBE | 完整 | 多过滤器 |
| UNSUBACK | 完整 | 回显报文标识符 |
| PINGREQ / PINGRESP | 完整 | 保活 |
| DISCONNECT | 完整 | 正常断开，不触发 will |

语义补充：

- **主题匹配**：`+` 匹配单层，`#` 匹配剩余所有层（必须在末尾且独占一层），
  空层级合法（`a//b`）；`$` 开头的主题不被首层的 `#` / `+` 匹配，
  `$SYS/#` 这种显式写死首层的过滤器仍可命中。
- **QoS 降级**：投递 QoS = `min(消息 QoS, 订阅授予 QoS)`；同一会话有多个
  过滤器命中时只投一条，取其中最高的授予 QoS。
- **retained**：`retain=1` 的 PUBLISH 落库；新订阅命中后先回 SUBACK，再补发
  一条 `retain=1` 的消息；同一次 SUBSCRIBE 里多个重叠过滤器都命中同一条 retained
  时，**每个新订阅各补发一条**（与真实 Mosquitto 一致，不按 topic 去重）；
  `retain=1` 且 payload 为空 → 删除该 topic 的保留消息。
  转发给已有订阅的实时消息 `retain=0`（符合 MQTT-3.3.1-9）。
- **clean session**：1 → 断开即删订阅与会话行，重连 `session_present=0`；
  0 → 订阅落库，重连 `session_present=1` 并恢复订阅。
- **同 client id**：新连接顶掉旧连接；旧连接的 will 按会话是否续用处理：
  旧 clean=0 且新连接也 clean=0（续用同一持久会话）时**不发**旧 will；
  新连接 clean=1、或旧连接原本 clean=1 时**会发**。旧连接总会收到 TCP 关闭。

### 4.2 控制台 API（`/api/mqtt/*`）

统一返回 `{"ok": true, "data": ...}` 或
`{"ok": false, "error": {"code": "...", "message": "..."}}`。

#### `GET /api/mqtt/overview`

```json
{
  "ok": true,
  "data": {
    "onlineSessions": 2,
    "sessions": 5,
    "subscriptions": 7,
    "retained": 3,
    "dataSize": 40960,
    "dataFile": "mqtt.db",
    "running": true,
    "port": 1883,
    "bind": "127.0.0.1",
    "path": "E:\\...\\data\\mqtt.db",
    "qos": [0, 1]
  }
}
```

#### `GET /api/mqtt/retained?limit=200`

```json
{
  "ok": true,
  "data": {
    "retained": [{
      "topic": "sensors/room1/temp",
      "payload": {"text": "21.5", "binary": false, "base64": "", "bytes": 4},
      "qos": 1,
      "ts": 1764833333.12
    }],
    "total": 1,
    "limit": 200
  }
}
```

payload 不是合法 UTF-8 时 `binary=true`，同时给 `base64`，控制台不丢字节。
`limit` 范围 1–1000。

#### `GET /api/mqtt/sessions`

```json
{
  "ok": true,
  "data": {
    "sessions": [{
      "clientId": "sensor-1",
      "clean": false,
      "connected": true,
      "online": true,
      "ts": 1764833333.12,
      "subscriptions": [{"filter": "sensors/#", "qos": 1}]
    }],
    "total": 1,
    "online": 1
  }
}
```

同进程内有运行中的 broker 时，`online` 以内存在线表为准；否则读
`sessions.connected`（broker 单独进程运行时这个字段同样准确）。

#### `POST /api/mqtt/publish`

请求：

```json
{"topic": "demo/console", "payload": "hello", "qos": 1, "retain": false}
```

响应：

```json
{
  "ok": true,
  "data": {
    "topic": "demo/console",
    "qos": 1,
    "retain": false,
    "bytes": 5,
    "delivered": 2,
    "broker": true
  }
}
```

- `topic` 不能含 `+` / `#`；`payload` 必须是字符串（UTF-8）；
- `qos` 只接受 0/1，2 返回 400；
- `retain=true` 会写进 retained；`retain=true` 且空 payload 会删除；
- 不经过 1883 端口，直接走 engine + 在线会话推送；
- 控制台单独运行（没找到同进程 broker）时 `broker=false`、`delivered=0`，
  只写 retained。

---

## 5. 未支持与降级

### 5.1 QoS 2（明确不支持）

- 收到 **PUBLISH QoS 2**：记 WARN 日志（含 topic、peer），**立即断开连接**，
  不发送 PUBREC，也不落库；客户端会看到连接被关闭，而不是「投递成功」。
- 收到 PUBREC / PUBREL / PUBCOMP：同样记日志并断开。
- **SUBSCRIBE 请求 QoS 2**：降级为 QoS 1，并在 SUBACK 里如实返回 `1`。
  客户端从 SUBACK 就能看到降级，不会误以为拿到了 QoS 2。
- 出站 QoS 1 消息的「未确认」只做内存跟踪（每连接最多 1024 条），
  **不重传**；断开时随连接一起丢弃。因此不提供 MQTT 的「恰好一次」语义，
  只能保证「至多一次 + 至少一次」的常规组合。

### 5.2 其它未实现

| 功能 | 行为 |
| --- | --- |
| TLS / WSS | 不监听，纯 TCP |
| WebSocket | 不支持 `Sec-WebSocket-Protocol: mqtt` |
| MQTT 5 | CONNECT level 5 回 CONNACK rc=1 |
| 共享订阅 `$share/` | 当作普通主题字符串处理，没有共享消费语义 |
| `$SYS` 指标发布 | broker 不生成 `$SYS` 消息；客户端往 `$SYS/...` 发消息会按普通 topic 处理 |
| 遗嘱延迟 / 消息过期 | MQTT 3.1.1 没有；本实现也不做扩展 |
| 离线消息队列 | clean session=0 只恢复**订阅**，不排队离线期间的普通消息 |
| will 持久化 | will 只存在连接内存里，broker 重启后不保留 |
| ACL / 多用户 | 只有一个 `auth=user:pass`；没有按 topic 的读写权限 |
| 集群 / 桥接 | 单进程、单文件 |
| 服务端 keepalive | 只按客户端给的 keepalive 判超时，没有服务端主动 ping |
| 压缩 / 批处理 | 不做 |

### 5.3 行为取舍

- 服务正常关停（Ctrl+C）时**不补发 will**：进程退出阶段无法可靠投递；
  异常断开、keepalive 超时、被顶号（非续用持久会话）才发 will。
- 同一 client id 被顶号时，旧连接一定会关闭；旧 will 是否发布取决于会话是否续用
  （clean=0 → clean=0 不发，其它组合发），对齐 Mosquitto 2.0.20 实测行为。
- 收到重复的 DUP 消息不会去重（没有 message id 记录表），按新消息处理。
- keepalive 超时按 **1.5 × keepalive** 严格判定并断开；真实 Mosquitto 受检查周期
  影响实测约 2 ×（仅时序差别，语义一致）。

---

## 6. 技术架构

### 6.1 分层

```
TCP accept（server/daemon.py）
   └─ MqttHandler.serve_loop（core.py）      每连接一线程
        ├─ packets.py   固定头/剩余长度/14 种报文编解码
        ├─ session.py   主题校验、通配符匹配、内存 Session
        ├─ engine.py    SQLite：retained / sessions / subscriptions
        └─ MqttMiddleware  在线会话表、认证、跨线程推送、顶号
```

- `MqttMiddleware` 是 `Middleware` 子类，一个实例一个端口；
- `create_handler` 返回 `MqttHandler`，它实现 `serve_loop`，不走 RESP 读循环；
- `MqttMiddleware.close()` 关掉所有连接、把会话行标成离线、关引擎。

### 6.2 一次 PUBLISH 的生命周期

1. 连接线程读固定头与剩余长度，取完整报文体；
2. `packets.parse_publish` 校验 QoS 位、topic（非空、不含通配符）、报文标识符；
3. QoS 2 → 写 WARN 日志并断开（结束）；
4. `MqttMiddleware.publish(topic, payload, qos, retain)`：
   1. `retain=1`：payload 非空 → `retained_put`（`BEGIN IMMEDIATE` 事务）；
      payload 为空 → `retained_delete`；
   2. 在 `_lock` 内取在线会话快照，并计算每个会话对该 topic 的最高订阅 QoS；
   3. 出锁后逐个会话 `send_publish`，投递 QoS = `min(消息 QoS, 订阅 QoS)`；
      每个连接的 `send` 用自己的 `_lock` 保证一次完整 `sendall`；
5. 返回推送数量；
6. QoS 1 → 给发布者回 PUBACK（在落库 + 推送之后，PUBACK 表示已接受）；
7. 发布者连接继续读下一个报文。

### 6.3 线程与并发

| 锁 | 保护什么 | 规则 |
| --- | --- | --- |
| `MqttMiddleware._lock`（RLock） | `_sessions` 在线表、`Session.subscriptions` | 发布时持锁取快照，**出锁再写 socket** |
| `Handler._lock` | 单连接的一次 `sendall` | 允许发布线程与控制台线程同时向一个连接推送 |
| `MqttEngine._write_lock` | 所有 SQLite 写 | 与 `BEGIN IMMEDIATE` 一起串行化，异常回滚 |

锁顺序固定为「中间件锁 → 引擎写锁」；发布路径先写引擎（释放）再拿中间件锁，
不会出现引擎锁等待中间件锁的反向顺序。SQLite 读用线程局部连接，WAL 下读
不阻塞写。控制台与 broker 同进程时直接复用 broker 的引擎，不另起进程。

### 6.4 存储模型

```sql
CREATE TABLE retained (
    topic   TEXT PRIMARY KEY,
    payload BLOB NOT NULL,
    qos     INTEGER NOT NULL DEFAULT 0,
    ts      REAL NOT NULL              -- Unix 秒，带小数
);
CREATE TABLE sessions (
    client_id TEXT PRIMARY KEY,
    clean     INTEGER NOT NULL DEFAULT 0,
    connected INTEGER NOT NULL DEFAULT 0,
    ts        REAL NOT NULL
);
CREATE TABLE subscriptions (
    client_id TEXT NOT NULL,
    filter    TEXT NOT NULL,
    qos       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (client_id, filter)
) WITHOUT ROWID;
```

- `retained`：topic → 最后一条保留消息，没有 TTL；
- `sessions`：一行一个 client id；`connected` 只服务控制台展示，
  broker 启动时统一清 0（进程崩溃不会留下假的在线状态）；
- `subscriptions`：只有 clean session=0 的订阅会落库；clean=1 断开时
  `DELETE` 会话行与订阅；
- 消息本身**不落日志表**：没有离线队列，普通 PUBLISH 不写盘。

### 6.5 will 与 keepalive 的收尾

连接线程退出统一走 `_cleanup()`：

1. 从在线表移除自己（只有仍是当前连接时才删）；
2. 若「已连接、非正常 DISCONNECT、broker 未关停、注册了 will，且不是
   clean=0 → clean=0 续用持久会话的顶号」→ 发布 will（retain 按 will 的 retain 处理）；
3. 仅当在线表里已没有同 client id 的新连接时，才执行会话清理：
   clean=1 → 删订阅 + 删会话行；clean=0 → `connected=0`，订阅保留；
4. 关闭 socket。

第 3 步的「仅当没有新连接」判断是为了处理顶号并发：旧连接收尾时不能删掉
新连接刚恢复的订阅。

---

## 7. 运维

### 7.1 数据文件

```
data/mqtt.db       主库
data/mqtt.db-wal   WAL
data/mqtt.db-shm   共享内存索引
```

备份：停服务后复制三个文件，或在服务运行时用 SQLite 在线备份：

```powershell
sqlite3 data/mqtt.db ".backup 'data/mqtt-backup.db'"
```

重置：停服务，删除 `data/mqtt.db*`。下次启动会重建空库（保留消息与持久订阅
都会丢失）。

### 7.2 日志

- 默认写 `logs/serve.log`，同时输出 stderr；
- `--no-log` 只输出到 stderr；
- `-v` 打开连接/断开与每条报文的 INFO 日志（含 client id、topic、QoS、
  推送数量）；
- 拒绝连接、QoS 2、协议错误都是 WARN；内部异常是 ERROR。

### 7.3 端口与监听

```powershell
python main.py serve
```

- 默认只监听 `127.0.0.1`；要让局域网设备连，显式 `--bind 0.0.0.0`；
- 端口被占用时 CLI 会打印占用进程与处理建议；`--force` 会结束占用进程
  （危险，确认目标后再用）；
- 控制台默认也没有登录鉴权，不要暴露到公网。

### 7.4 认证

- `auth = user:pass`（第一个冒号前是用户名，后面全部是密码，可以包含冒号）；
- 留空 = 允许匿名；
- 修改配置后需要重启进程；
- 密码是明文比较（`hmac.compare_digest`），适合本地/内网，不适合公网。

### 7.5 重启后的状态

| 状态 | 重启后 |
| --- | --- |
| retained 消息 | 保留（SQLite） |
| clean=0 的订阅 | 保留，重连 `session_present=1` |
| clean=1 的会话 | 不应存在；重启时即使有行也会在断开/启动阶段清掉 |
| 在线连接 | 全部断开 |
| will、未确认 QoS 1 | 不保留 |
| `connected` 标志 | 启动时统一清 0 |

---

## 8. 测试与覆盖

### 8.1 运行

```powershell
python -m unittest discover -s tests/mqtt -t .
```

只跑本模块，不依赖 paho-mqtt、mosquitto，也不碰其它中间件。

### 8.2 用例分布

共 **78** 个用例：

| 文件 | 用例数 | 覆盖点 |
| --- | ---: | --- |
| `tests/mqtt/test_connect.py` | 28 | CONNECT 成功、3.1/3.1.1、版本/协议名错误、client id 边界（3.1 与 3.1.1 都接受长 id、空 id + clean=0）、认证返回码、首包约束、重复 CONNECT、CONNECT 前 EOF/探活字节不刷 WARN |
| `tests/mqtt/test_publish.py` | 25 | QoS 0/1、PUBACK、通配符（`+`/`#`/`$SYS`/空层级）、QoS 降级、重叠订阅、retained 增删改与补发、retain 标志、二进制、DUP、大 payload、非法 topic、QoS 2 断开 |
| `tests/mqtt/test_session.py` | 16 | clean 0/1、session_present、订阅恢复、断开清理、顶号（will 两种组合）、will（异常/正常/retain/QoS）、keepalive 超时、PING、并发发布扇出 |
| `tests/mqtt/test_console.py` | 9 | 概览、retained 列表与 limit、会话清单、在线发布、离线只写 retained、非法 topic/QoS 2 拒绝 |

`tests/mqtt/helper.py` 提供进程内 broker 与手写字节的 `RawMqttClient`
（CONNECT / PUBLISH / SUBSCRIBE / UNSUBSCRIBE / PING / DISCONNECT 全部自己拼）。

### 8.3 已验证的行为

- CONNACK 的 0/1/2/4/5 返回码与「不回包直接断开」的边界；
- QoS 0/1 端到端收发与 PUBACK；
- `+`、`#`、`$SYS` 保护、`a//b` 空层级、`sport/#` 匹配父层级；
- retained 补发 retain=1、实时转发 retain=0、空 payload 删除、覆盖写；
- clean=1 清理、clean=0 恢复订阅与 `session_present=1`；
- 顶号关闭旧连接，并按会话续用规则决定是否发布旧 will、keepalive 1.5 倍超时、
  正常 DISCONNECT 不发 will；
- 三客户端 × 三发布线程的并发扇出；
- 控制台直接发布与离线只写 retained。

### 8.4 未覆盖

- `mosquitto_pub/sub` CLI 与 EMQX 客户端回归（本机只装了 paho-mqtt；真实 broker 已用
  paho + 裸 socket 覆盖）；
- TLS、WebSocket、MQTT 5、共享订阅；
- 长时间稳定性与万连接压测；
- 多进程同时打开同一个 `mqtt.db`（设计上不支持；控制台与 broker 同进程）。

---

## 9. 性能与容量

本机开发环境（Windows、Python 3.14.3、回环地址、64 字节 payload、单订阅者）
用 `tests/mqtt/helper.py` 的原始客户端实测：

| 场景 | 吞吐 | 单条耗时 |
| --- | ---: | ---: |
| QoS 0 发布 → 单订阅者收 | 约 5,700 条/秒 | 约 0.17 ms |
| QoS 1 发布 + PUBACK + 收 + PUBACK | 约 1,800 条/秒 | 约 0.56 ms |
| retained 写入 + 推送（500 个 topic） | 约 1,500 条/秒 | 约 0.65 ms |

数字只用于量级参考，会随 payload、订阅者数量、磁盘与并发度变化。

复杂度与容量边界：

- 一条 PUBLISH 的扇出是 `O(在线会话数 × 每会话过滤器数)`，纯内存匹配；
- retained 补发是 `O(retained 条数)` 全表扫 + 字符串匹配；保留消息通常很少，
  量大时建议自行加索引/分主题；
- 每个连接一个线程，连接数受线程栈与文件描述符限制；本项目定位是本地开发
  与中小规模内网，不是高并发公网 broker；
- 所有写共用一个 SQLite 写锁：retained 写与订阅持久化串行执行；
  纯 QoS 0 且不 retain 的转发不写盘，最快。

---

## 10. 与真实 Mosquitto / EMQX 的差异清单

| 维度 | 本实现 | Mosquitto / EMQX |
| --- | --- | --- |
| 协议版本 | 3.1.1 + 3.1 | 3.1 / 3.1.1 / 5.0 |
| QoS 2 | 不支持：PUBLISH QoS 2 断开；SUBSCRIBE 请求 2 降为 1 | 完整四步握手 |
| 离线消息 | 不排队，只恢复订阅 | clean=0 时按队列策略离线排队 |
| QoS 1 重传 | 不重传，pending 只在内存 | 定时重传、去重 |
| 会话过期 | 持久会话永久保留，直到 clean=1 连接覆盖 | 可配 session expiry |
| will | 不持久化；服务关停不发；异常/超时发；顶号时 clean=0→clean=0 不发、其它组合发 | 持久会话的 will 也会保存；有 will delay（v5） |
| keepalive 判定 | 1.5 × keepalive 严格超时 | 约 2 ×（受检查周期影响，语义一致） |
| retained | SQLite 单表，无过期 | 内存/磁盘，可配过期 |
| `$SYS` | 不生成指标；客户端可往 `$SYS/...` 发 | 自动生成 broker 指标；通常限制客户端发布 |
| 共享订阅 | 不支持（`$share/` 当普通字符串） | EMQX 支持 |
| 认证 | 单账号 `user:pass` 或匿名，无 ACL | 多用户、ACL、插件、JWT、mTLS 等 |
| TLS / WSS | 无 | 有 |
| 集群 / 桥接 | 无 | 有 |
| 最大报文 | 4 MiB（构造参数可调） | 可配，常见 256 MB |
| 连接数 | 单进程，每连接一线程 | 事件驱动，可到百万级 |
| 消息顺序 | 单连接内有序；跨连接不保证 | 单连接内有序；共享订阅另有规则 |
| 持久化 | 只存 retained 与订阅，不存消息 | 可持久化消息、会话、队列 |
| 保留消息转发 retain 标志 | 实时转发为 0，补发为 1（符合规范） | 相同 |

---

## 11. 扩展指南

### 11.1 新增一种报文处理

1. `server/mqtt/packets.py`：加类型常量、`TYPE_NAMES`、编码/解析函数；
2. `server/mqtt/core.py` 的 `_handle_packet`：按固定头标志位校验后分发；
3. `tests/mqtt/`：加手写字节用例（正常 + 标志位错误 + 截断）；
4. 更新本文档第 3、4 节与 `docs/completeness.json`（主控维护）。

### 11.2 实现 QoS 2

需要新增：

- 入站状态机：PUBLISH(QoS2) → 回 PUBREC → 收 PUBREL → 回 PUBCOMP；
- 出站状态机：PUBLISH(QoS2) → 收 PUBREC → 发 PUBREL → 收 PUBCOMP；
- 报文标识符去重表（按 client id + packet id，内存或 SQLite）；
- SUBSCRIBE 不再降级，SUBACK 回 2；
- 更新第 5、10 节的「未支持」说明。

当前 `MqttHandler.pending` 已经按 packet id 跟踪出站 QoS 1，可以复用为
QoS 2 的状态表起点。

### 11.3 离线消息队列

在 `engine.py` 加表，例如：

```sql
CREATE TABLE offline_messages (
    client_id TEXT NOT NULL,
    topic     TEXT NOT NULL,
    payload   BLOB NOT NULL,
    qos       INTEGER NOT NULL,
    ts        REAL NOT NULL
);
```

连接恢复订阅后按行推送，并定义上限/过期策略；注意 QoS 0 是否排队需要产品决策
（Mosquitto 默认不排队 QoS 0）。

### 11.4 按 topic 的 ACL

在 `MqttMiddleware.check_auth` 之后增加 `authorize(client_id, action, topic)`，
在 `_handle_subscribe` / `_handle_publish` 调用；3.1.1 没有「订阅失败」错误码
（SUBACK 只有 0/1/2），常见做法是回 `0x80` 或直接断开，需要明确取舍并写文档。

### 11.5 控制台扩展

- 后端：`server/console/mqtt.py` 加路由函数，复用 `ok()/fail()`；
- 前端：`ui/mqtt/index.js` 加卡片或弹窗，只用 `../assets/api.js`、
  `../assets/ui.js`、`../assets/icons.js`；
- 新增导航需要主控在 `ui/assets/app.js` 注册（本模块不直接改共享文件）。

### 11.6 改动时的注意事项

- 锁顺序：中间件锁 → 引擎写锁；发布路径不要在持有中间件锁时写 socket；
- 所有 SQLite 写必须走 `_write()`（`BEGIN IMMEDIATE`）；
- 顶号/收尾逻辑改动要保留「仅当在线表没有新连接时才清理持久化」这一条件；
- 任何行为变化都要同步更新第 4、5、10 节和测试。

---

## 12. FAQ / 排错

**Q：客户端连上就断开，看不到原因？**

看日志的 CONNACK return code：

- `1`：协议名是 `MQTT`/`MQIsdp`，但协议版本不是 3.1/3.1.1（例如 level 5 = MQTT 5）；
  协议名本身不认识时不会回 CONNACK，而是直接断开；
- `2`：client id 为空且 clean=0，或超过字段上限 65535 字节（实际不可达）；
- `4`：配置了 `auth` 但用户名/密码不对，或只带了用户名没带密码；
- `5`：服务端要求认证，但客户端没带用户名。

匿名 broker 不校验凭据，带不带用户名密码都接受。

**Q：`Connection Refused: not authorised`？**

服务端配置了 `auth`，客户端没带或带错凭据。用 `-u user -P pass`（mosquitto）
或 `username_pw_set()`（paho）。

**Q：client id 长度有限制吗？**

- MQTT 3.1.1（`MQTT` / level 4）与 MQTT 3.1（`MQIsdp` / level 3）都接受
  **1–65535 字节**的合法 UTF-8 client id（不含 U+0000），UUID、`hostname-pid`
  这类长 id 可以直接用；3.1 规范里的 23 字节只是「服务端必须支持」的下限，
  真实 Mosquitto 也不把它当拒绝上限；
- 空 client id + `clean session=1`：broker 自动生成 `auto-` 开头的 21 字节 id；
- 空 client id + `clean session=0`：回 `rc=2`。

**Q：订阅了 `#` 却收不到 `$SYS/...`？**

规范要求：`$` 开头的主题不被首层 `#` / `+` 匹配。要收就显式订阅 `$SYS/#`。
另外本 broker 不生成 `$SYS` 指标，只能收到其它客户端主动发到 `$SYS/...` 的消息。

**Q：新订阅者没收到 retained？**

检查发布时是否真的 `retain=1`；payload 为空的 retained 会删除而不会保存；
topic 必须完全匹配过滤器（区分大小写、`/` 分隔）。

**Q：clean=0 重连后 `session_present` 还是 0？**

- 第一次连接就是 clean=1；
- 上次连接后有人用同一 client id 以 clean=1 连接过（持久会话被清掉）；
- 数据文件被删除/更换。

**Q：两个客户端用同一个 client id 会怎样？**

新连接顶掉旧连接，旧连接一定收到 TCP 关闭。旧连接的 will 是否发布取决于会话是否
续用（对齐 Mosquitto 2.0.20）：旧 clean=0 且新连接也 clean=0 时视为续用持久会话，
**不发**旧 will；新连接 clean=1、或旧连接原本 clean=1 时**会发**。

**Q：DISCONNECT 之后 will 没发？**

这是正确行为：正常 DISCONNECT 不触发 will。只有 socket 异常、keepalive
超时、或被顶号且不满足「clean=0 → clean=0 续用持久会话」时才发。

**Q：连接空闲一会儿就被断开？**

服务端按 1.5 × keepalive 判超时。把 keepalive 调大、定期发 PINGREQ，或把
keepalive 设为 0 关闭超时（本实现支持）。

**Q：客户端 QoS 2 发布失败？**

本实现不支持 QoS 2，服务端会记日志并断开。把发布和订阅的 QoS 降到 0/1；
SUBSCRIBE 请求 2 会被降级为 1，SUBACK 里能看到。

**Q：控制台 `POST /api/mqtt/publish` 返回 `delivered: 0`？**

两种可能：没有在线订阅者；或控制台与 broker 不在同一进程（`broker:false`），
此时只会写 retained。确认 `GET /api/mqtt/overview` 里 `running` 为 `true`。

**Q：端口 1883 被占用？**

```
[serve] --mqtt 1883 端口已被占用：...
```

按提示加 `--force` 或换端口；Windows 上还要留意 Hyper-V/WSL 预留端口段
（`netsh interface ipv4 show excludedportrange protocol=tcp`）。

**Q：数据文件被锁 / database is locked？**

同一时间只允许一个进程写同一个 `mqtt.db`。不要同时起两个 `--mqtt` 指向
同一 `--data` 目录；控制台应与 broker 同进程启动。

**Q：中文 payload 乱码？**

MQTT payload 是任意字节，本 broker 原样转发；文本请统一用 UTF-8。控制台的
payload 输入框按 UTF-8 编码，二进制内容请用真实 MQTT 客户端发布；控制台的
retained 表遇到非 UTF-8 会显示 base64 标记。
