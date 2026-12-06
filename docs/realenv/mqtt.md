# MQTT 真实环境对齐（Mosquitto 2.0.23）

## 环境

| 项 | 值 |
| --- | --- |
| 真实端点 | `127.0.0.1:11883`，`eclipse-mosquitto:2.0.23` 容器 |
| 配置 | `realenv/mosquitto.conf`：`listener 1883 0.0.0.0`、`allow_anonymous true`、`persistence false` |
| 认证 | 匿名，无账号 |
| 模拟层 | `tests/realenv/harness.py::ParityCase` 自动起 `python main.py serve` 子进程 + 随机端口，两边可同时跑 |

对比用例：`tests/realenv/test_mqtt.py`，共 **23 条**（C 连接 8、S 会话/retained/will 10、D 收发 5）。
两条客户端链路：手写字节的 `RawMqtt`（用于断言报文类型/标志位/返回码）与官方 `paho-mqtt`
（互通性）。所有用例使用唯一主题前缀 `parity-mqtt/<uuid>/...` 与唯一 client id，
`tearDown` 清空自己写入的 retained、并用 clean=1 连接清掉持久会话；不碰别人的 topic。

## 结果（2026-12-06）

| 命令 | 结果 |
| --- | --- |
| `SQLITEANY_E2E_TARGET='real' python -m unittest tests.realenv.test_mqtt -v` | Ran 23 / **OK**（14.2s） |
| `SQLITEANY_E2E_TARGET='sim' python -m unittest tests.realenv.test_mqtt -v` | Ran 23 / **OK**（20.0s） |
| `python -m unittest tests.e2e.test_mqtt` | Ran 7 / **OK** |
| `python -m unittest discover -s tests/mqtt -t .` | Ran 78 / **OK** |

## 差异表

| # | 现象 | 真实 Mosquitto 2.0.23 | 模拟层原行为 | 处理 |
| ---: | --- | --- | --- | --- |
| 1 | CONNECT 的 protocol name 不是 `MQTT` / `MQIsdp`（含 `mqtt` 小写、`HTTP`） | **不回 CONNACK，直接断开** | 回 CONNACK `rc=1` 再断开 | 改为协议错误直接断开；只有「协议名正确、level 不支持」才回 `rc=1`（`packets.py::parse_connect`） |
| 2 | 匿名 broker，CONNECT 只带 username、不带 password | `rc=0`（无凭据可校验，不报错） | `rc=4` | 匿名分支先放行；配置了 `auth` 时才按凭据不完整处理（`core.py::MqttMiddleware.check_auth`） |
| 3 | MQTT 3.1（`MQIsdp`/3）client id 24/30/64 字节 | `rc=0`（3.1 的 23 字节只是「必须支持」下限，不是拒绝上限） | `rc=2` | 取消 3.1 的 23 字节硬限制，统一按字段上限 65535（`session.py` 常量、`packets.py::parse_connect`） |
| 4 | 同 client id 顶号时旧连接的 will | **clean=0 → clean=0 不发**；clean=0 → clean=1、clean=1 → 任意 都发 | 一律发旧 will | 顶号时按「旧会话与新的持久会话续用」判定 `suppress_will`（`core.py::MqttMiddleware.attach`、`MqttHandler._cleanup`） |
| 5 | 一次 SUBSCRIBE 里多个重叠过滤器都命中同一条 retained | 每个新订阅各补发一条（同一 topic 会收到多条） | 按 topic 去重，只补一条 | 去掉 `seen` 去重，逐过滤器补发（`core.py::MqttHandler._handle_subscribe`） |
| 6 | keepalive 超时断开时间 | 实测约 **2× keepalive**（2→4.2s、3→6.0s、5→11.9s，受检查周期影响） | 严格 1.5× keepalive | 不改实现（1.5× 是规范下限，语义类别一致：静默断开、PING 可续命）；测试断言放宽为「静默连接在 1.5×–3× 窗口内被断开」 |

已核对一致、未改实现的点：CONNACK 的 `session_present`/`rc`、空 client id + clean=0 → `rc=2`、
未知/CONNECT 前首包直接断开、SUBACK 逐过滤器授予 QoS、UNSUBACK 回显报文标识符、
QoS 0/1 双向收发与 PUBACK 回显、`+`/`#` 通配符（含 `#` 匹配父层级）、retained 补发
（retain=1、QoS 按 `min` 降级）、实时转发 retain=0、空 payload 清空 retained、
`clean=0` 重连恢复订阅、`clean=1` 清会话、异常断开发 will / 正常 DISCONNECT 不发、
非法过滤器与 SUBSCRIBE 报文标识符 0 直接断开、含 U+0000 的 client id 直接断开、
0x00–0xFF 二进制 payload 原样往返。

## 修复清单

| 文件:函数 | 改动 |
| --- | --- |
| `server/mqtt/packets.py::parse_connect` | 未知 protocol name → `ProtocolError`（不回 CONNACK）；已知 name 但 level 不匹配 → `ConnectError(1)`；去掉 3.1 的 23 字节 client id 限制 |
| `server/mqtt/session.py`（常量） | `MAX_CLIENT_ID_BYTES` 统一为 65535，删除 `MAX_CLIENT_ID_BYTES_V311` |
| `server/mqtt/core.py::MqttMiddleware.check_auth` | 匿名 broker 先放行，不再把「username-only」判成 `rc=4` |
| `server/mqtt/core.py::MqttMiddleware.attach` | 顶号时计算 `old.suppress_will`（仅 clean=0→clean=0 为真） |
| `server/mqtt/core.py::MqttHandler._cleanup` | will 发布条件加入 `not self.suppress_will`；顶号收尾原因写入日志 |
| `server/mqtt/core.py::MqttHandler._handle_subscribe` | retained 补发不再按 topic 去重，按每个匹配订阅各补一条 |
| `tests/mqtt/test_connect.py` | 按真实行为修正：未知协议名断开、3.1 长 client id 接受、匿名接受 username-only |
| `tests/mqtt/test_session.py` | 顶号 will 拆成两条：clean=0→clean=0 不发、clean=0→clean=1 发 |
| `tests/e2e/test_mqtt.py` | 未改（原有断言与新行为不冲突） |

## Documented gap（真实可用、模拟层明确不支持）

| 能力 | 真实 Mosquitto | 模拟层（明确缺口） | 用例 |
| --- | --- | --- | --- |
| QoS 2 订阅 | SUBACK 授予 `2` | 降级为 `1`，SUBACK 返回 1 | `test_d05_qos2_documented_gap` |
| QoS 2 发布 | 回 PUBREC（完整四步握手） | 记 WARN 并**断开连接** | `test_d05_qos2_documented_gap` |
| 离线队列 | clean=0 会话离线期间的 QoS 1 消息排队，重连补发 | 只恢复订阅，不排队 | `test_s09_offline_queue_documented_gap` |
| QoS 1 重传 | 持久会话重连后重传未确认消息，`DUP=1` | 只做内存跟踪，不重传 | `test_s10_qos1_redelivery_documented_gap` |

另有文档已列、本次未测的边界：TLS/WebSocket、MQTT 5、`$SYS` 指标、共享订阅、桥接/集群。
`is_real` 分支的用例保证真实侧跑完整语义、模拟层侧断言其明确的缺口行为，两边都绿。

## 未对齐 / 风险

- keepalive 判定时序：模拟层 1.5×、真实约 2×。属于实现检查周期差异，不改变「静默会被断开、
  PINGREQ 可续命」的语义；未改模拟层（1.5× 更严格且符合规范下限）。
- 顶号 will 规则已按镜像 Mosquitto 2.0.23 复测；若升级后行为变化，
  `tests/realenv/test_mqtt.py::test_c04_duplicate_client_id_takeover` 会直接暴露。
- 真实 Mosquitto 是共享容器；用例只操作自有 `parity-mqtt/<uuid>/...` 主题与
  `parity-*` client id，未做 FLUSH、未删除他人 retained。
- 无共享代码改动需求：本次只改 `server/mqtt/`、`tests/mqtt/`、`tests/realenv/test_mqtt.py`
  与 MQTT 自己的文档条目。
