# S3 兼容中间件 · 实施规划（server/s3）

> 目标：像 Redis / Mongo / ES 一样做成**真协议端口**——`boto3` / `aws cli` / 任意
> SigV4 客户端直接打到 `python main.py serve（端口见 config.jsonc 的 services.s3.port）9000`，对象落 SQLite 单文件，
> 不做函数级模拟。完成后的使用文档见 [s3.md](s3.md)。
>
> 本轮只新增 `server/s3/`、`tests/test_s3_*`、`tests/s3/helper.py`、`docs/s3*`；
> **不改** `server/mongo/`、`server/neo4j/`、`server/es/` 及其测试（这些模块正在并行开发）。
> 共享注册文件（`server/__init__.py`、`server/cli.py`、`main.py`、`README.md`）由 lead
> 在最后统一做**最小追加**，避免和其它子智能体写冲突。

## 1. 验收标准

| 项 | 标准 |
|---|---|
| 协议 | HTTP/1.1、keep-alive、`Expect: 100-continue`、`Transfer-Encoding: chunked`、`aws-chunked` 解码、`Range`、HEAD |
| 认证 | AWS Signature V4 头认证 + 预签名 URL；`--s3-anonymous` 允许匿名；时钟偏差 ±15 分钟 |
| 客户端 | `boto3`（path-style endpoint）完成桶/对象/列举/复制/批量删除/分片上传全流程 |
| 桶 | CreateBucket / HeadBucket / ListBuckets / DeleteBucket / GetBucketLocation |
| 对象 | Put / Get / Head / Delete / Copy；ETag(MD5)、Content-Type、用户元数据、条件请求、单段 Range |
| 列举 | ListObjects V1 + V2：prefix / delimiter / max-keys / marker / continuation-token / encoding-type=url / fetch-owner |
| 批量 | DeleteObjects（最多 1000 个，quiet 模式，可选 Content-MD5 校验） |
| 分片 | Initiate / UploadPart / UploadPartCopy / Complete / Abort / ListParts / ListUploads |
| 存储 | `data/s3.db`（WAL）；对象数据 BLOB；元数据 FlatBuffers 编码后存 BLOB；无外部文件 |
| 测试 | 新增 ≥ 100 个 S3 用例；boto3 真客户端 + 裸 HTTP 双线；既有用例不回归 |
| 文档 | `docs/s3.md` 按 `docs/redis.md` 的 12 节模板；README 增补；含 BLOB vs 文件 I/O 的实测对比 |

**明确不做**（文档写清，遇到时报错而不是假装）：

- 多版本（versioning）、删除标记、对象锁/保留策略；
- 虚拟主机风格寻址（只支持 path-style，文档给出 `addressing_style='path'` 配置）；
- 跨区域复制、生命周期、通知、CORS 规则、静态网站、清单、Select、Inventory；
- 桶策略/ACL 的真实授权（ACL 只回显 owner 全权，PUT ACL 接受但不生效）；
- 分片最小 5MB 校验（本地小对象场景放宽，文档说明）；
- 分片上传的断点续传/上传进度持久化之外的语义（上传记录落库，可跨进程 Abort/List）；
- 预签名 POST（浏览器表单直传）、STS 临时凭证、SigV2；
- 单次请求体大于 `max_body`（默认 64MiB）的对象；分片 Complete 不校验合并后大小，但整块进内存；
  更大的文件建议走文件系统 + 存路径（后续扩展）。

## 2. 分层

```
boto3 / aws cli / curl（预签名 URL）
        │  HTTP/1.1 + XML + AWS SigV4
        ▼
server/s3/core.py       S3Middleware + S3Handler（连接循环：读帧、认证、解码、分发、错误兜底）
server/s3/http.py       HTTP 帧编解码（请求行/头/Content-Length/chunked/trailer/keep-alive/100-continue）
server/s3/sigv4.py      SigV4 头认证、预签名校验、aws-chunked 解码、测试用签名器
server/s3/commands.py   路由与操作实现：桶/对象/列举/复制/批量删除/分片
server/s3/engine.py     SQLite 存储引擎：桶/对象/分片上传/列举/事务
server/s3/fbs.py        FlatBuffers 最小编码器/解码器（对象元数据，零第三方依赖）
server/s3/xml.py        S3 XML 响应构造 + 请求体解析（Delete/Complete/CreateBucket）
server/s3/errors.py     S3Error 家族（Code/Message/HTTP status/Resource）
```

`server/daemon.py` 的 RESP 循环不适用；`Server`（accept + 每连接一线程）复用，
`Handler.serve_loop` 是既有扩展点。每个连接一个 `S3Engine`（一条 SQLite 连接），
与 ES 同构。

## 3. 冻结接口（子智能体按此实现，不得改名/改语义）

### 3.1 `http.py`（子智能体 H）

```python
MAX_HEADER_BYTES = 64 * 1024
MAX_BODY_BYTES = 64 * 1024 * 1024

class HttpError(Exception):
    status: int
    reason: str

class Request:
    method: str            # 大写
    target: str            # 原始 request-target
    raw_path: str          # 未解码 path（SigV4 用）
    path: str              # 百分号解码后的 path（路由用）
    raw_query: str
    version: str
    headers: dict[str, str]      # 键小写；同名头 ", " 合并
    body: bytes
    trailers: dict[str, str]     # chunked trailer（键小写），无则 {}
    keep_alive: bool
    def query(self) -> dict[str, list[str]]
    def query_one(self, name, default=None) -> str | None
    def header(self, name, default=None) -> str | None

class HttpResponse:
    def __init__(self, status=200, body: bytes = b"",
                 content_type: str = "application/xml",
                 headers: dict | None = None,
                 head_only: bool = False,
                 content_length: int | None = None)

class HttpConnection:
    def __init__(self, sock, *, max_body=MAX_BODY_BYTES, read_timeout=300.0)
    def read_request(self) -> Request | None     # None = 对端正常关闭
    def write_response(self, response: HttpResponse) -> None
    def close(self) -> None
```

语义要求：

- 请求行支持 origin-form 与 absolute-form；path 用 `unquote`，**不把 `+` 当空格**；
- 头大小写不敏感；`Content-Length` / `Transfer-Encoding: chunked` 二选一，同时出现以 chunked 为准；
- chunked：忽略 chunk 扩展，**收集 trailer** 到 `Request.trailers`（aws-chunked 的校验和在这里）；
- `Expect: 100-continue` 且确有 body 时先回 `HTTP/1.1 100 Continue`；
- HTTP/1.1 默认 keep-alive，`Connection: close` 关闭；HTTP/1.0 默认关闭；
- 响应恒带 `Content-Length` 与 `Connection`；`head_only=True` 时不发 body，
  `content_length` 显式给出时用它（HEAD object 要回对象大小），否则 0；
- 不加任何产品头（`X-Elastic-Product` 是 ES 的，S3 不要）；
- 帧错误抛 `HttpError`（400/413/431）并置 `keep_alive=False`；读写异常不冒泡。

### 3.2 `sigv4.py`（子智能体 A）

```python
ALGORITHM = "AWS4-HMAC-SHA256"
UNSIGNED_PAYLOAD = "UNSIGNED-PAYLOAD"
STREAMING_PAYLOADS = {
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
    "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
}

class AuthError(Exception):
    code: str            # "AccessDenied" / "SignatureDoesNotMatch" / "InvalidAccessKeyId" / ...
    message: str
    status: int = 403

def verify_request(request, *, access_key: str, secret_key: str,
                   region: str = "us-east-1", now: float | None = None,
                   max_skew: int = 900) -> None
    # 校验 Authorization 头或预签名 query；失败抛 AuthError。
    # 允许 access_key == "" 表示只校验匿名（由调用方决定是否调用）。

def decode_aws_chunked(body: bytes, trailers: dict[str, str] | None = None
                       ) -> tuple[bytes, dict[str, str]]
    # 输入已经是 HTTP 层按 Content-Length/chunked 取出的“编码后 body”；
    # 按 aws-chunked 帧剥离，返回 (真实数据, 合并后的 trailer)。

def sign_request(method: str, path: str, *, query: str = "", body: bytes = b"",
                 headers: dict[str, str] | None = None,
                 access_key: str, secret_key: str, region: str = "us-east-1",
                 now: float | None = None) -> dict[str, str]
    # 测试/客户端辅助：返回应附加的 Authorization 等头。

def presign(method: str, path: str, *, query: str = "", expires: int = 900,
            access_key: str, secret_key: str, region: str = "us-east-1",
            now: float | None = None) -> str
    # 返回完整 path?query（带 X-Amz-*），测试/文档用。
```

关键规则（对着 botocore 1.44 行为核对）：

- canonical URI 用 **客户端发来的 raw_path**（S3 不做路径归一化/双重编码）；
- canonical query：`parse_qsl(keep_blank_values=True)` → 每项 RFC3986 编码 → 按键、值排序；
  校验预签名时排除 `X-Amz-Signature`；
- canonical headers：只取 `SignedHeaders` 列出的头，值 trim + 连续空白折叠；必须含 `host`；
- payload hash：头认证取 `x-amz-content-sha256`（缺省则对 body 做 sha256）；预签名默认
  `UNSIGNED-PAYLOAD`；`STREAMING-*` 只校验字面量，不 hash body；
- 时效：`x-amz-date` 与本地时间偏差超过 `max_skew` → `RequestTimeTooSkewed`；
  预签名还要检查 `X-Amz-Expires`（0..604800）与过期；
- credential scope 的 region 用于派生签名密钥（不强制等于服务配置 region）；
- `decode_aws_chunked` 支持 `;chunk-signature=...` 扩展与末尾 trailer，校验帧长度，不校验每块签名。

### 3.3 `fbs.py`（子智能体 F）

```python
def dumps_meta(meta: dict) -> bytes
def loads_meta(data: bytes | None) -> dict
```

`meta` 约定（缺省值由 `loads_meta` 补齐）：

```python
{
  "content_type": "binary/octet-stream",
  "content_encoding": "",
  "content_language": "",
  "content_disposition": "",
  "cache_control": "",
  "expires": "",
  "storage_class": "STANDARD",
  "meta": {"user-key": "value"},      # 用户元数据，键小写
  "crc32": 0,                         # int | None
  "sha256": "",                       # hex | None
}
```

FlatBuffers schema（字段槽位固定，文件标识 `S3MT`）：

```fbs
table KeyValue { key:string; value:string; }
table ObjectMeta {
  content_type:string; content_encoding:string; content_language:string;
  content_disposition:string; cache_control:string; expires:string;
  storage_class:string; meta:[KeyValue]; crc32:uint; sha256:string;
}
root_type ObjectMeta;
```

实现要求：**零第三方依赖**的最小 FlatBuffers 编码/解码（table/vtable、string、vector of
tables、uint32），语义与官方 flatbuffers runtime 一致；测试用官方 runtime 交叉解码/编码
（未安装时 skip）。空 `meta`、超长/中文/emoji、二进制值、未知字段都要安全。

### 3.4 `errors.py` + `xml.py`（子智能体 X）

```python
class S3Error(Exception):
    status = 500
    code = "InternalError"
    def __init__(self, message: str = "", *, code=None, status=None,
                 resource: str | None = None, **extra)
    def body(self, request_id: str, resource: str | None = None) -> bytes

class AccessDenied(S3Error)          # 403
class SignatureDoesNotMatch(S3Error) # 403
class InvalidAccessKeyId(S3Error)    # 403
class RequestTimeTooSkewed(S3Error)  # 403
class NoSuchBucket(S3Error)          # 404
class NoSuchKey(S3Error)             # 404
class NoSuchUpload(S3Error)          # 404
class BucketAlreadyOwnedByYou(S3Error)  # 409
class BucketNotEmpty(S3Error)        # 409
class InvalidBucketName(S3Error)     # 400
class InvalidArgument(S3Error)       # 400
class InvalidRequest(S3Error)        # 400
class InvalidPart(S3Error)           # 400
class InvalidPartOrder(S3Error)      # 400
class EntityTooLarge(S3Error)        # 400
class MalformedXML(S3Error)          # 400
class InvalidDigest(S3Error)         # 400
class PreconditionFailed(S3Error)    # 412
class InvalidRange(S3Error)          # 416
class NotImplemented(S3Error)        # 501
class MethodNotAllowed(S3Error)      # 405
class InternalError(S3Error)         # 500
```

`xml.py` 构造器（全部返回 UTF-8 bytes；成功响应带 `xmlns="http://s3.amazonaws.com/doc/2006-03-01/"`，
**错误体 `<Error>` 不带 xmlns**——botocore 用 `root.tag == "Error"` 判错误，带命名空间会导致
`ClientError.response["Error"]["Code"]` 为空；真实 AWS S3 错误体也不带）：

```python
def error_xml(error: S3Error, request_id: str, resource: str | None = None) -> bytes
def list_buckets_xml(buckets: list[dict], owner: dict) -> bytes
def list_objects_xml(*, version: int, bucket: str, prefix: str, delimiter: str | None,
                     max_keys: int, is_truncated: bool, contents: list[dict],
                     common_prefixes: list[str], encoding_type: str | None = None,
                     continuation_token: str | None = None,
                     next_continuation_token: str | None = None,
                     start_after: str | None = None, marker: str | None = None,
                     next_marker: str | None = None, key_count: int | None = None,
                     owner: dict | None = None, fetch_owner: bool = False) -> bytes
def copy_result_xml(etag: str, last_modified: float) -> bytes
def initiate_upload_xml(bucket: str, key: str, upload_id: str) -> bytes
def complete_upload_xml(bucket: str, key: str, etag: str, location: str) -> bytes
def list_parts_xml(*, bucket, key, upload_id, parts, max_parts=1000,
                   part_number_marker=0, is_truncated=False,
                   next_part_number_marker=0) -> bytes
def list_uploads_xml(*, bucket, uploads, max_uploads=1000,
                     key_marker="", upload_id_marker="", is_truncated=False,
                     next_key_marker="", next_upload_id_marker="") -> bytes
def delete_result_xml(deleted: list[str], errors: list[dict], quiet: bool) -> bytes
def location_xml(region: str) -> bytes
def versioning_xml() -> bytes
def acl_xml(owner: dict) -> bytes
def parse_delete_objects(body: bytes) -> tuple[list[str], bool]      # (keys, quiet)
def parse_complete_upload(body: bytes) -> list[tuple[int, str]]      # (part_number, etag)
def parse_create_bucket(body: bytes) -> str | None                   # LocationConstraint
```

XML 解析必须拒绝 `<!DOCTYPE` / `<!ENTITY`，限制 body ≤ 1MiB，坏 XML → `MalformedXML`。
`contents` 元素字段：`key,size,etag,modified,storage_class`；`owner` 只有 fetch-owner 时输出。

### 3.5 `engine.py`（子智能体 E）

```python
class S3Engine:
    def __init__(self, path: str, *, create: bool = True)
    def close(self)

    # 桶
    def create_bucket(self, name: str, region: str) -> dict       # {"name","created","region"}
    def get_bucket(self, name: str) -> dict | None
    def list_buckets(self) -> list[dict]
    def delete_bucket(self, name: str) -> None                    # 非空 → BucketNotEmpty

    # 对象（data 全量在内存；meta 见 3.3）
    def put_object(self, bucket: str, key: str, data: bytes, meta: dict,
                   *, etag: str | None = None) -> dict            # 返回对象头 dict
    def get_object(self, bucket: str, key: str) -> dict | None    # 含 data
    def head_object(self, bucket: str, key: str) -> dict | None   # 不含 data
    def delete_object(self, bucket: str, key: str) -> bool
    def list_keys(self, bucket: str, prefix: str = "") -> list[dict]
        # 按键升序：[{"key","size","etag","modified"}]

    # 复制
    def copy_object(self, src_bucket: str, src_key: str,
                    dst_bucket: str, dst_key: str, meta: dict) -> dict

    # 分片
    def create_upload(self, bucket: str, key: str, meta: dict) -> dict
    def get_upload(self, upload_id: str) -> dict | None
    def put_part(self, upload_id: str, part_number: int, data: bytes) -> dict
    def list_parts(self, upload_id: str) -> list[dict]
    def complete_upload(self, upload_id: str,
                        parts: list[tuple[int, str]]) -> dict     # 校验 etag/顺序
    def abort_upload(self, upload_id: str) -> bool
    def list_uploads(self, bucket: str) -> list[dict]
```

语义要求：

- 对象行 `dict`：`bucket/key/size/etag/modified(float)/meta(dict)`，`get_object` 多 `data`；
- ETag 存**不带引号**的 hex；普通对象 = MD5(data)；分片对象 = `md5(拼接各 part 的 MD5 二进制) + "-N"`；
- `put_object` 自动补 `meta["crc32"]`（`zlib.crc32`）与 `meta["sha256"]`（hex）；
- 写命令一律 `BEGIN IMMEDIATE`；读走当前连接；WAL + `busy_timeout=5000`；
- 不存在的 bucket 抛 `NoSuchBucket`；不存在的 key 由 `get/head` 返回 None，`copy` 抛 `NoSuchKey`；
- `delete_object` 对不存在的 key 返回 False（命令层仍回 204，幂等）；
- `complete_upload` 校验 part 存在、ETag 匹配、编号严格递增；失败抛 `InvalidPart`/`InvalidPartOrder`；
- 所有时间存 epoch 秒（float），XML 格式化在 commands/xml 层做。

### 3.6 `commands.py` / `core.py`（子智能体 C）

```python
class Context:
    engine: S3Engine
    middleware: S3Middleware
    handler: S3Handler
    request_id: str

def dispatch(ctx: Context, request: http.Request) -> http.HttpResponse
```

`dispatch` 负责：认证（`sigv4.verify_request`）→ `aws-chunked` 解码 → 路由 → 调引擎 →
XML/二进制响应；所有 `S3Error`/`AuthError` 转 `error_xml`，未知异常转 `InternalError` 并
`log("ERROR", traceback)`。响应统一带：

```
x-amz-request-id: <16 hex>
x-amz-id-2: <base64 随机>
Date: <RFC1123>
Server: SQLiteAnything
```

`core.py`：

```python
class S3Middleware(Middleware):
    name = "s3"; default_port = 9000
    def __init__(self, config)   # data_dir/path, access_key, secret_key, region,
                                 # allow_anonymous, max_body, clock_skew
    def create_handler(sock, addr) -> S3Handler
    def close()

class S3Handler(Handler):
    def serve_loop(self) -> None
```

配置键：`data_dir`、`path`、`port`、`bind`、`access_key`、`secret_key`、`region`、
`allow_anonymous`、`max_body`、`clock_skew`。CLI 参数名见第 6 节。

## 4. 路由与操作矩阵

| 方法 | 路径 / query | 操作 | 备注 |
|---|---|---|---|
| GET | `/` | ListBuckets | Owner + Buckets |
| PUT | `/{bucket}` | CreateBucket | 解析 LocationConstraint |
| HEAD | `/{bucket}` | HeadBucket | 200/404 |
| DELETE | `/{bucket}` | DeleteBucket | 非空 409 |
| GET | `/{bucket}?location` | GetBucketLocation | us-east-1 回空 |
| GET | `/{bucket}?versioning` | GetBucketVersioning | 空配置（未启用） |
| PUT | `/{bucket}?versioning` | PutBucketVersioning | 501 NotImplemented |
| GET | `/{bucket}?acl` | GetBucketAcl | owner FULL_CONTROL |
| PUT | `/{bucket}?acl` | PutBucketAcl | 200（不生效） |
| GET | `/{bucket}?uploads` | ListMultipartUploads | |
| GET | `/{bucket}?list-type=2` | ListObjectsV2 | |
| GET | `/{bucket}` | ListObjectsV1 | |
| POST | `/{bucket}?delete` | DeleteObjects | Content-MD5 可选校验 |
| GET | `/{bucket}/{key}` | GetObject | Range/条件请求 |
| HEAD | `/{bucket}/{key}` | HeadObject | |
| PUT | `/{bucket}/{key}` | PutObject | 元数据/校验和 |
| PUT | `/{bucket}/{key}?partNumber=N&uploadId=U` | UploadPart | |
| PUT | `/{bucket}/{key}?partNumber=N&uploadId=U` + copy-source | UploadPartCopy | |
| POST | `/{bucket}/{key}?uploads` | CreateMultipartUpload | |
| POST | `/{bucket}/{key}?uploadId=U` | CompleteMultipartUpload | |
| DELETE | `/{bucket}/{key}?uploadId=U` | AbortMultipartUpload | 204 |
| GET | `/{bucket}/{key}?uploadId=U` | ListParts | |
| DELETE | `/{bucket}/{key}` | DeleteObject | 204（幂等） |
| PUT | `/{bucket}/{key}` + `x-amz-copy-source` | CopyObject | metadata-directive |
| POST | `/{bucket}?delete` | DeleteObjects | |

其它 `?tagging/policy/encryption/cors/lifecycle/replication/logging/notification/website/
object-lock` 一律 `NotImplemented`（501），文档列清。

## 5. 存储模型

```sql
buckets(name TEXT PRIMARY KEY, created REAL NOT NULL, region TEXT NOT NULL)
objects(bucket TEXT NOT NULL, key TEXT NOT NULL,
        size INTEGER NOT NULL, etag TEXT NOT NULL,
        meta BLOB NOT NULL, data BLOB NOT NULL,
        created REAL NOT NULL, modified REAL NOT NULL,
        PRIMARY KEY(bucket, key))
uploads(upload_id TEXT PRIMARY KEY, bucket TEXT NOT NULL, key TEXT NOT NULL,
        meta BLOB NOT NULL, created REAL NOT NULL)
parts(upload_id TEXT NOT NULL, part_number INTEGER NOT NULL,
      etag TEXT NOT NULL, size INTEGER NOT NULL, data BLOB NOT NULL,
      PRIMARY KEY(upload_id, part_number),
      FOREIGN KEY(upload_id) REFERENCES uploads(upload_id) ON DELETE CASCADE)
```

- WAL、`synchronous=NORMAL`、`foreign_keys=ON`、`busy_timeout=5000`；
- 一个连接一个 `S3Engine`；写 `BEGIN IMMEDIATE`，读直接 autocommit；
- 元数据 FlatBuffers BLOB 与 data 同行：一次 B-tree 查找即拿到「元数据 + 内容」，
  小对象避免文件系统 inode/dentry/路径解析开销（见 `docs/s3.md` 的实测）；
- 旧版本遗留的 `data/s3.db` 无需迁移（首版）。

## 6. CLI / 注册（lead 统一改）

```bash
python main.py serve（端口见 config.jsonc 的 services.s3.port）9000
python main.py serve（端口见 config.jsonc 的 services.s3.port）9000 --s3-access-key sqliteany --s3-secret-key s3cret
python main.py serve（端口见 config.jsonc 的 services.s3.port）9000 --s3-anonymous          # 仅本地调试
python main.py serve
```

`server/cli.py`：`PORTS` 加 `"s3"`；`--s3`（默认端口 9000）、`--s3-access-key`
（默认 `sqliteany`）、`--s3-secret-key`（默认 `sqliteany-secret`）、`--s3-region`
（默认 `us-east-1`）、`--s3-anonymous`（store_true）。`server/__init__.py` 的 `REGISTRY`
加 `"s3": ("server.s3", "S3Middleware")`。`main.py` 不加 CLI 子命令（S3 只有服务形态）。

## 7. 测试计划

| 文件 | 内容 | 客户端 |
|---|---|---|
| `tests/s3/test_fbs.py` | 元数据往返、空/中文/emoji/二进制、官方 runtime 交叉验证 | 直接调用 |
| `tests/s3/test_sigv4.py` | 头认证/预签名/错 key/错签名/时钟/aws-chunked 帧 | 直接调用 + botocore 交叉 |
| `tests/s3/test_http.py` | 请求行/头/chunked/trailer/100-continue/keep-alive/HEAD 长度/坏帧 | 裸 socket |
| `tests/s3/test_xml.py` | 各响应 XML 结构、转义、Delete/Complete/CreateBucket 解析、DOCTYPE 拒绝 | 直接调用 |
| `tests/s3/test_engine.py` | 桶/对象/列举/复制/分片/并发/事务回滚 | 直接调用 |
| `tests/s3/test_server.py` | boto3 全流程 + 裸 HTTP 协议细节 + 子进程 `main.py serve` 冒烟 | boto3 / socket |

- 所有 S3 用例必须能独立运行：`python -m unittest tests.s3.test_server -v`；
- boto3 未安装时集成测试 `skipUnless`，签名交叉验证同样 skip，不得让用例报 ImportError；
- 测试数据用临时目录/随机端口，退出清理；
- 目标：≥100 个 S3 用例，`server/s3` 行覆盖 ≥85%。

## 8. 任务拆分（子智能体）

| 编号 | 任务 | 文件所有权 | 依赖 |
|---|---|---|---|
| H | HTTP 帧层 + 测试 | `server/s3/http.py`、`tests/s3/test_http.py` | 无 |
| A | SigV4 + aws-chunked + 测试 | `server/s3/sigv4.py`、`tests/s3/test_sigv4.py` | 无 |
| F | FlatBuffers 元数据编解码 + 测试 | `server/s3/fbs.py`、`tests/s3/test_fbs.py` | 无 |
| X | 错误族 + XML 构造/解析 + 测试 | `server/s3/errors.py`、`server/s3/xml.py`、`tests/s3/test_xml.py` | 无 |
| E | SQLite 引擎 + 测试 | `server/s3/engine.py`、`tests/s3/test_engine.py` | F |
| C | 路由/命令 + core/__init__ + 集成测试 | `server/s3/commands.py`、`server/s3/core.py`、`server/s3/__init__.py`、`tests/s3/helper.py`、`tests/s3/test_server.py` | H,A,F,X,E |
| L | CLI/注册/README/文档/基准 | 共享文件 + `docs/s3.md` + `bench_s3.py` | C |
| R | 对抗式复检：真客户端、边界、文档一致性 | 只读，问题清单 | 全部 |

并行约束：H/A/F/X 第一波同时开工；E 在 F 完成后；C 在 H/A/F/X/E 完成后；L/R 最后。
子智能体**只能改自己名下的文件**；不得碰 mongo/neo4j/es、`main.py`、`server/cli.py`、
`server/__init__.py`、`README.md`（由 lead 统一改）。

## 9. 风险与对策

1. **SigV4 细节（raw path / query 排序 / 重复头）** → 用 botocore 独立签名做交叉验证，
   不自己签名自己验；预签名用 `requests` 真打。
2. **aws-chunked 与 `x-amz-content-sha256: STREAMING-*`** → HTTP 层保留 trailer，
   auth 只验字面量，解码后按真实数据存储；用 boto3 `upload_fileobj` 回归。
3. **XML 命名空间/字段顺序** → botocore 解析器对顺序不敏感，但字段名/嵌套必须精确；
   每个操作都有 boto3 端到端用例，不只看字符串。
4. **FlatBuffers 手写编码器** → 官方 runtime 交叉验证（解码我们的、我们解码官方的）；
   失败则降级为官方 runtime（记录依赖），不硬扛。
5. **大 body 内存** → 明确 64MiB 上限并回 `EntityTooLarge`；文档给大对象建议。
6. **并发写锁** → 每个连接一个 engine；WAL + `BEGIN IMMEDIATE` + busy_timeout；
   并发 PUT 用例验证无丢更新/无 `database is locked`。
