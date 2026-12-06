"""S3 兼容层错误族：每个错误带固定的 ``Code`` / ``Message`` / HTTP 状态码。

S3 的错误响应是 XML（不是 JSON），客户端（boto3 / aws cli）按 ``Code`` 映射异常类，
按 ``Message`` 生成异常文本，所以 ``code`` 必须与 AWS 的拼写完全一致，例如::

    <Error>
      <Code>NoSuchKey</Code>
      <Message>The specified key does not exist.</Message>
      <Resource>/bucket/key</Resource>
      <RequestId>4442587FB7D0A2F9</RequestId>
    </Error>

设计约定：

- 类属性 ``status`` / ``code`` / ``default_message`` 是默认值，实例化时可用
  关键字参数覆盖（例如给 ``InvalidArgument`` 换一条更具体的消息）；
- ``resource`` 既可在构造时给，也可在 ``body()`` 调用时给，后者优先；
- 其余关键字参数进入 ``extra``，按传入顺序序列化成 ``<Error>`` 的附加字段
  （AWS 用它们带 ``BucketName`` / ``Key`` / ``ArgumentName`` 等结构化上下文）。
"""
from __future__ import annotations

from typing import Any


class S3Error(Exception):
    """所有 S3 语义错误的基类：携带 HTTP 状态码与 S3 错误码。"""

    status: int = 500
    code: str = "InternalError"
    default_message: str = "We encountered an internal error. Please try again."

    def __init__(self, message: str = "", *, code: str | None = None,
                 status: int | None = None, resource: str | None = None,
                 **extra: Any) -> None:
        text = message or self.default_message
        super().__init__(text)
        #: 返回给客户端的 ``<Message>``。
        self.message: str = text
        if code is not None:
            self.code = code
        if status is not None:
            self.status = status
        #: 出错资源，通常是 ``/bucket`` 或 ``/bucket/key``。
        self.resource: str | None = resource
        #: 附加的 ``<Error>`` 字段（键即元素名，如 ``BucketName``）。
        self.extra: dict[str, Any] = dict(extra)

    def body(self, request_id: str, resource: str | None = None) -> bytes:
        """输出标准 S3 错误 XML（UTF-8 bytes）。

        委托 :func:`server.s3.xml.error_xml` 的构造逻辑；这里延迟导入以避免
        ``errors`` 与 ``xml`` 的循环依赖（``xml`` 需要 ``MalformedXML`` 等异常）。
        """
        from .xml import error_xml

        return error_xml(self, request_id, resource)

    def __repr__(self) -> str:  # pragma: no cover - 调试辅助
        return (f"<{type(self).__name__} status={self.status} "
                f"code={self.code!r} message={self.message!r}>")


class AccessDenied(S3Error):
    """403：凭证无效/匿名访问被拒。"""

    status = 403
    code = "AccessDenied"
    default_message = "Access Denied"


class SignatureDoesNotMatch(S3Error):
    """403：SigV4 签名校验失败。"""

    status = 403
    code = "SignatureDoesNotMatch"
    default_message = (
        "The request signature we calculated does not match the signature you "
        "provided. Check your key and signing method."
    )


class InvalidAccessKeyId(S3Error):
    """403：``AccessKeyId`` 不存在。"""

    status = 403
    code = "InvalidAccessKeyId"
    default_message = "The AWS Access Key Id you provided does not exist in our records."


class RequestTimeTooSkewed(S3Error):
    """403：请求时间与本地时间偏差超过允许值。"""

    status = 403
    code = "RequestTimeTooSkewed"
    default_message = "The difference between the request time and the current time is too large."


class NoSuchBucket(S3Error):
    """404：桶不存在。"""

    status = 404
    code = "NoSuchBucket"
    default_message = "The specified bucket does not exist"


class NoSuchKey(S3Error):
    """404：对象不存在。"""

    status = 404
    code = "NoSuchKey"
    default_message = "The specified key does not exist."


class NoSuchUpload(S3Error):
    """404：分片上传不存在（ID 非法或已 Abort/Complete）。"""

    status = 404
    code = "NoSuchUpload"
    default_message = (
        "The specified multipart upload does not exist. The upload ID might be "
        "invalid, or the multipart upload might have been aborted or completed."
    )


class BucketAlreadyOwnedByYou(S3Error):
    """409：桶已存在且属于自己（CreateBucket 幂等错误）。"""

    status = 409
    code = "BucketAlreadyOwnedByYou"
    default_message = (
        "Your previous request to create the named bucket succeeded and you already own it."
    )


class BucketNotEmpty(S3Error):
    """409：桶非空，不能删除。"""

    status = 409
    code = "BucketNotEmpty"
    default_message = "The bucket you tried to delete is not empty"


class InvalidBucketName(S3Error):
    """400：桶名不合法。"""

    status = 400
    code = "InvalidBucketName"
    default_message = "The specified bucket is not valid."


class InvalidArgument(S3Error):
    """400：参数名/参数值不合法。"""

    status = 400
    code = "InvalidArgument"
    default_message = "Invalid Argument"


class InvalidRequest(S3Error):
    """400：请求语义不合法（如不支持的条件组合）。"""

    status = 400
    code = "InvalidRequest"
    default_message = "Invalid Request"


class InvalidPart(S3Error):
    """400：Complete 引用了不存在的分片或 ETag 不匹配。"""

    status = 400
    code = "InvalidPart"
    default_message = (
        "One or more of the specified parts could not be found. The part might "
        "not have been uploaded, or the specified entity tag might not have "
        "matched the part's entity tag."
    )


class InvalidPartOrder(S3Error):
    """400：分片列表未按编号递增。"""

    status = 400
    code = "InvalidPartOrder"
    default_message = (
        "The list of parts was not in ascending order. Parts must be ordered by part number."
    )


class EntityTooLarge(S3Error):
    """400：请求体/对象超过配置上限。"""

    status = 400
    code = "EntityTooLarge"
    default_message = "Your proposed upload exceeds the maximum allowed object size."


class MalformedXML(S3Error):
    """400：请求体不是合法 XML，或不符合 S3 的 schema。"""

    status = 400
    code = "MalformedXML"
    default_message = (
        "The XML you provided was not well-formed or did not validate against "
        "our published schema"
    )


class InvalidDigest(S3Error):
    """400：``Content-MD5`` 校验失败。"""

    status = 400
    code = "InvalidDigest"
    default_message = "The Content-MD5 you specified is not valid."


class PreconditionFailed(S3Error):
    """412：``If-Match`` / ``If-Unmodified-Since`` 等条件不满足。"""

    status = 412
    code = "PreconditionFailed"
    default_message = "At least one of the pre-conditions you specified did not hold"


class InvalidRange(S3Error):
    """416：``Range`` 不可满足，响应需带 ``Content-Range: bytes */size``。"""

    status = 416
    code = "InvalidRange"
    default_message = "The requested range is not satisfiable"


class NotImplemented(S3Error):  # noqa: A001 - 名字与 S3 错误码保持一致
    """501：明确不支持的功能（报错而不是假装成功）。"""

    status = 501
    code = "NotImplemented"
    default_message = "A header you provided implies functionality that is not implemented"


class MethodNotAllowed(S3Error):
    """405：资源存在但该 HTTP 方法不允许。"""

    status = 405
    code = "MethodNotAllowed"
    default_message = "The specified method is not allowed against this resource."


class InternalError(S3Error):
    """500：兜底错误。"""

    status = 500
    code = "InternalError"
    default_message = "We encountered an internal error. Please try again."


__all__ = [
    "S3Error",
    "AccessDenied",
    "SignatureDoesNotMatch",
    "InvalidAccessKeyId",
    "RequestTimeTooSkewed",
    "NoSuchBucket",
    "NoSuchKey",
    "NoSuchUpload",
    "BucketAlreadyOwnedByYou",
    "BucketNotEmpty",
    "InvalidBucketName",
    "InvalidArgument",
    "InvalidRequest",
    "InvalidPart",
    "InvalidPartOrder",
    "EntityTooLarge",
    "MalformedXML",
    "InvalidDigest",
    "PreconditionFailed",
    "InvalidRange",
    "NotImplemented",
    "MethodNotAllowed",
    "InternalError",
]
