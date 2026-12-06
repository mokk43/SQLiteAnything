"""Neo4j 兼容中间件的错误模型。

Bolt 的 FAILURE 消息需要两个字段：``code``（形如 ``Neo.ClientError.Statement.SyntaxError``）
和 ``message``。所有内部错误都收敛成 :class:`Neo4jError`，由连接层转成 FAILURE，
避免把 Python 异常细节漏给客户端（真实 Neo4j 也不会）。
"""
from __future__ import annotations

# ---------------------------------------------------------------- 错误码常量

#: 语法错误
SYNTAX_ERROR = "Neo.ClientError.Statement.SyntaxError"
#: 类型错误（对 Integer 取属性、把 Node 当字符串拼接等）
TYPE_ERROR = "Neo.ClientError.Statement.TypeError"
#: 算术错误（除零、对非数字做算术）
ARITHMETIC_ERROR = "Neo.ClientError.Statement.ArithmeticError"
#: 参数缺失
PARAMETER_MISSING = "Neo.ClientError.Statement.ParameterMissing"
#: 参数类型不对
INVALID_PARAMETER = "Neo.ClientError.Statement.InvalidParameter"
#: 语句级参数错误（SKIP/LIMIT 为负、LIMIT 不是整数等）
ARGUMENT_ERROR = "Neo.ClientError.Statement.ArgumentError"
#: 引用了不存在的变量
VARIABLE_NOT_DEFINED = "Neo.ClientError.Statement.SyntaxError"
#: 要删的实体不存在（例如 DELETE 后又访问）
ENTITY_NOT_FOUND = "Neo.ClientError.Statement.EntityNotFound"
#: 语法子集之外的能力（明确不支持）
NOT_SUPPORTED = "Neo.ClientError.Statement.NotSupported"
#: 过程/函数不存在
PROCEDURE_NOT_FOUND = "Neo.ClientError.Procedure.ProcedureNotFound"
#: 函数不存在
FUNCTION_NOT_FOUND = "Neo.ClientError.Procedure.FunctionNotFound"
#: 唯一约束冲突
CONSTRAINT_VALIDATION_FAILED = "Neo.ClientError.Schema.ConstraintValidationFailed"
#: 索引/约束的重名与不存在
INDEX_ALREADY_EXISTS = "Neo.ClientError.Schema.IndexAlreadyExists"
INDEX_NOT_FOUND = "Neo.ClientError.Schema.IndexNotFound"
CONSTRAINT_ALREADY_EXISTS = "Neo.ClientError.Schema.ConstraintAlreadyExists"
CONSTRAINT_NOT_FOUND = "Neo.ClientError.Schema.ConstraintNotFound"
#: 事务状态错误（在显式事务外 COMMIT、重复 BEGIN 等）
TRANSACTION_ERROR = "Neo.ClientError.Request.Invalid"
#: 认证失败
UNAUTHORIZED = "Neo.ClientError.Security.Unauthorized"
#: 服务端内部错误
UNKNOWN_ERROR = "Neo.DatabaseError.General.UnknownError"


class Neo4jError(Exception):
    """携带 Neo4j 错误码的异常。

    ``code`` 必须是完整错误码（客户端会按 ``Neo.ClientError`` / ``Neo.DatabaseError``
    前缀判断该不该关闭事务）。
    """

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message

    def __str__(self) -> str:  # pragma: no cover - 便于调试
        return f"{self.code}: {self.message}"

    def to_dict(self) -> dict:
        return {"code": self.code, "message": self.message}


# ---------------------------------------------------------------- 快捷构造


def syntax(message: str) -> Neo4jError:
    return Neo4jError(SYNTAX_ERROR, message)


def type_error(message: str) -> Neo4jError:
    return Neo4jError(TYPE_ERROR, message)


def arithmetic(message: str) -> Neo4jError:
    return Neo4jError(ARITHMETIC_ERROR, message)


def argument(message: str) -> Neo4jError:
    return Neo4jError(ARGUMENT_ERROR, message)


def not_supported(feature: str) -> Neo4jError:
    return Neo4jError(
        NOT_SUPPORTED,
        f"{feature} 不在本实现的 Cypher 子集内（见 docs/neo4j.md「未支持」）。",
    )


def constraint_violation(message: str) -> Neo4jError:
    return Neo4jError(CONSTRAINT_VALIDATION_FAILED, message)
