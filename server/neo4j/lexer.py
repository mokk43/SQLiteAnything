r"""Cypher 词法分析器（递归下降解析器的前半段）。

把查询文本切成 :class:`Token` 序列，供 :mod:`server.neo4j.parser` 消费。词法层只做
**无歧义** 的归一化，不做任何语法判断：

- 关键字大小写不敏感（``match`` / ``MATCH`` / ``Match`` 等价），统一归一化为大写，
  并且**关键字直接作为 token 的 ``type``**——所以 ``KEYWORDS`` 既是关键字集合，
  也是全部关键字 token 的 type 集合；
- 变量名 / 标签名 / 属性名的大小写必须保留（Cypher 标识符大小写敏感），它们统一是
  ``IDENT``，``value`` 保留原始拼写；
- 反引号标识符 ``\`my var\``` 总是 ``IDENT``（即使内容撞上关键字），内部 ``\`\``` 表示
  一个反引号；
- ``!=`` 归一化为 ``<>``（AST 里只有 ``<>`` 一种不等号）；
- 数字只支持十进制：``123`` / ``1.5`` / ``.5`` / ``1e10`` / ``1.2E-3``，**不支持**
  ``0x1F`` 这类十六进制；
- 每个 token 记录 ``pos`` / ``end``（源码字符偏移，左闭右开）与 ``line`` / ``column``
  （从 1 开始）：解析器的报错定位靠它，``Projection.text`` 也靠它从源码切片。

token 的 ``type`` 固定取值：``KEYWORDS`` 里的任意关键字，或 ``IDENT`` / ``NUMBER`` /
``STRING`` / ``PARAM`` / ``OP`` / ``EOF`` 之一。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

__all__ = ["KEYWORDS", "Token", "Lexer", "LexerError"]

#: Cypher 关键字（全部大写）。它们同时也是关键字 token 的 ``type``。
#:
#: 注意：``COUNT`` / ``EXISTS`` / ``ANY`` / ``NONE`` / ``SINGLE`` / ``REDUCE`` 这类
#: 名字**不是**关键字，按普通标识符走（后面接 ``(`` 就是函数调用）；``ALL`` 是关键字
#: （``UNION ALL``），但解析器额外允许它当函数名（``all(x)``）。
KEYWORDS: set[str] = {
    # 子句
    "MATCH", "OPTIONAL", "WHERE", "CREATE", "MERGE", "ON", "SET", "REMOVE",
    "DETACH", "DELETE", "UNWIND", "WITH", "RETURN", "CALL", "YIELD",
    "UNION", "ALL", "DISTINCT",
    # RETURN / WITH 修饰
    "ORDER", "BY", "ASC", "DESC", "SKIP", "LIMIT", "AS",
    # 表达式
    "AND", "OR", "XOR", "NOT", "IS", "NULL", "TRUE", "FALSE", "IN",
    "STARTS", "ENDS", "CONTAINS",
    "CASE", "WHEN", "THEN", "ELSE", "END",
}

#: 单字符运算符/标点。
_SINGLE_CHARS = "()[]{},.:;+-*/%^=<>|"

#: 双字符运算符 -> 归一化后的值（``!=`` 归一化为 ``<>``）。
_TWO_CHAR_OPS = {
    "<>": "<>", "<=": "<=", ">=": ">=", "!=": "<>",
    "=~": "=~", "..": "..", "+=": "+=",
}

#: 字符串转义表（``\uXXXX`` 单独处理）。
_ESCAPES = {
    "'": "'", '"': '"', "\\": "\\",
    "n": "\n", "t": "\t", "r": "\r", "b": "\b", "f": "\f",
}

_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")


def _is_ident_start(ch: str) -> bool:
    """标识符首字符：字母（含 Unicode 字母）或下划线。"""
    return ch.isalpha() or ch == "_"


def _is_ident_part(ch: str) -> bool:
    """标识符后续字符：字母、数字、下划线。"""
    return ch.isalnum() or ch == "_"


@dataclass(slots=True)
class Token:
    """一个词法单元。

    ``pos`` / ``end`` 是源码偏移（左闭右开），``line`` / ``column`` 从 1 开始；
    ``value`` 的含义随 ``type`` 变化：关键字是大写拼写、标识符是原始拼写、
    数字是 ``int`` / ``float``、字符串是解转义后的内容、参数是不带 ``$`` 的名字、
    运算符是归一化后的符号、``EOF`` 是 ``None``。
    """

    type: str
    value: Any = None
    pos: int = 0
    end: int = 0
    line: int = 1
    column: int = 1


class LexerError(Exception):
    """词法错误（未闭合字符串、未知字符等）。

    解析器会捕获它并转成带源码片段的 :class:`server.neo4j.errors.Neo4jError`，
    所以这里只需携带位置信息。
    """

    def __init__(self, message: str, pos: int = 0, line: int = 1,
                 column: int = 1) -> None:
        super().__init__(message)
        self.message = message
        self.pos = pos
        self.line = line
        self.column = column

    def __str__(self) -> str:  # pragma: no cover - 便于直接调试词法层
        return (f"{self.message} "
                f"(line {self.line}, column {self.column} (offset: {self.pos}))")


class Lexer:
    """把源码扫描成 token 列表；无回溯、单趟扫描。"""

    def __init__(self, text: str) -> None:
        self._text = text
        self._len = len(text)
        self._pos = 0
        self._line = 1
        self._column = 1

    # ------------------------------------------------------------ 公开接口

    def tokens(self) -> list[Token]:
        """返回全部 token，末尾一定有一个 ``EOF``（可重复调用，每次从头扫描）。"""
        self._pos = 0
        self._line = 1
        self._column = 1
        out: list[Token] = []
        while True:
            self._skip_trivia()
            if self._pos >= self._len:
                out.append(Token("EOF", None, self._len, self._len,
                                 self._line, self._column))
                return out
            out.append(self._next_token())

    # ------------------------------------------------------------ 位置推进

    def _peek_char(self, offset: int = 0) -> str:
        index = self._pos + offset
        if 0 <= index < self._len:
            return self._text[index]
        return ""

    def _advance(self, count: int = 1) -> None:
        """前进 ``count`` 个字符，同时维护行列号（``\\n`` 换行，其余只加列）。"""
        for _ in range(count):
            if self._pos >= self._len:
                return
            if self._text[self._pos] == "\n":
                self._line += 1
                self._column = 1
            else:
                self._column += 1
            self._pos += 1

    def _make(self, type_: str, value: Any, start: int, line: int,
              column: int) -> Token:
        return Token(type_, value, start, self._pos, line, column)

    # ------------------------------------------------------------ 空白与注释

    def _skip_trivia(self) -> None:
        """跳过空白、``//`` 行注释与 ``/* ... */`` 块注释。"""
        while self._pos < self._len:
            ch = self._text[self._pos]
            if ch.isspace():
                self._advance()
                continue
            if ch == "/" and self._peek_char(1) == "/":
                self._advance(2)
                while self._pos < self._len and self._text[self._pos] != "\n":
                    self._advance()
                continue
            if ch == "/" and self._peek_char(1) == "*":
                start, line, column = self._pos, self._line, self._column
                self._advance(2)
                closed = False
                while self._pos < self._len:
                    if (self._text[self._pos] == "*"
                            and self._peek_char(1) == "/"):
                        self._advance(2)
                        closed = True
                        break
                    self._advance()
                if not closed:
                    raise LexerError("Unterminated block comment",
                                     start, line, column)
                continue
            break

    # ------------------------------------------------------------ 分词

    def _next_token(self) -> Token:
        start, line, column = self._pos, self._line, self._column
        ch = self._text[self._pos]
        if ch in ("'", '"'):
            return self._read_string(ch, start, line, column)
        if ch == "`":
            return self._read_quoted_name(start, line, column)
        if ch == "$":
            return self._read_parameter(start, line, column)
        if ch.isdigit() or (ch == "." and self._peek_char(1).isdigit()):
            return self._read_number(start, line, column)
        if _is_ident_start(ch):
            return self._read_word(start, line, column)
        operator = self._read_operator(start, line, column)
        if operator is not None:
            return operator
        raise LexerError(f"Invalid input {ch!r}: unexpected character",
                         start, line, column)

    def _read_word(self, start: int, line: int, column: int) -> Token:
        """标识符或关键字。"""
        while self._pos < self._len and _is_ident_part(self._text[self._pos]):
            self._advance()
        word = self._text[start:self._pos]
        upper = word.upper()
        if upper in KEYWORDS:
            return self._make(upper, upper, start, line, column)
        return self._make("IDENT", word, start, line, column)

    def _read_quoted_name(self, start: int, line: int, column: int) -> Token:
        """反引号标识符；内部 `` `` `` 表示一个反引号。"""
        self._advance()
        chars: list[str] = []
        while True:
            if self._pos >= self._len:
                raise LexerError("Unterminated quoted identifier",
                                 start, line, column)
            ch = self._text[self._pos]
            if ch == "`":
                if self._peek_char(1) == "`":
                    chars.append("`")
                    self._advance(2)
                    continue
                self._advance()
                break
            chars.append(ch)
            self._advance()
        name = "".join(chars)
        if not name:
            raise LexerError("Invalid input '`': empty quoted identifier",
                             start, line, column)
        return self._make("IDENT", name, start, line, column)

    def _read_parameter(self, start: int, line: int, column: int) -> Token:
        """``$name``（名字允许字母数字下划线，也支持 ``$`a b` ``）。"""
        self._advance()
        if self._peek_char() == "`":
            quoted = self._read_quoted_name(self._pos, self._line, self._column)
            return self._make("PARAM", quoted.value, start, line, column)
        name_start = self._pos
        while self._pos < self._len and _is_ident_part(self._text[self._pos]):
            self._advance()
        name = self._text[name_start:self._pos]
        if not name:
            raise LexerError("Invalid input '$': parameter name is empty",
                             start, line, column)
        return self._make("PARAM", name, start, line, column)

    def _read_number(self, start: int, line: int, column: int) -> Token:
        """十进制数字：整数、小数、``.5`` 形式与指数形式。"""
        has_dot = False
        has_exponent = False
        if self._text[self._pos] == ".":
            has_dot = True
            self._advance()
            self._consume_digits()
        else:
            self._consume_digits()
            # ``1..3`` 里的 ``..`` 是范围运算符，不能被当成小数点
            if (self._peek_char() == "." and self._peek_char(1).isdigit()):
                has_dot = True
                self._advance()
                self._consume_digits()
        if self._peek_char() in ("e", "E"):
            probe = 1
            if self._peek_char(probe) in ("+", "-"):
                probe += 1
            if self._peek_char(probe).isdigit():
                self._advance()  # e/E
                if self._peek_char() in ("+", "-"):
                    self._advance()
                self._consume_digits()
                has_exponent = True
        raw = self._text[start:self._pos]
        value: Any = float(raw) if (has_dot or has_exponent) else int(raw)
        return self._make("NUMBER", value, start, line, column)

    def _consume_digits(self) -> None:
        while self._pos < self._len and self._text[self._pos].isdigit():
            self._advance()

    def _read_string(self, quote: str, start: int, line: int,
                     column: int) -> Token:
        """单/双引号字符串，支持 Cypher 的转义序列。"""
        self._advance()  # 开引号
        chars: list[str] = []
        while True:
            if self._pos >= self._len:
                raise LexerError("Unterminated string literal",
                                 start, line, column)
            ch = self._text[self._pos]
            if ch == quote:
                self._advance()
                break
            if ch == "\\":
                chars.append(self._read_escape(start, line, column))
                continue
            chars.append(ch)
            self._advance()
        return self._make("STRING", "".join(chars), start, line, column)

    def _read_escape(self, start: int, line: int, column: int) -> str:
        """读取一个反斜杠转义序列，返回它代表的字符。"""
        self._advance()  # 反斜杠
        if self._pos >= self._len:
            raise LexerError("Unterminated string literal", start, line, column)
        ch = self._text[self._pos]
        if ch in _ESCAPES:
            self._advance()
            return _ESCAPES[ch]
        if ch == "u":
            self._advance()
            digits = self._text[self._pos:self._pos + 4]
            if len(digits) < 4 or any(d not in _HEX_DIGITS for d in digits):
                raise LexerError(
                    "Invalid \\u escape: expected 4 hexadecimal digits",
                    self._pos, self._line, self._column)
            self._advance(4)
            return chr(int(digits, 16))
        raise LexerError(f"Invalid escape sequence '\\{ch}'",
                         self._pos, self._line, self._column)

    def _read_operator(self, start: int, line: int, column: int) -> Token | None:
        """运算符/标点；先试双字符（``<>`` ``..`` ``+=`` ...），再试单字符。"""
        pair = self._text[self._pos:self._pos + 2]
        if pair in _TWO_CHAR_OPS:
            self._advance(2)
            return self._make("OP", _TWO_CHAR_OPS[pair], start, line, column)
        ch = self._text[self._pos]
        if ch in _SINGLE_CHARS:
            self._advance()
            return self._make("OP", ch, start, line, column)
        return None
