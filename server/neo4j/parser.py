"""Cypher 递归下降语法分析器：token 序列 -> :mod:`server.neo4j.ast`。

语法面严格对齐 ``docs/neo4j-plan.md`` 第 6 节的子集，**超出范围的写法一律报语法错误**
（``Neo4jError(code=SYNTAX_ERROR)``），不做"尽力而为"的猜测，例如 ``CALL { }`` 子查询、
``EXPLAIN`` / ``PROFILE``、``CREATE INDEX`` / ``CREATE CONSTRAINT``、模式表达式。

表达式分层（由低到高，与 Cypher 优先级表一致，每个方法一段 docstring 对应一条文法）::

    _parse_expr           := _parse_or
    _parse_or             := _parse_xor        ('OR'  _parse_xor)*
    _parse_xor            := _parse_and        ('XOR' _parse_and)*
    _parse_and            := _parse_not        ('AND' _parse_not)*
    _parse_not            := 'NOT' _parse_not | _parse_comparison
    _parse_comparison     := _parse_additive (比较 / IS [NOT] NULL / IN /
                                              STARTS WITH / ENDS WITH / CONTAINS / =~)*
    _parse_additive       := _parse_multiplicative (('+' | '-') _parse_multiplicative)*
    _parse_multiplicative := _parse_unary      (('*' | '/' | '%') _parse_unary)*
    _parse_unary          := ('+' | '-') _parse_unary | _parse_power
    _parse_power          := 后缀链 ('^' _parse_unary)*                # 右结合
    后缀链                 := 原子 ('.' key | '[' 下标或切片 ']' | ':' Label)*
    原子                   := 字面量 | 参数 | 变量 | 函数调用 | CASE |
                              '(' 表达式 ')' | 列表 | 映射

``Projection.text`` 用 token 的 ``pos`` / ``end`` 从源码切片（去掉首尾空白），
保证无别名时列名与用户写的表达式一致（``n.name`` / ``count(*)`` / ``n``）。

注意 ``^`` 比一元 ``±`` 优先级**高**（``-2^2`` == ``-(2^2)`` == ``-4``，与真实
Neo4j 一致），且 ``^`` 的右操作数走 ``_parse_unary``，所以 ``2^-1`` 也能解析。
"""
from __future__ import annotations

from typing import Any

from . import ast, errors
from .errors import Neo4jError
from .lexer import KEYWORDS, Lexer, LexerError, Token

__all__ = ["parse", "parse_query"]

#: 允许当函数名使用的关键字（``all(x)`` 是函数，``UNION ALL`` 里是关键字）。
_FUNCTION_KEYWORDS = frozenset({"ALL"})

#: 允许带 ``DISTINCT`` 的聚合函数（其余函数写 DISTINCT 直接报错）。
_DISTINCT_FUNCTIONS = frozenset({"count", "sum", "avg", "min", "max", "collect"})

#: 本实现不支持的建模式命令（``CREATE INDEX`` / ``CREATE CONSTRAINT``）。
_SCHEMA_COMMANDS = frozenset({"INDEX", "CONSTRAINT", "FULLTEXT", "LOOKUP"})

#: 比较类运算符。
_COMPARISON_OPS = frozenset({"=", "<>", "<", "<=", ">", ">=", "=~"})

#: 子句首个关键字，用于错误提示。
_CLAUSE_STARTERS = ("MATCH, OPTIONAL MATCH, CREATE, MERGE, SET, REMOVE, "
                    "DELETE, DETACH DELETE, UNWIND, WITH, RETURN, CALL")


def _format_error(text: str, message: str, pos: int, line: int,
                  column: int) -> str:
    """拼出 Neo4j 风格的错误文本：消息 + 行列号 + 源码行 + 脱字符。"""
    lines = text.splitlines() or [""]
    index = min(max(line - 1, 0), len(lines) - 1)
    snippet = lines[index]
    caret = " " * max(column - 1, 0) + "^"
    return (f"{message} (line {line}, column {column} (offset: {pos}))\n"
            f"\"{snippet}\"\n{caret}")


def _token_name(token: Token, text: str) -> str:
    """标识符名字的原始拼写。

    ``IDENT`` 直接用 ``value``（已去掉反引号/解转义）；关键字 token 的 ``value``
    是大写归一化后的拼写，所以要回到源码切片，才能保留 ``:Order`` / ``n.type``
    这类"撞关键字的名字"的大小写。
    """
    if token.type == "IDENT":
        return token.value
    return text[token.pos:token.end]


class _Parser:
    """一次性递归下降解析器；实例不可复用（解析完即丢弃）。"""

    def __init__(self, text: str) -> None:
        self._text = text
        try:
            self._tokens = Lexer(text).tokens()
        except LexerError as exc:
            raise errors.syntax(_format_error(
                text, exc.message, exc.pos, exc.line, exc.column)) from None
        self._index = 0
        self._prev = self._tokens[0]

    # ------------------------------------------------------------ 游标

    def _peek(self, ahead: int = 0) -> Token:
        index = min(self._index + ahead, len(self._tokens) - 1)
        return self._tokens[index]

    def _advance(self) -> Token:
        token = self._tokens[self._index]
        self._prev = token
        if token.type != "EOF":
            self._index += 1
        return token

    def _check(self, type_: str) -> bool:
        return self._peek().type == type_

    def _check_op(self, value: str) -> bool:
        token = self._peek()
        return token.type == "OP" and token.value == value

    def _expect(self, type_: str, expected: str) -> Token:
        if not self._check(type_):
            raise self._error(expected)
        return self._advance()

    def _expect_op(self, value: str, expected: str) -> Token:
        if not self._check_op(value):
            raise self._error(expected)
        return self._advance()

    # ------------------------------------------------------------ 错误

    def _error(self, expected: str, token: Token | None = None) -> Neo4jError:
        """通用语法错误：``Invalid input 'X': expected ... (line L, column C ...)``。"""
        tok = token if token is not None else self._peek()
        if tok.type == "EOF":
            message = f"Unexpected end of input: expected {expected}"
        else:
            raw = self._text[tok.pos:tok.end]
            message = f"Invalid input '{raw}': expected {expected}"
        return errors.syntax(_format_error(
            self._text, message, tok.pos, tok.line, tok.column))

    def _unsupported(self, token: Token, message: str) -> Neo4jError:
        """子集之外的明确报错（同样带行列号与源码片段）。"""
        return errors.syntax(_format_error(
            self._text, message, token.pos, token.line, token.column))

    def _token_text(self, start: int, end: int) -> str:
        return self._text[start:end].strip()

    def _check_page_literal(self, expr: ast.Expr, token: Token) -> None:
        """``SKIP`` / ``LIMIT`` 的字面量必须是非负整数（真实 Neo4j 在解析期就报错）。

        参数（``$n``）与其它表达式留给执行期判断，那边按 ``ArgumentError`` 报。
        """
        value: Any = None
        if isinstance(expr, ast.Literal) and not isinstance(expr.value, bool):
            if isinstance(expr.value, (int, float)):
                value = expr.value
        elif (isinstance(expr, ast.Unary) and expr.op == "-"
              and isinstance(expr.operand, ast.Literal)
              and isinstance(expr.operand.value, int)
              and not isinstance(expr.operand.value, bool)):
            value = -expr.operand.value
        if value is None:
            return
        if isinstance(value, int) and value >= 0:
            return
        raise self._unsupported(
            token,
            f"Invalid input. '{value}' is not a valid value. "
            "Must be a non-negative integer.")

    # ------------------------------------------------------------ 语句

    def parse_statement(self) -> ast.Statement:
        """``statement := query ('UNION' ['ALL'] query)* [';'...]``"""
        first = self._peek()
        if first.type == "IDENT" and first.value.upper() in ("EXPLAIN", "PROFILE"):
            raise self._unsupported(
                first,
                f"{first.value.upper()} 不在本实现的 Cypher 子集内"
                "（只解析并执行查询本身）")
        parts = [self._parse_query()]
        union_all: list[bool] = []
        while self._check("UNION"):
            self._advance()
            is_all = False
            if self._check("ALL"):
                self._advance()
                is_all = True
            union_all.append(is_all)
            parts.append(self._parse_query())
        # 允许一个多余的分号结尾；语句中间或连续多余的分号都报错
        if self._check_op(";"):
            self._advance()
        if not self._check("EOF"):
            raise self._error("end of input")
        return ast.Statement(parts=parts, union_all=union_all)

    def _parse_query(self) -> ast.Query:
        """``query := clause+``（遇到 ``UNION`` / ``;`` / EOF 结束）。"""
        clauses: list[ast.Clause] = []
        while True:
            token = self._peek()
            if token.type in ("EOF", "UNION"):
                break
            if token.type == "OP" and token.value == ";":
                break
            clauses.append(self._parse_clause())
        if not clauses:
            raise self._error(f"a clause ({_CLAUSE_STARTERS})")
        return ast.Query(clauses=clauses)

    # ------------------------------------------------------------ 子句

    def _parse_clause(self) -> ast.Clause:
        """``clause := MATCH | OPTIONAL MATCH | CREATE | MERGE | SET | REMOVE
        | [DETACH] DELETE | UNWIND | WITH | RETURN | CALL``（``WHERE`` 只能附属）。"""
        token = self._peek()
        kind = token.type

        if kind == "MATCH":
            self._advance()
            pattern = self._parse_pattern()
            return ast.Match(pattern=pattern, optional=False,
                             where=self._parse_optional_where())

        if kind == "OPTIONAL":
            self._advance()
            self._expect("MATCH", "MATCH after OPTIONAL")
            pattern = self._parse_pattern()
            return ast.Match(pattern=pattern, optional=True,
                             where=self._parse_optional_where())

        if kind == "CREATE":
            self._advance()
            nxt = self._peek()
            if nxt.type == "IDENT" and nxt.value.upper() in _SCHEMA_COMMANDS:
                raise self._unsupported(
                    nxt,
                    f"CREATE {nxt.value.upper()} 不在本实现的 Cypher 子集内"
                    "（只支持 CREATE 图模式）")
            return ast.Create(pattern=self._parse_pattern())

        if kind == "MERGE":
            return self._parse_merge()

        if kind == "SET":
            self._advance()
            return ast.Set(items=self._parse_set_items())

        if kind == "REMOVE":
            self._advance()
            return ast.Remove(items=self._parse_remove_items())

        if kind == "DELETE":
            self._advance()
            return ast.Delete(exprs=self._parse_expr_list(), detach=False)

        if kind == "DETACH":
            self._advance()
            self._expect("DELETE", "DELETE after DETACH")
            return ast.Delete(exprs=self._parse_expr_list(), detach=True)

        if kind == "UNWIND":
            self._advance()
            expr = self._parse_expr()
            self._expect("AS", "AS after the UNWIND expression")
            variable = self._expect_variable("a variable name after AS")
            return ast.Unwind(expr=expr, variable=variable)

        if kind == "WITH":
            self._advance()
            items, distinct, where, order_by, skip, limit = self._parse_projection(
                allow_where=True)
            return ast.With(items=items, distinct=distinct, where=where,
                            order_by=order_by, skip=skip, limit=limit)

        if kind == "RETURN":
            self._advance()
            items, distinct, _where, order_by, skip, limit = self._parse_projection(
                allow_where=False)
            return ast.Return(items=items, distinct=distinct,
                              order_by=order_by, skip=skip, limit=limit)

        if kind == "CALL":
            return self._parse_call()

        if kind == "WHERE":
            raise self._unsupported(
                token,
                "WHERE 只能作为 MATCH / OPTIONAL MATCH / WITH / YIELD 的附属子句，"
                "不能独立成句")

        raise self._error(f"a clause ({_CLAUSE_STARTERS})")

    def _parse_merge(self) -> ast.Merge:
        """``MERGE pattern ('ON' 'CREATE' 'SET' ... | 'ON' 'MATCH' 'SET' ...)*``"""
        self._expect("MERGE", "MERGE")
        pattern = self._parse_pattern()
        on_create: list[ast.SetItem] = []
        on_match: list[ast.SetItem] = []
        while self._check("ON"):
            self._advance()
            if self._check("CREATE"):
                self._advance()
                self._expect("SET", "SET after ON CREATE")
                on_create.extend(self._parse_set_items())
            elif self._check("MATCH"):
                self._advance()
                self._expect("SET", "SET after ON MATCH")
                on_match.extend(self._parse_set_items())
            else:
                raise self._error("CREATE or MATCH after ON")
        return ast.Merge(pattern=pattern, on_create=on_create, on_match=on_match)

    def _parse_call(self) -> ast.Call:
        """``CALL name '(' [expr (',' expr)*] ')' ['YIELD' item (',' item)*]
        ['WHERE' expr]``"""
        self._expect("CALL", "CALL")
        if self._check_op("{"):
            raise self._unsupported(
                self._peek(), "CALL { } 子查询不在本实现的 Cypher 子集内")
        name = self._parse_qualified_name()
        self._expect_op("(", "'(' after the procedure name")
        args: list[ast.Expr] = []
        if not self._check_op(")"):
            args.append(self._parse_expr())
            while self._check_op(","):
                self._advance()
                args.append(self._parse_expr())
        self._expect_op(")", "')' to close the procedure call")
        yields: list[ast.Projection] | None = None
        if self._check("YIELD"):
            self._advance()
            yields = [self._parse_projection_item()]
            while self._check_op(","):
                self._advance()
                yields.append(self._parse_projection_item())
        where = self._parse_optional_where()
        return ast.Call(name=name, args=args, yields=yields, where=where)

    def _parse_qualified_name(self) -> str:
        """过程名：``db.labels`` / ``dbms.components`` 这类点分名字。"""
        parts = [self._expect_name("a procedure name")]
        while self._check_op("."):
            self._advance()
            parts.append(self._expect_name("a procedure name after '.'"))
        return ".".join(parts)

    def _parse_optional_where(self) -> ast.Expr | None:
        if self._check("WHERE"):
            self._advance()
            return self._parse_expr()
        return None

    def _parse_expr_list(self) -> list[ast.Expr]:
        """逗号分隔的表达式列表（``DELETE a, b`` 用）。"""
        exprs = [self._parse_expr()]
        while self._check_op(","):
            self._advance()
            exprs.append(self._parse_expr())
        return exprs

    # ------------------------------------------------------------ SET / REMOVE

    def _parse_set_items(self) -> list[ast.SetItem]:
        """``SET item (',' item)*``（``MERGE ... ON CREATE/ON MATCH`` 复用）。"""
        items = [self._parse_set_item()]
        while self._check_op(","):
            self._advance()
            items.append(self._parse_set_item())
        return items

    def _parse_set_item(self) -> ast.SetItem:
        """``SET`` 的一项：``target.key = expr`` / ``target += expr`` /
        ``target = expr`` / ``target:Label[:Label]``。"""
        start = self._peek()
        target = self._parse_target()
        if self._check_op(":"):
            labels = self._parse_label_list()
            return ast.SetLabels(target=target, labels=labels)
        if self._check_op("="):
            self._advance()
            value = self._parse_expr()
            if isinstance(target, ast.Property):
                return ast.SetProperty(target=target.base, key=target.key,
                                       value=value)
            if isinstance(target, (ast.Index, ast.Slice)):
                # 冻结的 AST 只有 SetProperty(target, key, value)，表达不了下标赋值
                raise self._unsupported(
                    start,
                    "SET 的下标/切片赋值不在本实现的 Cypher 子集内"
                    "（只支持 n.prop = v / n += map / n = map / n:Label）")
            return ast.SetPropertiesReplace(target=target, value=value)
        if self._check_op("+="):
            self._advance()
            value = self._parse_expr()
            return ast.SetPropertiesMerge(target=target, value=value)
        raise self._error("'=', '+=' or ':' after the SET target")

    def _parse_remove_items(self) -> list[ast.SetItem]:
        """``REMOVE item (',' item)*``。"""
        items = [self._parse_remove_item()]
        while self._check_op(","):
            self._advance()
            items.append(self._parse_remove_item())
        return items

    def _parse_remove_item(self) -> ast.SetItem:
        """``REMOVE`` 的一项：``target.key`` 或 ``target:Label[:Label]``。"""
        target = self._parse_target()
        if self._check_op(":"):
            return ast.RemoveLabels(target=target, labels=self._parse_label_list())
        if isinstance(target, ast.Property):
            return ast.RemoveProperty(target=target.base, key=target.key)
        raise self._error("'.property' or ':Label' after the REMOVE target")

    def _parse_target(self) -> ast.Expr:
        """SET/REMOVE 的赋值目标：变量 + 属性/下标，**不含**标签谓词（``:Label`` 另有含义）。"""
        return self._parse_suffixes(self._parse_atom(), allow_labels=False)

    # ------------------------------------------------------------ RETURN / WITH

    def _parse_projection(self, allow_where: bool) -> tuple[
            list[ast.Projection], bool, ast.Expr | None,
            list[ast.OrderItem], ast.Expr | None, ast.Expr | None]:
        """``[DISTINCT] item (',' item)* [WHERE e] [ORDER BY ...] [SKIP] [LIMIT]``。

        ``WHERE`` 在 Cypher 里既可紧跟投影项、也可放在 ``ORDER BY`` 之后，这里两种
        位置都接受（循环解析，顺序不限）。
        """
        distinct = False
        if self._check("DISTINCT"):
            self._advance()
            distinct = True
        items = [self._parse_projection_item()]
        while self._check_op(","):
            self._advance()
            items.append(self._parse_projection_item())
        where: ast.Expr | None = None
        order_by: list[ast.OrderItem] = []
        skip: ast.Expr | None = None
        limit: ast.Expr | None = None
        while True:
            token = self._peek()
            if allow_where and token.type == "WHERE" and where is None:
                self._advance()
                where = self._parse_expr()
            elif token.type == "ORDER":
                self._advance()
                self._expect("BY", "BY after ORDER")
                order_by.extend(self._parse_order_items())
            elif token.type == "SKIP":
                self._advance()
                skip = self._parse_expr()
                self._check_page_literal(skip, token)
            elif token.type == "LIMIT":
                self._advance()
                limit = self._parse_expr()
                self._check_page_literal(limit, token)
            else:
                break
        return items, distinct, where, order_by, skip, limit

    def _parse_projection_item(self) -> ast.Projection:
        """``item := expr [AS alias]``，同时记下表达式在源码里的原始文本。"""
        start = self._peek()
        expr = self._parse_expr()
        text = self._token_text(start.pos, self._prev.end)
        alias: str | None = None
        if self._check("AS"):
            self._advance()
            alias = self._expect_variable("an alias after AS")
        return ast.Projection(expr=expr, alias=alias, text=text)

    def _parse_order_items(self) -> list[ast.OrderItem]:
        """``ORDER BY expr [ASC|DESC] (',' expr [ASC|DESC])*``。"""
        items: list[ast.OrderItem] = []
        while True:
            expr = self._parse_expr()
            descending = False
            if self._check("ASC"):
                self._advance()
            elif self._check("DESC"):
                self._advance()
                descending = True
            items.append(ast.OrderItem(expr=expr, descending=descending))
            if not self._check_op(","):
                return items
            self._advance()

    # ------------------------------------------------------------ 图模式

    def _parse_pattern(self) -> ast.Pattern:
        """``pattern := chain (',' chain)*``"""
        chains = [self._parse_chain()]
        while self._check_op(","):
            self._advance()
            chains.append(self._parse_chain())
        return ast.Pattern(chains=chains)

    def _parse_chain(self) -> ast.PatternChain:
        """``chain := [IDENT '='] node (rel node)*``。

        ``p = (a)-[:R]->(b)`` 里的 ``p`` 记进 ``PatternChain.variable``（执行时绑定成
        ``values.Path``）。路径变量只允许裸标识符，且后面必须紧跟节点模式
        （``p = 1`` 报语法错误）；``CREATE`` / ``MERGE`` 允许同样的写法。
        """
        variable: str | None = None
        if (self._check("IDENT") and self._peek(1).type == "OP"
                and self._peek(1).value == "="):
            variable = self._advance().value
            self._advance()  # '='
        elements: list[Any] = [self._parse_node()]
        while True:
            token = self._peek()
            if token.type == "OP" and token.value in ("-", "<"):
                elements.append(self._parse_rel())
                elements.append(self._parse_node())
            else:
                return ast.PatternChain(elements=elements, variable=variable)

    def _parse_node(self) -> ast.NodePattern:
        """``node := '(' [var] [':' Label (':' Label)*] [props] ')'``"""
        self._expect_op("(", "a node pattern '('")
        variable: str | None = None
        labels: list[str] = []
        if self._check("IDENT"):
            variable = self._advance().value
        if self._check_op(":"):
            labels = self._parse_label_list()
        props = self._parse_pattern_props()
        self._expect_op(")", "')' to close a node pattern")
        return ast.NodePattern(variable=variable, labels=labels, props=props)

    def _parse_pattern_props(self) -> ast.Expr | None:
        """节点/关系模式里内联的属性位：``{k: v}``、``$参数`` 或一个变量。

        真实 Neo4j 的官方写法是映射字面量（``CREATE (n:Data {name: 'x'})``）与参数
        （``CREATE (n:Data $props)``）；这里额外接受裸变量，一律交给执行器
        ``evaluate`` 后校验是不是映射（``ast.NodePattern.props`` 的类型就是
        ``Expr | None``）。
        """
        if self._check_op("{"):
            return self._parse_map_literal()
        token = self._peek()
        if token.type == "PARAM":
            self._advance()
            return ast.Parameter(name=token.value)
        if token.type == "IDENT":
            self._advance()
            return ast.Variable(name=token.value)
        return None

    def _parse_rel(self) -> ast.RelPattern:
        """``rel := '<-' detail '-' | '-' detail? ['>' | '-']``（含 ``-->`` / ``<--`` / ``--``）。

        方向：``->`` 是 ``out``、``<-`` 是 ``in``、两边都空是 ``both``。
        """
        token = self._peek()
        if token.type != "OP" or token.value not in ("-", "<"):
            raise self._error("a relationship pattern ('-', '->' or '<-')")

        if token.value == "<":
            self._advance()
            self._expect_op("-", "'-' after '<'")
            if self._check_op("["):
                variable, types, props, min_hops, max_hops = self._parse_rel_detail()
                self._expect_op("-", "'-' to close the relationship pattern")
                if self._check_op(">"):
                    raise self._error(
                        "a node pattern after '<-[...]-' ('<-[...]->' 不是合法方向)")
                return ast.RelPattern(variable=variable, types=types,
                                      direction="in", props=props,
                                      min_hops=min_hops, max_hops=max_hops)
            self._expect_op("-", "'-' to close '<--'")
            if self._check_op(">"):
                raise self._error("a node pattern after '<--'")
            return ast.RelPattern(direction="in")

        # 以 '-' 开头：``--`` / ``-->`` / ``-[...]-`` / ``-[...]->``
        self._advance()
        if self._check_op("["):
            variable, types, props, min_hops, max_hops = self._parse_rel_detail()
            self._expect_op("-", "'-' to close the relationship pattern")
            direction = "both"
            if self._check_op(">"):
                self._advance()
                direction = "out"
            return ast.RelPattern(variable=variable, types=types,
                                  direction=direction, props=props,
                                  min_hops=min_hops, max_hops=max_hops)
        self._expect_op("-", "'-' or '[' after '-'")
        direction = "both"
        if self._check_op(">"):
            self._advance()
            direction = "out"
        return ast.RelPattern(direction=direction)

    def _parse_rel_detail(self) -> tuple[
            str | None, list[str], ast.Expr | None, int, int | None]:
        """``'[' [var] [':' Type ('|' [':'] Type)*] [var_len] [props] ']'``"""
        self._expect_op("[", "'[' to start a relationship detail")
        variable: str | None = None
        types: list[str] = []
        min_hops, max_hops = 1, 1
        if self._check("IDENT"):
            variable = self._advance().value
        if self._check_op(":"):
            self._advance()
            types.append(self._expect_name("a relationship type after ':'"))
            while self._check_op("|"):
                self._advance()
                if self._check_op(":"):
                    self._advance()
                types.append(self._expect_name("a relationship type after '|'"))
        if self._check_op("*"):
            self._advance()
            min_hops, max_hops = 1, None
            if self._check("NUMBER"):
                min_hops = max_hops = self._expect_hop_count()
            if self._check_op(".."):
                self._advance()
                max_hops = None
                if self._check("NUMBER"):
                    max_hops = self._expect_hop_count()
        props = self._parse_pattern_props()
        self._expect_op("]", "']' to close a relationship detail")
        return variable, types, props, min_hops, max_hops

    def _expect_hop_count(self) -> int:
        """变长关系的跳数：必须是非负整数（``*1.5`` 报错）。"""
        token = self._expect("NUMBER", "an integer hop count")
        value = token.value
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise self._error("a non-negative integer hop count", token)
        return value

    def _parse_label_list(self) -> list[str]:
        """``':' Label (':' Label)*``（``n:Person:Employee`` 与 ``SET n:Label`` 共用）。"""
        labels: list[str] = []
        while self._check_op(":"):
            self._advance()
            labels.append(self._expect_name("a label name after ':'"))
        return labels

    # ------------------------------------------------------------ 表达式

    def _parse_expr(self) -> ast.Expr:
        """``expr := or``（表达式总入口）。"""
        return self._parse_or()

    def _parse_or(self) -> ast.Expr:
        """``or := xor ('OR' xor)*``"""
        expr = self._parse_xor()
        while self._check("OR"):
            self._advance()
            expr = ast.Binary(op="OR", left=expr, right=self._parse_xor())
        return expr

    def _parse_xor(self) -> ast.Expr:
        """``xor := and ('XOR' and)*``"""
        expr = self._parse_and()
        while self._check("XOR"):
            self._advance()
            expr = ast.Binary(op="XOR", left=expr, right=self._parse_and())
        return expr

    def _parse_and(self) -> ast.Expr:
        """``and := not ('AND' not)*``"""
        expr = self._parse_not()
        while self._check("AND"):
            self._advance()
            expr = ast.Binary(op="AND", left=expr, right=self._parse_not())
        return expr

    def _parse_not(self) -> ast.Expr:
        """``not := 'NOT' not | comparison``（NOT 比比较低优先级，右结合）。"""
        if self._check("NOT"):
            self._advance()
            return ast.Unary(op="NOT", operand=self._parse_not())
        return self._parse_comparison()

    def _parse_comparison(self) -> ast.Expr:
        """``comparison := additive (op additive)*``，op 含比较符、
        ``IS [NOT] NULL``、``IN``、``STARTS WITH``、``ENDS WITH``、``CONTAINS``、``=~``。

        连写（``a < b < c``）按左结合处理，与 Neo4j 一致。
        """
        expr = self._parse_additive()
        while True:
            token = self._peek()
            if token.type == "OP" and token.value in _COMPARISON_OPS:
                self._advance()
                expr = ast.Binary(op=token.value, left=expr,
                                  right=self._parse_additive())
            elif token.type == "IS":
                self._advance()
                negated = False
                if self._check("NOT"):
                    self._advance()
                    negated = True
                self._expect("NULL", "NULL after IS")
                expr = ast.IsNull(operand=expr, negated=negated)
            elif token.type == "IN":
                self._advance()
                expr = ast.Binary(op="IN", left=expr,
                                  right=self._parse_additive())
            elif token.type in ("STARTS", "ENDS"):
                self._advance()
                op = "STARTS WITH" if token.type == "STARTS" else "ENDS WITH"
                self._expect("WITH", f"WITH after {token.type}")
                expr = ast.Binary(op=op, left=expr,
                                  right=self._parse_additive())
            elif token.type == "CONTAINS":
                self._advance()
                expr = ast.Binary(op="CONTAINS", left=expr,
                                  right=self._parse_additive())
            else:
                return expr

    def _parse_additive(self) -> ast.Expr:
        """``additive := multiplicative (('+' | '-') multiplicative)*``"""
        expr = self._parse_multiplicative()
        while True:
            token = self._peek()
            if token.type == "OP" and token.value in ("+", "-"):
                self._advance()
                expr = ast.Binary(op=token.value, left=expr,
                                  right=self._parse_multiplicative())
            else:
                return expr

    def _parse_multiplicative(self) -> ast.Expr:
        """``multiplicative := unary (('*' | '/' | '%') unary)*``"""
        expr = self._parse_unary()
        while True:
            token = self._peek()
            if token.type == "OP" and token.value in ("*", "/", "%"):
                self._advance()
                expr = ast.Binary(op=token.value, left=expr,
                                  right=self._parse_unary())
            else:
                return expr

    def _parse_unary(self) -> ast.Expr:
        """``unary := ('+' | '-') unary | power``（一元 ± 比 ``^`` **低**优先级）。

        所以 ``-2^2`` 是 ``-(2^2)``（真实 Neo4j 语义），``-a * b`` 是 ``(-a) * b``。
        """
        token = self._peek()
        if token.type == "OP" and token.value in ("+", "-"):
            self._advance()
            return ast.Unary(op=token.value, operand=self._parse_unary())
        return self._parse_power()

    def _parse_power(self) -> ast.Expr:
        """``power := 后缀链 ('^' unary)*``。

        ``^`` 右结合（``2^3^2`` = ``2^(3^2)``）；右操作数走 ``unary``，因此指数位置
        允许一元负号（``2^-1`` = ``2^(-1)``），而左操作数只能是后缀链（``-2^2`` 的
        ``-`` 在 ``_parse_unary`` 里就已经处理掉，得到 ``-(2^2)``）。
        """
        expr = self._parse_suffixes(self._parse_atom(), allow_labels=True)
        while self._check_op("^"):
            self._advance()
            expr = ast.Binary(op="^", left=expr, right=self._parse_unary())
        return expr

    def _parse_suffixes(self, expr: ast.Expr, allow_labels: bool) -> ast.Expr:
        """后缀链：``.key`` / ``[index]`` / ``[start..end]`` / ``:Label[:Label]``。

        ``allow_labels=False`` 用于 SET/REMOVE 的目标表达式（那里 ``:Label`` 是
        "加/删标签"的动作，不是标签谓词）。
        """
        while True:
            token = self._peek()
            if token.type != "OP":
                return expr
            if token.value == ".":
                self._advance()
                expr = ast.Property(base=expr, key=self._expect_property_key())
            elif token.value == "[":
                expr = self._parse_subscript(expr)
            elif token.value == ":" and allow_labels:
                expr = ast.LabelsTest(base=expr, labels=self._parse_label_list())
            else:
                return expr

    def _parse_subscript(self, base: ast.Expr) -> ast.Expr:
        """``'[' expr ']'``（下标）或 ``'[' [start] '..' [end] ']'``（切片）。"""
        self._expect_op("[", "'['")
        if self._check_op(".."):
            self._advance()
            end = None if self._check_op("]") else self._parse_expr()
            self._expect_op("]", "']' to close a slice")
            return ast.Slice(base=base, start=None, end=end)
        first = self._parse_expr()
        if self._check_op(".."):
            self._advance()
            end = None if self._check_op("]") else self._parse_expr()
            self._expect_op("]", "']' to close a slice")
            return ast.Slice(base=base, start=first, end=end)
        self._expect_op("]", "']' to close an index")
        return ast.Index(base=base, index=first)

    # ------------------------------------------------------------ 原子

    def _parse_atom(self) -> ast.Expr:
        """字面量 / 参数 / 变量 / 函数调用 / CASE / 括号 / 列表 / 映射。"""
        token = self._peek()
        kind = token.type

        if kind == "NUMBER" or kind == "STRING":
            self._advance()
            return ast.Literal(value=token.value)
        if kind == "TRUE":
            self._advance()
            return ast.Literal(value=True)
        if kind == "FALSE":
            self._advance()
            return ast.Literal(value=False)
        if kind == "NULL":
            self._advance()
            return ast.Literal(value=None)
        if kind == "PARAM":
            self._advance()
            return ast.Parameter(name=token.value)
        if kind == "CASE":
            return self._parse_case()
        if kind == "OP":
            if token.value == "(":
                self._advance()
                expr = self._parse_expr()
                self._expect_op(")", "')' to close a parenthesized expression")
                return expr
            if token.value == "[":
                return self._parse_list_literal()
            if token.value == "{":
                return self._parse_map_literal()
            raise self._error("an expression")
        if kind == "IDENT" or kind in _FUNCTION_KEYWORDS:
            if self._is_call_ahead():
                return self._parse_function_call()
            if kind == "IDENT":
                self._advance()
                return ast.Variable(name=token.value)
        raise self._error("an expression")

    def _is_call_ahead(self) -> bool:
        """当前位置是 ``name(`` 形式（后面紧跟左括号才是函数调用）。"""
        token = self._peek()
        if token.type != "IDENT" and token.type not in _FUNCTION_KEYWORDS:
            return False
        nxt = self._peek(1)
        return nxt.type == "OP" and nxt.value == "("

    def _parse_function_call(self) -> ast.FunctionCall:
        """``name '(' [DISTINCT] (expr (',' expr)* | '*') ')'``。

        函数名统一小写（``toString`` -> ``tostring``），执行器按小写匹配。
        ``DISTINCT`` 只对 ``count/sum/avg/min/max/collect`` 生效；``*`` 只给 ``count(*)``。
        """
        name = _token_name(self._advance(), self._text).lower()
        self._expect_op("(", "'(' after the function name")
        if self._check_op("*"):
            if name != "count":
                raise self._unsupported(
                    self._peek(), f"只有 count(*) 支持 '*' 参数（收到 {name}(*)）")
            self._advance()
            self._expect_op(")", "')' to close count(*)")
            return ast.FunctionCall(name=name, args=[ast.Star()], distinct=False)
        if self._check_op(")"):
            self._advance()
            return ast.FunctionCall(name=name, args=[], distinct=False)
        distinct = False
        if self._check("DISTINCT"):
            if name not in _DISTINCT_FUNCTIONS:
                raise self._unsupported(
                    self._peek(),
                    f"DISTINCT 只允许用于 count/sum/avg/min/max/collect，"
                    f"不能用于 {name}()")
            self._advance()
            distinct = True
        args = [self._parse_expr()]
        while self._check_op(","):
            self._advance()
            args.append(self._parse_expr())
        self._expect_op(")", "')' to close the function call")
        return ast.FunctionCall(name=name, args=args, distinct=distinct)

    def _parse_case(self) -> ast.CaseExpr:
        """``CASE [subject] ('WHEN' e 'THEN' e)+ ['ELSE' e] 'END'``。"""
        self._expect("CASE", "CASE")
        subject: ast.Expr | None = None
        if not self._check("WHEN"):
            subject = self._parse_expr()
        whens: list[tuple[ast.Expr, ast.Expr]] = []
        while self._check("WHEN"):
            self._advance()
            condition = self._parse_expr()
            self._expect("THEN", "THEN after the CASE WHEN condition")
            result = self._parse_expr()
            whens.append((condition, result))
        if not whens:
            raise self._error("WHEN after CASE")
        default: ast.Expr | None = None
        if self._check("ELSE"):
            self._advance()
            default = self._parse_expr()
        self._expect("END", "END to close the CASE expression")
        return ast.CaseExpr(subject=subject, whens=whens, default=default)

    def _parse_list_literal(self) -> ast.ListLit:
        """``'[' [expr (',' expr)*] ']'``（允许空列表 ``[]``）。"""
        self._expect_op("[", "'['")
        items: list[ast.Expr] = []
        if not self._check_op("]"):
            items.append(self._parse_expr())
            while self._check_op(","):
                self._advance()
                items.append(self._parse_expr())
        self._expect_op("]", "']' to close a list literal")
        return ast.ListLit(items=items)

    def _parse_map_literal(self) -> ast.MapLit:
        """``'{' [entry (',' entry)*] '}'``"""
        self._expect_op("{", "'{'")
        entries: list[tuple[str, ast.Expr]] = []
        if not self._check_op("}"):
            entries.append(self._parse_map_entry())
            while self._check_op(","):
                self._advance()
                entries.append(self._parse_map_entry())
        self._expect_op("}", "'}' to close a map literal")
        return ast.MapLit(entries=entries)

    def _parse_map_entry(self) -> tuple[str, ast.Expr]:
        """映射的一项：``key: expr``，或 ``{name}`` 展开成 ``name: name``。"""
        token = self._peek()
        nxt = self._peek(1)
        if (token.type == "IDENT" and nxt.type == "OP"
                and nxt.value in (",", "}")):
            self._advance()
            return token.value, ast.Variable(name=token.value)
        key = self._expect_map_key()
        self._expect_op(":", "':' after the map key")
        return key, self._parse_expr()

    # ------------------------------------------------------------ 名字

    def _expect_variable(self, expected: str) -> str:
        """变量名/别名：只接受标识符（**关键字不能当变量名**）。"""
        token = self._peek()
        if token.type != "IDENT":
            raise self._error(expected)
        self._advance()
        return token.value

    def _expect_name(self, expected: str) -> str:
        """标签名/类型名/过程名：标识符或关键字（保留源码里的原始大小写）。"""
        token = self._peek()
        if token.type != "IDENT" and token.type not in KEYWORDS:
            raise self._error(expected)
        self._advance()
        return _token_name(token, self._text)

    def _expect_property_key(self) -> str:
        """``.`` 后面的属性名：**即使命中关键字也当属性名**（``n.type`` / ``n.count``）。"""
        return self._expect_name("a property name after '.'")

    def _expect_map_key(self) -> str:
        """映射字面量的 key：标识符、关键字或字符串。"""
        token = self._peek()
        if token.type == "STRING":
            self._advance()
            return token.value
        return self._expect_name("a map key")


# ---------------------------------------------------------------- 公开接口


def parse(text: str) -> ast.Statement:
    """把一条 Cypher 语句（可含 ``UNION``）解析成 :class:`ast.Statement`。

    词法/语法错误一律抛 :class:`Neo4jError`（``code=Neo.ClientError.Statement.SyntaxError``），
    消息里带行列号与出错附近的源码。
    """
    return _Parser(text).parse_statement()


def parse_query(text: str) -> ast.Query:
    """只解析**单查询**（不含 ``UNION``），用于单元测试与执行器便捷入口。"""
    statement = parse(text)
    if len(statement.parts) != 1:
        raise errors.syntax("parse_query 只接受单查询（不含 UNION），多查询请用 parse()")
    return statement.parts[0]
