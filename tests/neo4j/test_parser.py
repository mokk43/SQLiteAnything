"""``server.neo4j.lexer`` / ``server.neo4j.parser`` 的单元测试（unittest，纯内存）。

覆盖：关键字大小写归一化、标识符大小写保留、全部字面量形态（数字 / 字符串转义 /
反引号 / 参数）、运算符归一化、注释与行列号；全部子句（MATCH / OPTIONAL MATCH /
WHERE / CREATE / MERGE+ON CREATE/ON MATCH / SET / REMOVE / DELETE / DETACH DELETE /
UNWIND / WITH / RETURN / CALL / UNION）；表达式优先级与结合性；图模式矩阵；
``Projection.text`` 的精确源码切片；以及错误用例的错误码 + 行列号 + 源码片段。

约定：结构断言一律直接比对冻结的 dataclass（``ast.py``），不做"仅不抛异常"的弱断言。
"""
from __future__ import annotations

import unittest

from server.neo4j import ast
from server.neo4j.errors import SYNTAX_ERROR, Neo4jError
from server.neo4j.lexer import KEYWORDS, Lexer, LexerError
from server.neo4j.parser import parse, parse_query


# ---------------------------------------------------------------- 便捷函数


def query(text: str) -> ast.Query:
    """解析单查询（测试里最常用）。"""
    return parse_query(text)


def clause(text: str, index: int = 0) -> ast.Clause:
    """取第 ``index`` 个子句。"""
    return parse_query(text).clauses[index]


def expr(text: str) -> ast.Expr:
    """把表达式包进 ``RETURN`` 后取出它的 AST。"""
    return query(f"RETURN {text}").clauses[0].items[0].expr


def pattern(text: str) -> ast.Pattern:
    """把模式包进 ``MATCH`` 后取出它的 AST。"""
    return clause(f"MATCH {text} RETURN 1").pattern


def chain(text: str) -> ast.PatternChain:
    """取模式里的第一条路径。"""
    return pattern(text).chains[0]


def lexer_types(text: str) -> list[str]:
    return [token.type for token in Lexer(text).tokens()]


def lexer_values(text: str) -> list[object]:
    return [token.value for token in Lexer(text).tokens()]


def node(variable=None, labels=None, props=None) -> ast.NodePattern:
    return ast.NodePattern(variable=variable, labels=labels or [], props=props)


def rel(variable=None, types=None, direction="both", props=None,
        min_hops=1, max_hops=1) -> ast.RelPattern:
    return ast.RelPattern(variable=variable, types=types or [],
                          direction=direction, props=props,
                          min_hops=min_hops, max_hops=max_hops)


# ================================================================ 词法


class TestLexer(unittest.TestCase):
    """``lexer.py``：关键字/标识符分类、字面量、运算符、注释、行列号、词法错误。"""

    def test_keywords_case_insensitive(self) -> None:
        for text in ("match", "MATCH", "Match", "mAtCh"):
            with self.subTest(text=text):
                self.assertEqual(lexer_types(text), ["MATCH", "EOF"])
                self.assertEqual(lexer_values(text), ["MATCH", None])

    def test_all_keywords_uppercase_and_classified(self) -> None:
        for keyword in sorted(KEYWORDS):
            with self.subTest(keyword=keyword):
                token = Lexer(keyword.lower()).tokens()[0]
                self.assertEqual(token.type, keyword)
                self.assertEqual(token.value, keyword)
                self.assertIn(token.type, KEYWORDS)

    def test_identifiers_keep_original_case(self) -> None:
        tokens = Lexer("Person person PERSON").tokens()
        self.assertEqual([t.type for t in tokens], ["IDENT"] * 3 + ["EOF"])
        self.assertEqual([t.value for t in tokens[:3]],
                         ["Person", "person", "PERSON"])

    def test_keyword_like_identifier_is_just_identifier(self) -> None:
        # ``Matcher`` / ``matching`` 不是关键字，按标识符走
        self.assertEqual(lexer_types("Matcher matching"), ["IDENT", "IDENT", "EOF"])

    def test_integer_and_float_forms(self) -> None:
        cases = {
            "123": (int, 123),
            "0": (int, 0),
            "1.5": (float, 1.5),
            ".5": (float, 0.5),
            "1e10": (float, 1e10),
            "1.2E-3": (float, 0.0012),
            "2.5e+2": (float, 250.0),
        }
        for text, (kind, value) in cases.items():
            with self.subTest(text=text):
                tokens = Lexer(text).tokens()
                self.assertEqual(tokens[0].type, "NUMBER")
                self.assertIsInstance(tokens[0].value, kind)
                self.assertEqual(tokens[0].value, value)

    def test_no_hex_numbers(self) -> None:
        tokens = Lexer("0x1F").tokens()
        self.assertEqual(tokens[0].type, "NUMBER")
        self.assertEqual(tokens[0].value, 0)
        self.assertEqual(tokens[1].type, "IDENT")
        self.assertEqual(tokens[1].value, "x1F")

    def test_range_operator_not_eaten_by_number(self) -> None:
        tokens = Lexer("1..3").tokens()
        self.assertEqual([t.type for t in tokens], ["NUMBER", "OP", "NUMBER", "EOF"])
        self.assertEqual([tokens[0].value, tokens[1].value, tokens[2].value],
                         [1, "..", 3])

    def test_strings_single_and_double_quotes(self) -> None:
        self.assertEqual(lexer_values("'abc'")[0], "abc")
        self.assertEqual(lexer_values('"abc"')[0], "abc")

    def test_string_escapes(self) -> None:
        cases = {
            r"'a\'b'": "a'b",
            r'"a\"b"': 'a"b',
            r"'a\\b'": "a\\b",
            r"'a\nb'": "a\nb",
            r"'a\tb'": "a\tb",
            r"'a\rb'": "a\rb",
            r"'a\bb'": "a\bb",
            r"'a\fb'": "a\fb",
            r"'\u00e9'": "é",
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                self.assertEqual(lexer_values(text)[0], expected)

    def test_backtick_identifiers(self) -> None:
        self.assertEqual(lexer_values("`my var`")[0], "my var")
        self.assertEqual(lexer_values("`a``b`")[0], "a`b")
        # 反引号里的关键字仍然是标识符
        tokens = Lexer("`MATCH`").tokens()
        self.assertEqual(tokens[0].type, "IDENT")
        self.assertEqual(tokens[0].value, "MATCH")

    def test_parameters(self) -> None:
        tokens = Lexer("$name $a_1 $0 $`a b`").tokens()
        self.assertEqual([t.type for t in tokens],
                         ["PARAM", "PARAM", "PARAM", "PARAM", "EOF"])
        self.assertEqual([t.value for t in tokens[:4]], ["name", "a_1", "0", "a b"])

    def test_operators_and_punctuation(self) -> None:
        text = "( ) [ ] { } , . : ; + - * / % ^ = <> < <= > >= | .. += =~"
        self.assertEqual(lexer_values(text)[:-1],
                         ["(", ")", "[", "]", "{", "}", ",", ".", ":", ";",
                          "+", "-", "*", "/", "%", "^", "=", "<>", "<", "<=",
                          ">", ">=", "|", "..", "+=", "=~"])

    def test_not_equal_normalized(self) -> None:
        self.assertEqual(lexer_values("a != b")[1], "<>")

    def test_line_comments(self) -> None:
        self.assertEqual(lexer_types("// 注释\nRETURN"), ["RETURN", "EOF"])
        self.assertEqual(lexer_types("RETURN 1 // tail"), ["RETURN", "NUMBER", "EOF"])

    def test_block_comments(self) -> None:
        self.assertEqual(lexer_types("/* a\n b */ RETURN /* c */ 1"),
                         ["RETURN", "NUMBER", "EOF"])

    def test_token_positions(self) -> None:
        tokens = Lexer("MATCH (n)").tokens()
        self.assertEqual((tokens[0].pos, tokens[0].line, tokens[0].column),
                         (0, 1, 1))
        self.assertEqual((tokens[1].pos, tokens[1].line, tokens[1].column),
                         (6, 1, 7))
        self.assertEqual((tokens[2].pos, tokens[2].line, tokens[2].column),
                         (7, 1, 8))
        self.assertEqual((tokens[3].pos, tokens[3].line, tokens[3].column),
                         (8, 1, 9))
        self.assertEqual(tokens[3].end, 9)

    def test_multiline_positions(self) -> None:
        tokens = Lexer("MATCH (n)\nWHERE n.x = 1").tokens()
        where = tokens[4]
        self.assertEqual(where.type, "WHERE")
        self.assertEqual((where.line, where.column), (2, 1))
        self.assertEqual(where.pos, 10)

    def test_eof_token(self) -> None:
        tokens = Lexer("RETURN 1").tokens()
        self.assertEqual(tokens[-1].type, "EOF")
        self.assertIsNone(tokens[-1].value)
        self.assertEqual(tokens[-1].pos, len("RETURN 1"))

    def test_lexer_errors(self) -> None:
        cases = ["@", "'abc", '"abc', "/* abc", "$", r"'\q'", "`abc", "``"]
        for text in cases:
            with self.subTest(text=text):
                with self.assertRaises(LexerError) as ctx:
                    Lexer(text).tokens()
                self.assertIn("line 1", str(ctx.exception))


# ================================================================ 表达式


class TestExpressions(unittest.TestCase):
    """表达式优先级、结合性、字面量与各种谓词。"""

    def test_arithmetic_precedence(self) -> None:
        self.assertEqual(
            expr("1+2*3"),
            ast.Binary("+", ast.Literal(1),
                       ast.Binary("*", ast.Literal(2), ast.Literal(3))))
        self.assertEqual(
            expr("(1+2)*3"),
            ast.Binary("*", ast.Binary("+", ast.Literal(1), ast.Literal(2)),
                       ast.Literal(3)))
        self.assertEqual(
            expr("10-4-3"),
            ast.Binary("-", ast.Binary("-", ast.Literal(10), ast.Literal(4)),
                       ast.Literal(3)))

    def test_multiplicative_operators(self) -> None:
        self.assertEqual(expr("6/2%4"),
                         ast.Binary("%", ast.Binary("/", ast.Literal(6),
                                                    ast.Literal(2)),
                                    ast.Literal(4)))

    def test_power_right_associative(self) -> None:
        self.assertEqual(
            expr("2^3^2"),
            ast.Binary("^", ast.Literal(2),
                       ast.Binary("^", ast.Literal(3), ast.Literal(2))))

    def test_power_binds_tighter_than_unary(self) -> None:
        # 真实 Neo4j 语义：幂高于一元负号，-2^2 == -(2^2) == -4
        self.assertEqual(
            expr("-2^2"),
            ast.Unary("-", ast.Binary("^", ast.Literal(2), ast.Literal(2))))
        self.assertEqual(expr("-1"), ast.Unary("-", ast.Literal(1)))
        self.assertEqual(expr("+1"), ast.Unary("+", ast.Literal(1)))

    def test_parenthesized_negative_base(self) -> None:
        # 加括号把负号提到幂里面：(-2)^2 == 4
        self.assertEqual(
            expr("(-2)^2"),
            ast.Binary("^", ast.Unary("-", ast.Literal(2)), ast.Literal(2)))

    def test_power_right_operand_allows_unary(self) -> None:
        self.assertEqual(
            expr("2^-1"),
            ast.Binary("^", ast.Literal(2), ast.Unary("-", ast.Literal(1))))
        self.assertEqual(
            expr("2^+1"),
            ast.Binary("^", ast.Literal(2), ast.Unary("+", ast.Literal(1))))

    def test_negative_power_chain(self) -> None:
        # -2^2^2 == -(2^(2^2))；^ 右结合而 - 在外层
        self.assertEqual(
            expr("-2^2^2"),
            ast.Unary("-", ast.Binary("^", ast.Literal(2),
                                      ast.Binary("^", ast.Literal(2),
                                                 ast.Literal(2)))))

    def test_unary_times(self) -> None:
        # 乘法高于一元 ±：-a * b == (-a) * b
        self.assertEqual(
            expr("-a * b"),
            ast.Binary("*", ast.Unary("-", ast.Variable("a")), ast.Variable("b")))
        self.assertEqual(
            expr("a * -b"),
            ast.Binary("*", ast.Variable("a"), ast.Unary("-", ast.Variable("b"))))

    def test_subtraction_of_negation(self) -> None:
        # a - -b == a - (-b)，二元减号与一元负号不混淆
        self.assertEqual(
            expr("a - -b"),
            ast.Binary("-", ast.Variable("a"), ast.Unary("-", ast.Variable("b"))))

    def test_double_negation(self) -> None:
        # 连续一元负号允许（多重否定），语义就是取负两次
        self.assertEqual(expr("--1"),
                         ast.Unary("-", ast.Unary("-", ast.Literal(1))))
        self.assertEqual(expr("-+-1"),
                         ast.Unary("-", ast.Unary("+",
                                                  ast.Unary("-", ast.Literal(1)))))

    def test_not_is_lower_than_comparison(self) -> None:
        self.assertEqual(
            expr("NOT a = 1"),
            ast.Unary("NOT", ast.Binary("=", ast.Variable("a"), ast.Literal(1))))
        self.assertEqual(
            expr("NOT NOT a"),
            ast.Unary("NOT", ast.Unary("NOT", ast.Variable("a"))))

    def test_boolean_precedence(self) -> None:
        self.assertEqual(
            expr("a AND b OR c"),
            ast.Binary("OR", ast.Binary("AND", ast.Variable("a"), ast.Variable("b")),
                       ast.Variable("c")))
        self.assertEqual(
            expr("a OR b AND c"),
            ast.Binary("OR", ast.Variable("a"),
                       ast.Binary("AND", ast.Variable("b"), ast.Variable("c"))))
        self.assertEqual(
            expr("a XOR b AND c"),
            ast.Binary("XOR", ast.Variable("a"),
                       ast.Binary("AND", ast.Variable("b"), ast.Variable("c"))))

    def test_comparison_chain_left_associative(self) -> None:
        self.assertEqual(
            expr("a < b < c"),
            ast.Binary("<", ast.Binary("<", ast.Variable("a"), ast.Variable("b")),
                       ast.Variable("c")))

    def test_comparison_operators(self) -> None:
        for op in ("=", "<>", "<", "<=", ">", ">="):
            with self.subTest(op=op):
                self.assertEqual(
                    expr(f"a {op} 1"),
                    ast.Binary(op, ast.Variable("a"), ast.Literal(1)))

    def test_not_equal_variants(self) -> None:
        expected = ast.Binary("<>", ast.Variable("a"), ast.Literal(1))
        self.assertEqual(expr("a <> 1"), expected)
        self.assertEqual(expr("a != 1"), expected)

    def test_is_null(self) -> None:
        self.assertEqual(expr("a IS NULL"), ast.IsNull(ast.Variable("a"), False))
        self.assertEqual(expr("a IS NOT NULL"),
                         ast.IsNull(ast.Variable("a"), True))

    def test_in_predicate(self) -> None:
        self.assertEqual(
            expr("a IN [1, 2]"),
            ast.Binary("IN", ast.Variable("a"),
                       ast.ListLit([ast.Literal(1), ast.Literal(2)])))

    def test_string_predicates(self) -> None:
        cases = {
            "a STARTS WITH 'x'": "STARTS WITH",
            "a ENDS WITH 'x'": "ENDS WITH",
            "a CONTAINS 'x'": "CONTAINS",
        }
        for text, op in cases.items():
            with self.subTest(text=text):
                self.assertEqual(
                    expr(text),
                    ast.Binary(op, ast.Variable("a"), ast.Literal("x")))
        self.assertEqual(expr("a =~ 'x.*'"),
                         ast.Binary("=~", ast.Variable("a"), ast.Literal("x.*")))

    def test_labels_test(self) -> None:
        self.assertEqual(expr("n:Person"),
                         ast.LabelsTest(ast.Variable("n"), ["Person"]))
        self.assertEqual(expr("n:Person:Employee"),
                         ast.LabelsTest(ast.Variable("n"),
                                        ["Person", "Employee"]))
        self.assertEqual(expr("n:Person AND n.age > 1"),
                         ast.Binary("AND",
                                    ast.LabelsTest(ast.Variable("n"), ["Person"]),
                                    ast.Binary(">",
                                               ast.Property(ast.Variable("n"), "age"),
                                               ast.Literal(1))))

    def test_property_index_slice(self) -> None:
        self.assertEqual(expr("n.name"),
                         ast.Property(ast.Variable("n"), "name"))
        self.assertEqual(expr("n.a.b"),
                         ast.Property(ast.Property(ast.Variable("n"), "a"), "b"))
        self.assertEqual(expr("n[0]"),
                         ast.Index(ast.Variable("n"), ast.Literal(0)))
        self.assertEqual(expr("n[1..2]"),
                         ast.Slice(ast.Variable("n"), ast.Literal(1),
                                   ast.Literal(2)))
        self.assertEqual(expr("n[..3]"),
                         ast.Slice(ast.Variable("n"), None, ast.Literal(3)))
        self.assertEqual(expr("n[1..]"), ast.Slice(ast.Variable("n"),
                                                   ast.Literal(1), None))

    def test_property_key_may_be_keyword(self) -> None:
        for key in ("type", "count", "limit", "order", "end"):
            with self.subTest(key=key):
                self.assertEqual(expr(f"n.{key}"),
                                 ast.Property(ast.Variable("n"), key))

    def test_list_literals(self) -> None:
        self.assertEqual(expr("[]"), ast.ListLit([]))
        self.assertEqual(expr("[1, 'a', true, null]"),
                         ast.ListLit([ast.Literal(1), ast.Literal("a"),
                                      ast.Literal(True), ast.Literal(None)]))
        self.assertEqual(expr("[[1], [2]]"),
                         ast.ListLit([ast.ListLit([ast.Literal(1)]),
                                      ast.ListLit([ast.Literal(2)])]))

    def test_map_literals(self) -> None:
        self.assertEqual(expr("{}"), ast.MapLit([]))
        self.assertEqual(expr("{a: 1, b: 'x'}"),
                         ast.MapLit([("a", ast.Literal(1)),
                                     ("b", ast.Literal("x"))]))
        self.assertEqual(expr("{a: {b: 2}}"),
                         ast.MapLit([("a", ast.MapLit([("b", ast.Literal(2))]))]))

    def test_map_variable_expansion(self) -> None:
        self.assertEqual(expr("{name}"),
                         ast.MapLit([("name", ast.Variable("name"))]))
        self.assertEqual(expr("{a: 1, name}"),
                         ast.MapLit([("a", ast.Literal(1)),
                                     ("name", ast.Variable("name"))]))

    def test_map_key_may_be_keyword_or_string(self) -> None:
        self.assertEqual(expr("{order: 1}"), ast.MapLit([("order", ast.Literal(1))]))
        self.assertEqual(expr("{'my key': 1}"),
                         ast.MapLit([("my key", ast.Literal(1))]))

    def test_parameters(self) -> None:
        self.assertEqual(expr("$p"), ast.Parameter("p"))
        self.assertEqual(expr("$a_1"), ast.Parameter("a_1"))

    def test_function_name_lowercased(self) -> None:
        self.assertEqual(expr("toString(n.x)"),
                         ast.FunctionCall("tostring",
                                          [ast.Property(ast.Variable("n"), "x")]))
        self.assertEqual(expr("TOINTEGER('1')"),
                         ast.FunctionCall("tointeger", [ast.Literal("1")]))
        self.assertEqual(expr("size([1,2])"),
                         ast.FunctionCall("size", [ast.ListLit([ast.Literal(1),
                                                                ast.Literal(2)])]))

    def test_count_star(self) -> None:
        self.assertEqual(expr("count(*)"),
                         ast.FunctionCall("count", [ast.Star()], False))
        self.assertEqual(expr("COUNT(*)"),
                         ast.FunctionCall("count", [ast.Star()], False))

    def test_count_distinct(self) -> None:
        self.assertEqual(expr("count(DISTINCT n)"),
                         ast.FunctionCall("count", [ast.Variable("n")], True))
        self.assertEqual(expr("collect(DISTINCT n.name)"),
                         ast.FunctionCall("collect",
                                          [ast.Property(ast.Variable("n"), "name")],
                                          True))

    def test_zero_arg_function(self) -> None:
        self.assertEqual(expr("rand()"), ast.FunctionCall("rand", []))

    def test_case_searched(self) -> None:
        self.assertEqual(
            expr("CASE WHEN a = 1 THEN 'one' ELSE 'other' END"),
            ast.CaseExpr(None,
                         [(ast.Binary("=", ast.Variable("a"), ast.Literal(1)),
                           ast.Literal("one"))],
                         ast.Literal("other")))

    def test_case_simple(self) -> None:
        self.assertEqual(
            expr("CASE n.x WHEN 1 THEN 'a' WHEN 2 THEN 'b' END"),
            ast.CaseExpr(ast.Property(ast.Variable("n"), "x"),
                         [(ast.Literal(1), ast.Literal("a")),
                          (ast.Literal(2), ast.Literal("b"))],
                         None))

    def test_literals(self) -> None:
        cases = {
            "1": ast.Literal(1),
            "1.5": ast.Literal(1.5),
            "'a'": ast.Literal("a"),
            '"a"': ast.Literal("a"),
            "true": ast.Literal(True),
            "false": ast.Literal(False),
            "null": ast.Literal(None),
            "`my var`": ast.Variable("my var"),
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                self.assertEqual(expr(text), expected)

    def test_parenthesized_expression(self) -> None:
        self.assertEqual(expr("(a)"), ast.Variable("a"))
        self.assertEqual(expr("((1))"), ast.Literal(1))

    def test_expression_children_traversal(self) -> None:
        tree = expr("1 + 2 * 3")
        literals = [n for n in ast.iter_children(tree) if isinstance(n, ast.Literal)]
        self.assertEqual([n.value for n in literals], [1, 2, 3])
        binaries = [n for n in ast.iter_children(tree) if isinstance(n, ast.Binary)]
        self.assertEqual([n.op for n in binaries], ["+", "*"])


# ================================================================ 图模式


class TestPatterns(unittest.TestCase):
    """图模式矩阵：节点、方向、多类型、变长、多路径、长链。"""

    def test_anonymous_node(self) -> None:
        self.assertEqual(chain("()").elements, [node()])

    def test_variable_node(self) -> None:
        self.assertEqual(chain("(n)").elements, [node("n")])

    def test_node_with_label(self) -> None:
        self.assertEqual(chain("(n:Person)").elements, [node("n", ["Person"])])

    def test_node_with_multiple_labels_and_props(self) -> None:
        self.assertEqual(
            chain("(n:A:B {x: 1})").elements,
            [node("n", ["A", "B"], ast.MapLit([("x", ast.Literal(1))]))])

    def test_node_with_parameter_prop(self) -> None:
        self.assertEqual(
            chain("(n:Person {name: $p})").elements,
            [node("n", ["Person"], ast.MapLit([("name", ast.Parameter("p"))]))])

    def test_label_may_be_keyword(self) -> None:
        self.assertEqual(chain("(n:Order)").elements, [node("n", ["Order"])])

    def test_empty_relationship_detail(self) -> None:
        self.assertEqual(chain("(a)-[]-(b)").elements,
                         [node("a"), rel(), node("b")])

    def test_undirected_relationship(self) -> None:
        self.assertEqual(
            chain("(a)--(b)").elements, [node("a"), rel(), node("b")])

    def test_outgoing_relationship(self) -> None:
        self.assertEqual(
            chain("(a)-->(b)").elements,
            [node("a"), rel(direction="out"), node("b")])

    def test_incoming_relationship(self) -> None:
        self.assertEqual(
            chain("(a)<--(b)").elements,
            [node("a"), rel(direction="in"), node("b")])

    def test_relationship_with_variable_and_type(self) -> None:
        self.assertEqual(
            chain("(a)-[r:KNOWS]-(b)").elements,
            [node("a"), rel("r", ["KNOWS"]), node("b")])

    def test_relationship_direction_with_brackets(self) -> None:
        self.assertEqual(
            chain("(a)-[r:KNOWS]->(b)").elements,
            [node("a"), rel("r", ["KNOWS"], "out"), node("b")])
        self.assertEqual(
            chain("(a)<-[r:KNOWS]-(b)").elements,
            [node("a"), rel("r", ["KNOWS"], "in"), node("b")])

    def test_relationship_multiple_types(self) -> None:
        for text in ("(a)-[:A|B]-(b)", "(a)-[:A|:B]-(b)"):
            with self.subTest(text=text):
                self.assertEqual(
                    chain(text).elements,
                    [node("a"), rel(types=["A", "B"]), node("b")])

    def test_relationship_with_props(self) -> None:
        self.assertEqual(
            chain("(a)-[r:R {since: 2020}]->(b)").elements,
            [node("a"), rel("r", ["R"], "out",
                            ast.MapLit([("since", ast.Literal(2020))])),
             node("b")])

    def test_variable_length(self) -> None:
        cases = {
            "(a)-[*]-(b)": (1, None),
            "(a)-[*3]-(b)": (3, 3),
            "(a)-[*1..3]-(b)": (1, 3),
            "(a)-[*2..]-(b)": (2, None),
            "(a)-[*..3]-(b)": (1, 3),
            "(a)-[:R*1..3]->(b)": (1, 3),
            "(a)-[:A|B*2]->(b)": (2, 2),
        }
        for text, (min_hops, max_hops) in cases.items():
            with self.subTest(text=text):
                self.assertEqual(chain(text).elements[1].min_hops, min_hops)
                self.assertEqual(chain(text).elements[1].max_hops, max_hops)

    def test_multiple_chains(self) -> None:
        parsed = pattern("(a), (b:Person)")
        self.assertEqual(len(parsed.chains), 2)
        self.assertEqual(parsed.chains[0].elements, [node("a")])
        self.assertEqual(parsed.chains[1].elements, [node("b", ["Person"])])

    def test_long_chain(self) -> None:
        self.assertEqual(
            chain("(a)-[r:R]->(b)<-[s:S]-(c)").elements,
            [node("a"), rel("r", ["R"], "out"), node("b"),
             rel("s", ["S"], "in"), node("c")])

    def test_pattern_is_pattern_instance(self) -> None:
        parsed = pattern("(n)")
        self.assertIsInstance(parsed, ast.Pattern)
        self.assertIsInstance(parsed.chains[0], ast.PatternChain)

    # ------------------------------------------------ 路径变量 p = (...)

    def test_path_variable(self) -> None:
        parsed = pattern("p = (a)-[:R]->(b)")
        self.assertEqual(len(parsed.chains), 1)
        self.assertEqual(parsed.chains[0].variable, "p")
        self.assertEqual(len(parsed.chains[0].elements), 3)

    def test_path_variable_with_variable_length(self) -> None:
        parsed = pattern("p = (a)-[:R*1..2]->(b)")
        chain_node = parsed.chains[0]
        self.assertEqual(chain_node.variable, "p")
        self.assertEqual(len(chain_node.elements), 3)
        self.assertEqual((chain_node.elements[1].min_hops,
                          chain_node.elements[1].max_hops), (1, 2))

    def test_multiple_path_variables(self) -> None:
        parsed = pattern("p = (a), q = (b)")
        self.assertEqual([c.variable for c in parsed.chains], ["p", "q"])
        self.assertEqual([len(c.elements) for c in parsed.chains], [1, 1])

    def test_optional_match_path_variable(self) -> None:
        parsed = clause("MATCH (n) OPTIONAL MATCH p = (a)-->(b) RETURN p", index=1)
        self.assertIsInstance(parsed, ast.Match)
        self.assertTrue(parsed.optional)
        self.assertEqual(parsed.pattern.chains[0].variable, "p")
        self.assertEqual(len(parsed.pattern.chains[0].elements), 3)

    def test_create_path_variable(self) -> None:
        parsed = clause("CREATE p = (a)-[:R]->(b)")
        self.assertIsInstance(parsed, ast.Create)
        self.assertEqual(parsed.pattern.chains[0].variable, "p")

    def test_merge_path_variable(self) -> None:
        parsed = clause("MERGE p = (a:Person {id: $id})")
        self.assertIsInstance(parsed, ast.Merge)
        self.assertEqual(parsed.pattern.chains[0].variable, "p")

    def test_no_path_variable_is_none(self) -> None:
        for text in ("(a)", "(a)-[:R]->(b)", "(a), (b)"):
            with self.subTest(text=text):
                self.assertIsNone(pattern(text).chains[0].variable)

    # ------------------------------------------------ 属性位：映射 / 参数 / 变量

    def test_node_props_map(self) -> None:
        self.assertEqual(chain("(n:Data {name: 'x'})").elements,
                         [node("n", ["Data"],
                               ast.MapLit([("name", ast.Literal("x"))]))])

    def test_node_props_parameter(self) -> None:
        parsed = clause("CREATE (n:Data $props)")
        self.assertEqual(parsed.pattern.chains[0].elements,
                         [node("n", ["Data"], ast.Parameter("props"))])

    def test_node_props_variable(self) -> None:
        # 裸变量（不带 $）当作属性映射表达式，执行器 evaluate 后再校验
        parsed = clause("CREATE (n props)")
        self.assertEqual(parsed.pattern.chains[0].elements,
                         [node("n", [], ast.Variable("props"))])

    def test_match_node_props_parameter(self) -> None:
        parsed = clause("MATCH (n:Data $props) RETURN n")
        self.assertEqual(parsed.pattern.chains[0].elements,
                         [node("n", ["Data"], ast.Parameter("props"))])

    def test_relationship_props_parameter(self) -> None:
        parsed = clause("CREATE (a)-[r:R $props]->(b)")
        self.assertEqual(
            parsed.pattern.chains[0].elements,
            [node("a"), rel("r", ["R"], "out", ast.Parameter("props")),
             node("b")])


# ================================================================ 子句


class TestClauses(unittest.TestCase):
    """每个子句的正例 + 子句组合。"""

    def test_match(self) -> None:
        parsed = clause("MATCH (n:Person) RETURN n")
        self.assertIsInstance(parsed, ast.Match)
        self.assertFalse(parsed.optional)
        self.assertIsNone(parsed.where)
        self.assertEqual(parsed.pattern.chains[0].elements, [node("n", ["Person"])])

    def test_optional_match_with_where(self) -> None:
        parsed = clause("MATCH (n) OPTIONAL MATCH (n)-[r]->(m) WHERE m.age > 20 "
                        "RETURN m", 1)
        self.assertIsInstance(parsed, ast.Match)
        self.assertTrue(parsed.optional)
        self.assertEqual(
            parsed.where,
            ast.Binary(">", ast.Property(ast.Variable("m"), "age"),
                       ast.Literal(20)))
        self.assertEqual([type(e).__name__ for e in parsed.pattern.chains[0].elements],
                         ["NodePattern", "RelPattern", "NodePattern"])

    def test_match_where(self) -> None:
        parsed = clause("MATCH (n) WHERE n.name = 'a' RETURN n")
        self.assertEqual(
            parsed.where,
            ast.Binary("=", ast.Property(ast.Variable("n"), "name"),
                       ast.Literal("a")))

    def test_match_where_boolean_chain(self) -> None:
        parsed = clause("MATCH (n) WHERE n.a = 1 AND n.b = 2 RETURN n")
        self.assertEqual(parsed.where.op, "AND")
        self.assertEqual(parsed.where.left.op, "=")
        self.assertEqual(parsed.where.right.op, "=")

    def test_create_node(self) -> None:
        parsed = clause("CREATE (n:Person {name: 'Alice', age: 30})")
        self.assertIsInstance(parsed, ast.Create)
        self.assertEqual(
            parsed.pattern.chains[0].elements,
            [node("n", ["Person"],
                  ast.MapLit([("name", ast.Literal("Alice")),
                              ("age", ast.Literal(30))]))])

    def test_create_relationship(self) -> None:
        created = clause("MATCH (a), (b) CREATE (a)-[r:KNOWS {since: 2020}]->(b)",
                         index=1)
        self.assertIsInstance(created, ast.Create)
        self.assertEqual(
            created.pattern.chains[0].elements,
            [node("a"), rel("r", ["KNOWS"], "out",
                            ast.MapLit([("since", ast.Literal(2020))])),
             node("b")])

    def test_merge_on_create_and_on_match(self) -> None:
        parsed = clause(
            "MERGE (n:Person {id: $id}) ON CREATE SET n.created = 1, "
            "n:New ON MATCH SET n.seen = 2 RETURN n")
        self.assertIsInstance(parsed, ast.Merge)
        self.assertEqual(len(parsed.on_create), 2)
        self.assertEqual(len(parsed.on_match), 1)
        self.assertIsInstance(parsed.on_create[0], ast.SetProperty)
        self.assertIsInstance(parsed.on_create[1], ast.SetLabels)
        self.assertEqual(parsed.on_match[0].key, "seen")

    def test_merge_on_any_order_and_repeatable(self) -> None:
        parsed = clause("MERGE (n) ON MATCH SET n.a = 1 ON CREATE SET n.b = 2 "
                        "ON MATCH SET n.c = 3")
        self.assertEqual([item.key for item in parsed.on_create], ["b"])
        self.assertEqual([item.key for item in parsed.on_match], ["a", "c"])

    def test_merge_without_on(self) -> None:
        parsed = clause("MERGE (n:Person) RETURN n")
        self.assertEqual(parsed.on_create, [])
        self.assertEqual(parsed.on_match, [])

    def test_set_all_forms(self) -> None:
        parsed = clause("MATCH (n) SET n.x = 1, n += {a: 1}, n = {b: 2}, "
                        "n:Label:Other RETURN n", index=1)
        self.assertIsInstance(parsed, ast.Set)
        items = parsed.items
        self.assertEqual(len(items), 4)
        self.assertEqual(items[0], ast.SetProperty(ast.Variable("n"), "x",
                                                   ast.Literal(1)))
        self.assertEqual(items[1], ast.SetPropertiesMerge(
            ast.Variable("n"), ast.MapLit([("a", ast.Literal(1))])))
        self.assertEqual(items[2], ast.SetPropertiesReplace(
            ast.Variable("n"), ast.MapLit([("b", ast.Literal(2))])))
        self.assertEqual(items[3], ast.SetLabels(ast.Variable("n"),
                                                 ["Label", "Other"]))

    def test_set_nested_property(self) -> None:
        parsed = clause("MATCH (n) SET n.a.b = 1 RETURN n", index=1)
        self.assertEqual(parsed.items[0],
                         ast.SetProperty(ast.Property(ast.Variable("n"), "a"),
                                         "b", ast.Literal(1)))

    def test_set_whole_map_from_parameter(self) -> None:
        parsed = clause("MATCH (n) SET n = $props RETURN n", index=1)
        self.assertEqual(parsed.items,
                         [ast.SetPropertiesReplace(ast.Variable("n"),
                                                   ast.Parameter("props"))])

    def test_set_merge_from_parameter(self) -> None:
        parsed = clause("MATCH (n) SET n += $props RETURN n", index=1)
        self.assertEqual(parsed.items,
                         [ast.SetPropertiesMerge(ast.Variable("n"),
                                                 ast.Parameter("props"))])

    def test_remove(self) -> None:
        parsed = clause("MATCH (n) REMOVE n.x, n:Label RETURN n", index=1)
        self.assertIsInstance(parsed, ast.Remove)
        self.assertEqual(parsed.items,
                         [ast.RemoveProperty(ast.Variable("n"), "x"),
                          ast.RemoveLabels(ast.Variable("n"), ["Label"])])

    def test_remove_labels_only(self) -> None:
        parsed = clause("MATCH (n) REMOVE n:Label:Other RETURN n", index=1)
        self.assertEqual(parsed.items,
                         [ast.RemoveLabels(ast.Variable("n"), ["Label", "Other"])])

    def test_set_single_property_with_parameter(self) -> None:
        parsed = clause("MATCH (n) WHERE n.id = $id SET n.name = $name "
                        "RETURN n", index=1)
        self.assertEqual(parsed.items,
                         [ast.SetProperty(ast.Variable("n"), "name",
                                          ast.Parameter("name"))])

    def test_delete(self) -> None:
        parsed = clause("MATCH (n) DELETE n", index=1)
        self.assertIsInstance(parsed, ast.Delete)
        self.assertFalse(parsed.detach)
        self.assertEqual(parsed.exprs, [ast.Variable("n")])

    def test_delete_multiple(self) -> None:
        parsed = clause("MATCH (a), (b) DELETE a, b", index=1)
        self.assertEqual(parsed.exprs, [ast.Variable("a"), ast.Variable("b")])

    def test_detach_delete(self) -> None:
        parsed = clause("MATCH (n) DETACH DELETE n", index=1)
        self.assertIsInstance(parsed, ast.Delete)
        self.assertTrue(parsed.detach)
        self.assertEqual(parsed.exprs, [ast.Variable("n")])

    def test_unwind(self) -> None:
        parsed = clause("UNWIND [1, 2] AS x RETURN x")
        self.assertIsInstance(parsed, ast.Unwind)
        self.assertEqual(parsed.variable, "x")
        self.assertEqual(parsed.expr,
                         ast.ListLit([ast.Literal(1), ast.Literal(2)]))

    def test_unwind_parameter(self) -> None:
        parsed = clause("UNWIND $rows AS row RETURN row")
        self.assertEqual(parsed.expr, ast.Parameter("rows"))

    def test_return_basic(self) -> None:
        parsed = clause("RETURN n")
        self.assertIsInstance(parsed, ast.Return)
        self.assertFalse(parsed.distinct)
        self.assertEqual(parsed.items[0].expr, ast.Variable("n"))
        self.assertEqual(parsed.items[0].text, "n")
        self.assertEqual(parsed.order_by, [])
        self.assertIsNone(parsed.skip)
        self.assertIsNone(parsed.limit)

    def test_return_full_modifiers(self) -> None:
        parsed = clause("MATCH (n) RETURN DISTINCT n.name AS name, count(*) AS c "
                        "ORDER BY name DESC, count(*) SKIP 2 LIMIT 5", index=1)
        self.assertTrue(parsed.distinct)
        self.assertEqual([item.alias for item in parsed.items], ["name", "c"])
        self.assertEqual(len(parsed.order_by), 2)
        self.assertTrue(parsed.order_by[0].descending)
        self.assertFalse(parsed.order_by[1].descending)
        self.assertEqual(parsed.skip, ast.Literal(2))
        self.assertEqual(parsed.limit, ast.Literal(5))

    def test_with_full_modifiers(self) -> None:
        parsed = clause("MATCH (n) WITH DISTINCT n.name AS name WHERE name <> 'x' "
                        "ORDER BY name LIMIT 10 RETURN name", index=1)
        self.assertIsInstance(parsed, ast.With)
        self.assertTrue(parsed.distinct)
        self.assertEqual(parsed.items[0].alias, "name")
        self.assertEqual(parsed.where,
                         ast.Binary("<>", ast.Variable("name"), ast.Literal("x")))
        self.assertEqual(parsed.order_by[0].expr, ast.Variable("name"))
        self.assertEqual(parsed.limit, ast.Literal(10))
        self.assertIsNone(parsed.skip)

    def test_with_where_after_order_by(self) -> None:
        parsed = clause("MATCH (n) WITH n ORDER BY n.x WHERE n.y > 1 RETURN n",
                        index=1)
        self.assertEqual(parsed.order_by[0].expr, ast.Property(ast.Variable("n"), "x"))
        self.assertEqual(parsed.where,
                         ast.Binary(">", ast.Property(ast.Variable("n"), "y"),
                                    ast.Literal(1)))

    def test_call_without_yield(self) -> None:
        parsed = clause("CALL db.labels()")
        self.assertIsInstance(parsed, ast.Call)
        self.assertEqual(parsed.name, "db.labels")
        self.assertEqual(parsed.args, [])
        self.assertIsNone(parsed.yields)
        self.assertIsNone(parsed.where)

    def test_call_property_keys(self) -> None:
        parsed = clause("CALL db.propertyKeys()")
        self.assertEqual(parsed.name, "db.propertyKeys")
        self.assertEqual(parsed.args, [])
        self.assertIsNone(parsed.yields)

    def test_call_with_args(self) -> None:
        parsed = clause("CALL db.index.fulltext.queryNodes('idx', $q)")
        self.assertEqual(parsed.name, "db.index.fulltext.queryNodes")
        self.assertEqual(parsed.args, [ast.Literal("idx"), ast.Parameter("q")])

    def test_call_yield(self) -> None:
        parsed = clause("CALL db.labels() YIELD label RETURN label")
        self.assertEqual([item.expr for item in parsed.yields],
                         [ast.Variable("label")])
        self.assertIsNone(parsed.yields[0].alias)
        self.assertEqual(parsed.yields[0].text, "label")

    def test_call_yield_alias_and_where(self) -> None:
        parsed = clause("CALL dbms.components() YIELD name, versions AS v "
                        "WHERE name <> 'x' RETURN v")
        self.assertEqual(parsed.name, "dbms.components")
        self.assertEqual([item.alias for item in parsed.yields], [None, "v"])
        self.assertEqual(parsed.where,
                         ast.Binary("<>", ast.Variable("name"), ast.Literal("x")))

    def test_union(self) -> None:
        statement = parse("MATCH (n) RETURN n UNION MATCH (m) RETURN m")
        self.assertIsInstance(statement, ast.Statement)
        self.assertEqual(len(statement.parts), 2)
        self.assertEqual(statement.union_all, [False])
        self.assertEqual(len(statement.parts[0].clauses), 2)

    def test_union_all(self) -> None:
        statement = parse("RETURN 1 UNION ALL RETURN 2")
        self.assertEqual(statement.union_all, [True])

    def test_union_mixed(self) -> None:
        statement = parse("RETURN 1 UNION ALL RETURN 2 UNION RETURN 3")
        self.assertEqual(statement.union_all, [True, False])
        self.assertEqual(len(statement.parts), 3)

    def test_clause_combination(self) -> None:
        parsed = query("MATCH (n:Person) WHERE n.age > 30 "
                       "RETURN n.name AS name, count(*) AS c "
                       "ORDER BY name ASC SKIP 1 LIMIT 2")
        kinds = [type(c).__name__ for c in parsed.clauses]
        self.assertEqual(kinds, ["Match", "Return"])

    def test_long_pipeline(self) -> None:
        parsed = query("MATCH (a:Person)-[r:KNOWS]->(b) "
                       "WHERE a.age > 20 AND b.age < 60 "
                       "WITH a, count(b) AS friends WHERE friends >= 2 "
                       "RETURN a.name AS name, friends "
                       "ORDER BY friends DESC LIMIT 10")
        self.assertEqual([type(c).__name__ for c in parsed.clauses],
                         ["Match", "With", "Return"])
        self.assertTrue(parsed.clauses[1].where.op == ">=")

    def test_statement_single_part(self) -> None:
        statement = parse("RETURN 1")
        self.assertEqual(statement.union_all, [])
        self.assertEqual(len(statement.parts), 1)
        self.assertEqual(len(statement.parts[0].clauses), 1)

    def test_trailing_semicolon(self) -> None:
        self.assertEqual(parse("RETURN 1;").parts, parse("RETURN 1").parts)

    def test_parse_query_rejects_union(self) -> None:
        with self.assertRaises(Neo4jError) as ctx:
            parse_query("RETURN 1 UNION RETURN 2")
        self.assertEqual(ctx.exception.code, SYNTAX_ERROR)


# ================================================================ Projection.text


class TestProjectionText(unittest.TestCase):
    """无别名时列名 = 源码原文，必须精确。"""

    def test_property_text(self) -> None:
        parsed = clause("RETURN n.name AS name")
        self.assertEqual(parsed.items[0].text, "n.name")
        self.assertEqual(parsed.items[0].name(), "name")

    def test_count_star_text(self) -> None:
        parsed = clause("RETURN count(*)")
        self.assertEqual(parsed.items[0].text, "count(*)")
        self.assertEqual(parsed.items[0].name(), "count(*)")

    def test_variable_text(self) -> None:
        self.assertEqual(clause("RETURN n").items[0].text, "n")

    def test_text_ignores_inner_spacing_at_bounds(self) -> None:
        parsed = clause("RETURN   size( n.x )  AS s")
        self.assertEqual(parsed.items[0].text, "size( n.x )")

    def test_text_multiline(self) -> None:
        parsed = clause("MATCH (n)\nRETURN\n   n.name\n   AS name", index=1)
        self.assertEqual(parsed.items[0].text, "n.name")
        self.assertEqual(parsed.items[0].alias, "name")


# ================================================================ 错误


class TestErrors(unittest.TestCase):
    """错误用例：错误码固定为 SYNTAX_ERROR，且消息带行列号与源码片段。"""

    def assert_syntax_error(self, text: str) -> Neo4jError:
        with self.assertRaises(Neo4jError) as ctx:
            parse(text)
        exc = ctx.exception
        self.assertEqual(exc.code, SYNTAX_ERROR)
        self.assertIn("(line ", exc.message)
        self.assertIn("column ", exc.message)
        self.assertIn("^", exc.message)
        return exc

    def test_unterminated_string(self) -> None:
        self.assert_syntax_error("RETURN 'abc")

    def test_unterminated_bracket(self) -> None:
        self.assert_syntax_error("MATCH (n RETURN n")

    def test_unterminated_list(self) -> None:
        self.assert_syntax_error("RETURN [1, 2")

    def test_match_without_pattern(self) -> None:
        self.assert_syntax_error("MATCH")

    def test_return_without_expression(self) -> None:
        self.assert_syntax_error("RETURN")

    def test_illegal_character(self) -> None:
        exc = self.assert_syntax_error("RETURN §")
        self.assertIn("unexpected character", exc.message)
        # 脱字符精确指在非法字符下方（列 8）
        self.assertEqual(exc.message.splitlines()[-1], "       ^")

    def test_order_by_without_expression(self) -> None:
        self.assert_syntax_error("MATCH (n) RETURN n ORDER BY")

    def test_set_without_assignment(self) -> None:
        self.assert_syntax_error("MATCH (n) SET n RETURN n")

    def test_remove_without_property_or_label(self) -> None:
        self.assert_syntax_error("MATCH (n) REMOVE n RETURN n")

    def test_extra_semicolon(self) -> None:
        self.assert_syntax_error("RETURN 1;;")

    def test_semicolon_in_the_middle(self) -> None:
        self.assert_syntax_error("RETURN 1; RETURN 2")

    def test_label_without_name(self) -> None:
        self.assert_syntax_error("MATCH (n:) RETURN n")

    def test_relationship_type_without_name(self) -> None:
        self.assert_syntax_error("MATCH (a)-[r:]-(b) RETURN a")

    def test_empty_parameter(self) -> None:
        self.assert_syntax_error("RETURN $")

    def test_typo_clause_reports_position(self) -> None:
        exc = self.assert_syntax_error("MATCH (n) RETRUN n")
        self.assertIn("Invalid input 'RETRUN'", exc.message)
        self.assertIn("(line 1, column 11 (offset: 10))", exc.message)
        self.assertIn('"MATCH (n) RETRUN n"', exc.message)

    def test_error_on_second_line(self) -> None:
        exc = self.assert_syntax_error("MATCH (n)\nRETRUN n")
        self.assertIn("(line 2, column 1 (offset: 10))", exc.message)
        self.assertIn('"RETRUN n"', exc.message)

    def test_where_cannot_stand_alone(self) -> None:
        exc = self.assert_syntax_error("WHERE 1 RETURN 1")
        self.assertIn("WHERE", exc.message)

    def test_call_subquery_rejected(self) -> None:
        exc = self.assert_syntax_error("CALL { RETURN 1 }")
        self.assertIn("CALL { }", exc.message)

    def test_explain_rejected(self) -> None:
        exc = self.assert_syntax_error("EXPLAIN MATCH (n) RETURN n")
        self.assertIn("EXPLAIN", exc.message)

    def test_profile_rejected(self) -> None:
        self.assert_syntax_error("PROFILE MATCH (n) RETURN n")

    def test_create_index_rejected(self) -> None:
        exc = self.assert_syntax_error(
            "CREATE INDEX foo FOR (n:Person) ON (n.name)")
        self.assertIn("CREATE INDEX", exc.message)

    def test_keyword_as_alias_rejected(self) -> None:
        self.assert_syntax_error("MATCH (n) RETURN n AS order")

    def test_missing_rel_bracket_content(self) -> None:
        self.assert_syntax_error("MATCH (a)-[:]->(b) RETURN a")

    def test_dangling_operator(self) -> None:
        self.assert_syntax_error("RETURN 1 +")

    def test_limit_without_expression(self) -> None:
        self.assert_syntax_error("MATCH (n) RETURN n LIMIT")

    def test_union_without_second_part(self) -> None:
        self.assert_syntax_error("MATCH (n) RETURN n UNION")

    def test_case_without_when(self) -> None:
        self.assert_syntax_error("RETURN CASE END")

    def test_star_only_allowed_in_count(self) -> None:
        self.assert_syntax_error("RETURN size(*)")

    def test_distinct_not_allowed_for_non_aggregate(self) -> None:
        self.assert_syntax_error("RETURN size(DISTINCT n)")

    def test_empty_input(self) -> None:
        exc = self.assert_syntax_error("")
        self.assertIn("Unexpected end of input", exc.message)

    def test_path_variable_requires_node_pattern(self) -> None:
        exc = self.assert_syntax_error("MATCH p = 1 RETURN p")
        self.assertIn("Invalid input '1'", exc.message)

    def test_path_variable_requires_expression(self) -> None:
        exc = self.assert_syntax_error("MATCH p = RETURN p")
        self.assertIn("Invalid input 'RETURN'", exc.message)

    def test_create_path_variable_requires_node_pattern(self) -> None:
        self.assert_syntax_error("CREATE p = 1")

    def test_subscript_assignment_rejected(self) -> None:
        # 冻结的 AST 只有 SetProperty(target, key, value)，表达不了下标赋值
        exc = self.assert_syntax_error("MATCH (n) SET n.x[0] = 1 RETURN n")
        self.assertIn("下标", exc.message)

    def test_numbered_hop_must_be_integer(self) -> None:
        self.assert_syntax_error("MATCH (a)-[r*1.5]-(b) RETURN a")

    def test_unknown_char_in_string_escape(self) -> None:
        self.assert_syntax_error(r"RETURN 'a\q'")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
