"""Cypher 子句流水线执行器。

设计要点：

- **以行为单位**：一条查询就是一串子句依次处理 ``list[dict]``（每行是「变量名 -> 值」的绑定）。
  这与 Neo4j 的火山模型不同，但语义等价、实现简单，且结果本来就是一次性物化的
  （Bolt 回包时一次性 PULL 完）。
- **写操作与事务分离**：执行器不负责 BEGIN/COMMIT；已经处于事务中就直接写，否则由
  :func:`execute` 自己包一个隐式事务。
- **模式匹配**用深度优先展开：节点按标签/属性过滤，关系按类型/方向/长度过滤，同一条
  ``MATCH`` 里的关系不重复（Cypher 的 relationship isomorphism）。
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Iterable

from . import ast, values
from .engine import GraphEngine
from .errors import (
    ARGUMENT_ERROR,
    CONSTRAINT_VALIDATION_FAILED,
    ENTITY_NOT_FOUND,
    FUNCTION_NOT_FOUND,
    PROCEDURE_NOT_FOUND,
    SYNTAX_ERROR,
    TYPE_ERROR,
    Neo4jError,
)
from .expr import EvalContext, contains_aggregate, evaluate, project

#: 变长关系无上限时的硬顶（真实 Neo4j 也会在路径爆炸时抛错；这里给个明确上限）。
MAX_VAR_LENGTH = 10

#: 统计字段（与 Neo4j 的 ResultSummary 对齐）
STAT_KEYS = (
    "nodes_created",
    "nodes_deleted",
    "relationships_created",
    "relationships_deleted",
    "properties_set",
    "labels_added",
    "labels_removed",
    "indexes_added",
    "indexes_removed",
    "constraints_added",
    "constraints_removed",
)


@dataclass
class Result:
    """执行结果：列名 + 物化记录 + 统计。"""

    fields: list[str] = field(default_factory=list)
    records: list[list] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        for key in STAT_KEYS:
            self.stats.setdefault(key, 0)

    @property
    def contains_updates(self) -> bool:
        return any(self.stats.get(key) for key in STAT_KEYS)


@dataclass
class ExecContext:
    """执行上下文：参数、库名、引擎。"""

    engine: GraphEngine
    params: dict = field(default_factory=dict)
    db: str = "neo4j"

    def eval_ctx(self) -> EvalContext:
        return EvalContext(params=self.params, engine=self.engine)


# ================================================================ 入口


#: 会改数据的子句类型；只读语句不申请写锁
WRITE_CLAUSES = (ast.Create, ast.Merge, ast.Set, ast.Remove, ast.Delete)


def is_read_only(statement: ast.Statement) -> bool:
    """判断整条语句是否只读（含 UNION 的每个部分）。"""
    for part in statement.parts:
        for clause in part.clauses:
            if isinstance(clause, WRITE_CLAUSES):
                return False
    return True


def execute(engine: GraphEngine, statement: ast.Statement,
            params: dict | None = None, db: str = "neo4j",
            *, defer_commit: bool = False) -> Result:
    """执行一条语句。

    - 只读语句**不开事务**：WAL 下直接读快照，不会被别人的写事务卡住；
    - 写语句：已有事务就加入，没有就自己开 ``BEGIN IMMEDIATE``；
    - ``defer_commit=True`` 时把提交留给调用方（Bolt 层在结果被 PULL/DISCARD 完
      才提交，未消费就 RESET/断连则回滚，尽量贴近真实 Neo4j 的提交时机）。
    """
    ctx = ExecContext(engine, dict(params or {}), db)
    own_tx = not engine.in_tx and not is_read_only(statement)
    if own_tx:
        engine.begin()
    try:
        result = _run_statement(engine, statement, ctx)
    except BaseException:
        if own_tx:
            engine.rollback()
        raise
    if own_tx and not defer_commit:
        engine.commit()
    return result


def _run_statement(engine: GraphEngine, statement: ast.Statement,
                   ctx: ExecContext) -> Result:
    if not statement.parts:
        raise Neo4jError(SYNTAX_ERROR, "查询为空")

    stats = {key: 0 for key in STAT_KEYS}
    fields: list[str] = []
    records: list[list] = []
    for index, query in enumerate(statement.parts):
        part = _run_query(engine, query, ctx)
        for key in STAT_KEYS:
            stats[key] += part.stats.get(key, 0)
        if index == 0:
            fields = list(part.fields)
        elif part.fields != fields:
            raise Neo4jError(
                SYNTAX_ERROR,
                "All sub queries in an UNION must have the same column names"
                f"（{_names(fields)} vs {_names(part.fields)}）")
        records.extend(part.records)

    # UNION 去重：只有在两个部分之间不是 UNION ALL 时才需要
    if any(not flag for flag in statement.union_all):
        seen = set()
        unique = []
        for record in records:
            key = _row_key(record)
            if key in seen:
                continue
            seen.add(key)
            unique.append(record)
        records = unique
    return Result(fields=fields, records=records, stats=stats)


def _names(fields: Iterable[str]) -> str:
    return ", ".join(fields)


def _run_query(engine: GraphEngine, query: ast.Query, ctx: ExecContext) -> Result:
    rows: list[dict] = [{}]
    fields: list[str] = []
    stats = {key: 0 for key in STAT_KEYS}
    for clause in query.clauses:
        if isinstance(clause, ast.Match):
            rows = _run_match(engine, clause, rows, ctx)
        elif isinstance(clause, ast.Create):
            rows, delta = _run_create(engine, clause, rows, ctx)
            _merge_stats(stats, delta)
        elif isinstance(clause, ast.Merge):
            rows, delta = _run_merge(engine, clause, rows, ctx)
            _merge_stats(stats, delta)
        elif isinstance(clause, ast.Set):
            delta = _run_set(engine, clause, rows, ctx)
            _merge_stats(stats, delta)
        elif isinstance(clause, ast.Remove):
            delta = _run_remove(engine, clause, rows, ctx)
            _merge_stats(stats, delta)
        elif isinstance(clause, ast.Delete):
            delta = _run_delete(engine, clause, rows, ctx)
            _merge_stats(stats, delta)
        elif isinstance(clause, ast.Unwind):
            rows = _run_unwind(engine, clause, rows, ctx)
        elif isinstance(clause, ast.Call):
            rows, call_fields = _run_call(engine, clause, rows, ctx)
            if not fields:
                fields = call_fields
        elif isinstance(clause, ast.With):
            fields, rows = _project(engine, clause, rows, ctx)
        elif isinstance(clause, ast.Return):
            fields, rows = _project(engine, clause, rows, ctx)
            return Result(fields=fields,
                          records=[_row_to_record(row, fields) for row in rows],
                          stats=stats)
        else:  # pragma: no cover - 兜底
            raise Neo4jError(SYNTAX_ERROR, f"不认识的子句 {type(clause).__name__}")

    last = query.clauses[-1]
    if isinstance(last, ast.With):
        raise Neo4jError(
            SYNTAX_ERROR,
            "Query cannot conclude with WITH (must be a RETURN clause, an update "
            "clause, or a procedure call)")
    if isinstance(last, WRITE_CLAUSES):
        # 只有写子句（CREATE/SET/DELETE ...）→ 没有输出列
        return Result(fields=[], records=[], stats=stats)
    if isinstance(last, ast.Call):
        return Result(fields=fields,
                      records=[_row_to_record(row, fields) for row in rows],
                      stats=stats)
    # 与 Neo4j 一致：查询不能以 MATCH/UNWIND 结尾
    raise Neo4jError(
        SYNTAX_ERROR,
        f"Query cannot conclude with {type(last).__name__.upper()}"
        " (must be a RETURN clause, an update clause, or a procedure call)")


def _row_to_record(row: dict, fields: list[str]) -> list:
    return [row.get(name) for name in fields]


def _merge_stats(stats: dict, delta: dict) -> None:
    for key, value in delta.items():
        if key in stats:
            stats[key] += value


def _row_key(record: Iterable) -> tuple:
    return tuple(values.sort_key(value) for value in record)


# ================================================================ MATCH


def _run_match(engine: GraphEngine, clause: ast.Match,
               rows: list[dict], ctx: ExecContext) -> list[dict]:
    """展开模式；OPTIONAL MATCH 无匹配时保留一行（模式变量置 None）。"""
    ev = ctx.eval_ctx()
    variables = _pattern_variables(clause.pattern)
    out: list[dict] = []
    for row in rows:
        matched = _match_pattern(engine, clause.pattern, row, ev)
        if clause.where is not None:
            matched = [item for item in matched
                       if _truthy(evaluate(clause.where, item, ev))]
        if matched:
            out.extend(matched)
        elif clause.optional:
            blank = dict(row)
            for name in variables:
                blank.setdefault(name, None)
            out.append(blank)
    return out


def _truthy(value: Any) -> bool:
    return value is True


def _pattern_variables(pattern: ast.Pattern) -> list[str]:
    """模式里引入的所有变量（含路径变量），用于 OPTIONAL MATCH 补空。"""
    names = []
    for chain in pattern.chains:
        if chain.variable and chain.variable not in names:
            names.append(chain.variable)
        for element in chain.elements:
            variable = getattr(element, "variable", None)
            if variable and variable not in names:
                names.append(variable)
    return names


def _match_pattern(engine: GraphEngine, pattern: ast.Pattern, row: dict,
                   ev: EvalContext) -> list[dict]:
    """整条 MATCH 一次展开；关系 id 在整条模式内不重复。"""
    states = [(dict(row), frozenset())]
    for chain in pattern.chains:
        expanded: list[tuple[dict, frozenset]] = []
        for state, used in states:
            for binding, used2 in _walk_chain(engine, chain, state, ev, used):
                expanded.append((binding, used2))
        states = expanded
        if not states:
            return []
    return [state for state, _ in states]


def _walk_chain(engine: GraphEngine, chain: ast.PatternChain, row: dict,
                ev: EvalContext, used: frozenset) -> list[tuple[dict, frozenset]]:
    first = chain.elements[0]
    results: list[tuple[dict, frozenset]] = []
    for binding, node in _match_node(engine, first, row, ev):
        results.extend(_walk_rel(engine, chain, binding, node, ev, used, 1,
                                 [node], []))
    return results


def _walk_rel(engine: GraphEngine, chain: ast.PatternChain, row: dict,
              start_node: values.Node, ev: EvalContext, used: frozenset,
              index: int, path_nodes: list[values.Node],
              path_rels: list[values.Rel]) -> list[tuple[dict, frozenset]]:
    if index >= len(chain.elements):
        if chain.variable:
            row = dict(row, **{chain.variable: values.Path(
                tuple(path_nodes), tuple(path_rels))})
        return [(row, used)]
    rel_pattern: ast.RelPattern = chain.elements[index]
    node_pattern: ast.NodePattern = chain.elements[index + 1]
    out: list[tuple[dict, frozenset]] = []
    for rels, end_node, extra_nodes in _expand_rel(engine, rel_pattern, start_node,
                                                   row, ev, used):
        used2 = used | frozenset(rel.id for rel in rels)
        for binding, target in _match_node(engine, node_pattern, row, ev, end_node):
            if rel_pattern.variable:
                value = rels[0] if len(rels) == 1 else list(rels)
                existing = binding.get(rel_pattern.variable, _MISSING)
                if existing is not _MISSING and not _rel_binding_equals(existing, rels):
                    continue
                binding = dict(binding, **{rel_pattern.variable: value})
            out.extend(_walk_rel(engine, chain, binding, target, ev, used2, index + 2,
                                 path_nodes + extra_nodes, path_rels + list(rels)))
    return out


_MISSING = object()


def _rel_binding_equals(existing: Any, rels: list[values.Rel]) -> bool:
    if isinstance(existing, list):
        return len(existing) == len(rels) and all(
            isinstance(item, values.Rel) and item.id == rel.id
            for item, rel in zip(existing, rels))
    return len(rels) == 1 and isinstance(existing, values.Rel) and existing.id == rels[0].id


def _match_node(engine: GraphEngine, pattern: ast.NodePattern, row: dict,
                ev: EvalContext, fixed: values.Node | None = None):
    """产出 (binding, node) 序列。``fixed`` 用于关系另一端已确定节点的情形。

    变量**已绑定为 null**（典型来源：``OPTIONAL MATCH`` 没匹配上）时不再重新绑定，
    否则 ``OPTIONAL MATCH (x:NoSuch) MATCH (x)`` 会错误地匹配到任意节点。
    """
    variable = pattern.variable
    if variable is not None and variable in row:
        bound = row[variable]
        if bound is None or not isinstance(bound, values.Node):
            return
        candidates = [bound] if fixed is None or fixed.id == bound.id else []
    elif fixed is not None:
        candidates = [fixed]
    else:
        candidates = engine.all_nodes(pattern.labels or None)

    props = None
    if pattern.props is not None:
        props = evaluate(pattern.props, row, ev)
        if props is None:
            props = {}
        if not isinstance(props, dict):
            raise Neo4jError(TYPE_ERROR, "模式里的属性必须是映射")

    for node in candidates:
        if pattern.labels and not all(label in node.labels for label in pattern.labels):
            continue
        if props and not all(values.equals(node.props.get(key), value)
                             for key, value in props.items()):
            continue
        if variable:
            yield dict(row, **{variable: node}), node
        else:
            yield row, node


def _expand_rel(engine: GraphEngine, pattern: ast.RelPattern, start: values.Node,
                row: dict, ev: EvalContext, used: frozenset):
    """产出 ``(rels, end_node, 新增节点列表)``。

    单跳也统一成列表；``新增节点列表`` 用于还原 ``p = (...)`` 的完整路径节点序列。
    """
    props = None
    if pattern.props is not None:
        props = evaluate(pattern.props, row, ev)
        if props is None:
            props = {}
        if not isinstance(props, dict):
            raise Neo4jError(TYPE_ERROR, "模式里的属性必须是映射")

    def ok(rel: values.Rel) -> bool:
        if rel.id in used:
            return False
        if pattern.types and rel.type not in pattern.types:
            return False
        if props and not all(values.equals(rel.props.get(key), value)
                             for key, value in props.items()):
            return False
        return True

    if pattern.min_hops == 1 and pattern.max_hops == 1:
        for rel in engine.node_rels(start.id, pattern.types or None,
                                    pattern.direction):
            if not ok(rel):
                continue
            end_id = rel.end if rel.start == start.id else rel.start
            node = engine.get_node(end_id)
            if node is not None:
                yield [rel], node, [node]
        return

    max_hops = pattern.max_hops
    if max_hops is None:
        max_hops = MAX_VAR_LENGTH
    if pattern.min_hops > MAX_VAR_LENGTH:
        raise Neo4jError(
            ARGUMENT_ERROR,
            f"变长关系至少 {pattern.min_hops} 跳超出本实现上限 {MAX_VAR_LENGTH}"
            "（见 docs/neo4j.md「未支持与降级」）")
    max_hops = min(max_hops, MAX_VAR_LENGTH)

    def walk(node: values.Node, rels: list[values.Rel], visited: frozenset,
             nodes: list[values.Node]):
        depth = len(rels)
        if depth >= pattern.min_hops:
            yield list(rels), node, list(nodes)
        if depth >= max_hops:
            return
        for rel in engine.node_rels(node.id, pattern.types or None, pattern.direction):
            if not ok(rel) or rel.id in visited:
                continue
            end_id = rel.end if rel.start == node.id else rel.start
            nxt = engine.get_node(end_id)
            if nxt is None:
                continue
            yield from walk(nxt, rels + [rel], visited | {rel.id}, nodes + [nxt])

    yield from walk(start, [], frozenset(), [])


# ================================================================ CREATE


def _run_create(engine: GraphEngine, clause: ast.Create, rows: list[dict],
                ctx: ExecContext) -> tuple[list[dict], dict]:
    ev = ctx.eval_ctx()
    delta = {key: 0 for key in STAT_KEYS}
    out = []
    for row in rows:
        binding = dict(row)
        for chain in clause.pattern.chains:
            binding = _create_chain(engine, chain, binding, ev, delta)
        out.append(binding)
    return out, delta


def _create_chain(engine: GraphEngine, chain: ast.PatternChain, row: dict,
                  ev: EvalContext, delta: dict) -> dict:
    """按顺序实例化一条链：已绑定的节点复用，未绑定的创建，关系一律新建。

    注意循环以**节点模式**为步长：``elements`` 是 ``[节点, 关系, 节点, ...]``，
    每轮消费「一个关系 + 一个节点」，这样每个节点模式只会被实例化一次
    （早期版本按 2 前进，会把链尾的节点再建一遍）。
    """
    binding = dict(row)
    elements = chain.elements
    current: values.Node = _create_or_reuse_node(engine, elements[0], binding, ev, delta)
    if elements[0].variable:
        binding[elements[0].variable] = current
    index = 1
    while index + 1 < len(elements):
        rel_pattern: ast.RelPattern = elements[index]
        target: ast.NodePattern = elements[index + 1]
        end_node = _create_or_reuse_node(engine, target, binding, ev, delta)
        if target.variable:
            binding[target.variable] = end_node
        props = _eval_props(rel_pattern.props, binding, ev)
        rel_type = _single_type(rel_pattern)
        if rel_pattern.direction == "in":
            rel = engine.create_rel(end_node.id, current.id, rel_type, props)
        else:
            rel = engine.create_rel(current.id, end_node.id, rel_type, props)
        delta["relationships_created"] += 1
        delta["properties_set"] += len(rel.props)
        if rel_pattern.variable:
            binding[rel_pattern.variable] = rel
        current = end_node
        index += 2
    return binding


def _single_type(pattern: ast.RelPattern) -> str:
    if not pattern.types:
        raise Neo4jError(SYNTAX_ERROR, "创建关系时必须指定类型，例如 -[:KNOWS]->")
    if len(pattern.types) > 1:
        raise Neo4jError(SYNTAX_ERROR, "创建关系时不能有多个类型")
    if pattern.min_hops != 1 or pattern.max_hops != 1:
        raise Neo4jError(TYPE_ERROR, "创建关系不支持变长模式")
    return pattern.types[0]


def _eval_props(expr: ast.Expr | None, row: dict, ev: EvalContext) -> dict:
    if expr is None:
        return {}
    props = evaluate(expr, row, ev)
    if props is None:
        return {}
    if not isinstance(props, dict):
        raise Neo4jError(TYPE_ERROR, "属性必须是映射")
    return props


def _create_or_reuse_node(engine: GraphEngine, pattern: ast.NodePattern, row: dict,
                          ev: EvalContext, delta: dict) -> values.Node:
    variable = pattern.variable
    if variable and row.get(variable) is not None:
        existing = row[variable]
        if not isinstance(existing, values.Node):
            raise Neo4jError(TYPE_ERROR, f"变量 `{variable}` 不是节点")
        return existing
    props = _eval_props(pattern.props, row, ev)
    node = engine.create_node(list(pattern.labels), props)
    delta["nodes_created"] += 1
    delta["labels_added"] += len(node.labels)
    delta["properties_set"] += len(node.props)
    return node


# ================================================================ MERGE


def _run_merge(engine: GraphEngine, clause: ast.Merge, rows: list[dict],
               ctx: ExecContext) -> tuple[list[dict], dict]:
    ev = ctx.eval_ctx()
    delta = {key: 0 for key in STAT_KEYS}
    out: list[dict] = []
    for row in rows:
        matched = _match_pattern(engine, clause.pattern, row, ev)
        if matched:
            for binding in matched:
                _apply_set_items(engine, clause.on_match, binding, ev, delta)
            out.extend(matched)
        else:
            created = dict(row)
            for chain in clause.pattern.chains:
                created = _create_chain(engine, chain, created, ev, delta)
            _apply_set_items(engine, clause.on_create, created, ev, delta)
            out.append(created)
    return out, delta


# ================================================================ SET / REMOVE


def _run_set(engine: GraphEngine, clause: ast.Set, rows: list[dict],
             ctx: ExecContext) -> dict:
    ev = ctx.eval_ctx()
    delta = {key: 0 for key in STAT_KEYS}
    for row in rows:
        _apply_set_items(engine, clause.items, row, ev, delta)
    return delta


def _apply_set_items(engine: GraphEngine, items: list[ast.SetItem], row: dict,
                     ev: EvalContext, delta: dict) -> None:
    for item in items:
        if isinstance(item, ast.SetLabels):
            target = evaluate(item.target, row, ev)
            if target is None:
                continue
            if not isinstance(target, values.Node):
                raise Neo4jError(
                    TYPE_ERROR,
                    "Type mismatch: labels can only be set on nodes but was "
                    f"{values.type_name(target)}（SET n:Label）")
            before = set(target.labels)
            entity = engine.update_node(target.id, add_labels=item.labels)
            delta["labels_added"] += len(set(entity.labels) - before)
            row[_target_variable(item.target)] = entity
        elif isinstance(item, ast.SetProperty):
            target = evaluate(item.target, row, ev)
            if target is None:
                continue
            _require_entity(target, "SET")
            value = evaluate(item.value, row, ev)
            if isinstance(target, values.Rel):
                entity = engine.update_rel(target.id, set_props={item.key: value})
            else:
                entity = engine.update_node(target.id, set_props={item.key: value})
            if value is not None:
                delta["properties_set"] += 1
            row[_target_variable(item.target)] = entity
        elif isinstance(item, (ast.SetPropertiesMerge, ast.SetPropertiesReplace)):
            target = evaluate(item.target, row, ev)
            if target is None:
                continue
            _require_entity(target, "SET")
            props = evaluate(item.value, row, ev)
            if props is None:
                props = {}
            if not isinstance(props, dict):
                raise Neo4jError(TYPE_ERROR, "SET 右侧必须是映射")
            if isinstance(item, ast.SetPropertiesReplace):
                old = target.props
                kwargs = dict(set_props=props, remove_props=list(old.keys()))
            else:
                kwargs = dict(set_props=props)
            if isinstance(target, values.Rel):
                entity = engine.update_rel(target.id, **kwargs)
            else:
                entity = engine.update_node(target.id, **kwargs)
            delta["properties_set"] += len([k for k, v in props.items() if v is not None])
            row[_target_variable(item.target)] = entity
        else:  # pragma: no cover - AST 兜底
            raise Neo4jError(SYNTAX_ERROR, "不支持的 SET 目标")


def _run_remove(engine: GraphEngine, clause: ast.Remove, rows: list[dict],
                ctx: ExecContext) -> dict:
    ev = ctx.eval_ctx()
    delta = {key: 0 for key in STAT_KEYS}
    for row in rows:
        for item in clause.items:
            target = evaluate(item.target, row, ev)
            if target is None:
                continue
            _require_entity(target, "REMOVE")
            if isinstance(item, ast.RemoveLabels):
                if not isinstance(target, values.Node):
                    raise Neo4jError(TYPE_ERROR, "只能从节点移除标签")
                before = set(target.labels)
                entity = engine.update_node(target.id, remove_labels=item.labels)
                delta["labels_removed"] += len(before - set(entity.labels))
            else:
                if isinstance(target, values.Rel):
                    entity = engine.update_rel(target.id, remove_props=[item.key])
                else:
                    entity = engine.update_node(target.id, remove_props=[item.key])
            row[_target_variable(item.target)] = entity
    return delta


def _target_variable(target: ast.Expr) -> str:
    if isinstance(target, ast.Variable):
        return target.name
    raise Neo4jError(SYNTAX_ERROR, "SET/REMOVE 的目标必须是变量")


def _require_entity(value: Any, clause: str) -> None:
    if not isinstance(value, (values.Node, values.Rel)):
        raise Neo4jError(
            TYPE_ERROR,
            f"Type mismatch: expected Node or Relationship but was {values.type_name(value)}"
            f"（{clause}）")


# ================================================================ DELETE / UNWIND


def _run_delete(engine: GraphEngine, clause: ast.Delete, rows: list[dict],
                ctx: ExecContext) -> dict:
    ev = ctx.eval_ctx()
    delta = {key: 0 for key in STAT_KEYS}
    deleted_nodes: set[int] = set()
    deleted_rels: set[int] = set()
    for row in rows:
        for expr in clause.exprs:
            value = evaluate(expr, row, ev)
            if value is None:
                continue
            items = value if isinstance(value, list) else [value]
            for item in items:
                if isinstance(item, values.Rel):
                    if item.id in deleted_rels:
                        continue
                    deleted_rels.add(item.id)
                    engine.delete_rel(item.id)
                    delta["relationships_deleted"] += 1
                elif isinstance(item, values.Node):
                    if item.id in deleted_nodes:
                        continue
                    deleted_nodes.add(item.id)
                    rels = [rel for rel in engine.node_rels(item.id)
                            if rel.id not in deleted_rels]
                    if rels and not clause.detach:
                        raise Neo4jError(
                            CONSTRAINT_VALIDATION_FAILED,
                            f"Cannot delete node<{item.id}>, because it still has "
                            "relationships. To delete this node, you must first "
                            "delete its relationships.")
                    if clause.detach:
                        delta["relationships_deleted"] += len(rels)
                        deleted_rels.update(rel.id for rel in rels)
                    engine.delete_node(item.id, detach=clause.detach)
                    delta["nodes_deleted"] += 1
                else:
                    raise Neo4jError(
                        TYPE_ERROR,
                        "Type mismatch: expected Node or Relationship but was "
                        f"{values.type_name(item)}（DELETE）")
    return delta


def _run_unwind(engine: GraphEngine, clause: ast.Unwind, rows: list[dict],
                ctx: ExecContext) -> list[dict]:
    ev = ctx.eval_ctx()
    out = []
    for row in rows:
        value = evaluate(clause.expr, row, ev)
        if value is None:
            continue
        # 真实 Neo4j 5：UNWIND 非列表值按「单个元素」处理（null 依旧产出 0 行）
        items = value if isinstance(value, (list, tuple)) else [value]
        for item in items:
            out.append(dict(row, **{clause.variable: item}))
    return out


# ================================================================ CALL


def _run_call(engine: GraphEngine, clause: ast.Call, rows: list[dict],
              ctx: ExecContext) -> tuple[list[dict], list[str]]:
    """执行过程调用，返回 ``(新行集合, 输出列名)``。

    列名独立于数据返回：空库时 ``CALL db.labels()`` 也要有 ``label`` 这一列，
    否则 ``fields`` 推不出来（而且空结果不能让整条语句变成"非法结尾"）。
    """
    ev = ctx.eval_ctx()
    name = clause.name.lower()
    if name == "db.labels":
        columns = ["label"]
        produced = [{"label": label} for label in engine.labels()]
    elif name == "db.relationshiptypes":
        columns = ["relationshipType"]
        produced = [{"relationshipType": rel_type} for rel_type in engine.rel_types()]
    elif name == "db.propertykeys":
        columns = ["propertyKey"]
        produced = [{"propertyKey": key} for key in engine.property_keys()]
    elif name == "dbms.components":
        columns = ["name", "versions", "edition"]
        produced = [{
            "name": "Neo4j Kernel",
            "versions": ["5.26.0"],
            "edition": "community",
        }]
    else:
        raise Neo4jError(
            PROCEDURE_NOT_FOUND,
            f"There is no procedure with the name `{clause.name}` registered for "
            "this database instance.")

    if clause.yields is not None:
        columns = [projection.name() for projection in clause.yields]
        rows_out = []
        for source in produced:
            mapped = {}
            for projection in clause.yields:
                key = _yield_source(projection)
                if key not in source:
                    raise Neo4jError(
                        SYNTAX_ERROR,
                        f"Unknown column `{key}` for procedure `{clause.name}`")
                mapped[projection.name()] = source[key]
            rows_out.append(mapped)
        produced = rows_out

    combined = []
    for row in rows:
        for produced_row in produced:
            combined.append(dict(row, **produced_row))
    if clause.where is not None:
        combined = [row for row in combined
                    if _truthy(evaluate(clause.where, row, ev))]
    return combined, columns


def _yield_source(projection: ast.Projection) -> str:
    if isinstance(projection.expr, ast.Variable):
        return projection.expr.name
    raise Neo4jError(SYNTAX_ERROR, "YIELD 的列必须是过程返回的列名")


# ================================================================ WITH / RETURN


def _project(engine: GraphEngine, clause: ast.With | ast.Return,
             rows: list[dict], ctx: ExecContext) -> tuple[list[str], list[dict]]:
    """投影 → WHERE → ORDER BY → SKIP/LIMIT，返回 (列名, 新行集合)。

    非聚合投影保留原行变量（Cypher 允许 ``ORDER BY`` 引用未投影的变量）；聚合投影之后
    行与输入不再一一对应，只保留输出列，``ORDER BY`` 用表达式结构匹配回输出列。
    """
    ev = ctx.eval_ctx()
    aggregated = any(contains_aggregate(item.expr) for item in clause.items)
    fields, tuples = project(rows, clause.items, ev, clause.distinct)
    projected = [dict(zip(fields, record)) for record in tuples]

    if aggregated:
        decorated = [dict(item) for item in projected]
        identity = {}
        for index, item in enumerate(clause.items):
            identity.setdefault(repr(item.expr), fields[index])
    else:
        decorated = []
        for row, record in zip(rows, tuples):
            merged = dict(row)
            merged.update(zip(fields, record))
            decorated.append(merged)
        identity = None

    where = getattr(clause, "where", None)
    if where is not None:
        keep = [_truthy(evaluate(where, item, ev)) for item in projected]
        projected = [item for item, flag in zip(projected, keep) if flag]
        decorated = [item for item, flag in zip(decorated, keep) if flag]

    if clause.order_by:
        order = list(range(len(decorated)))
        for item in reversed(clause.order_by):
            order.sort(key=lambda index: values.sort_key(
                _order_value(item.expr, decorated[index], identity, ev)),
                reverse=item.descending)
        projected = [projected[index] for index in order]

    projected = _slice_rows(projected, clause.skip, clause.limit, ev)
    return fields, projected


def _order_value(expr: ast.Expr, row: dict, identity: dict | None,
                 ev: EvalContext) -> Any:
    """ORDER BY 取值：聚合查询里优先按表达式结构找回输出列。"""
    if identity is not None:
        name = identity.get(repr(expr))
        if name is not None and name in row:
            return row[name]
    if identity is not None and isinstance(expr, ast.Variable) and expr.name not in row:
        raise Neo4jError(SYNTAX_ERROR, f"Variable `{expr.name}` not defined")
    return evaluate(expr, row, ev)


def _record_from_row(row: dict, fields: list[str]) -> list:
    return [row.get(name) for name in fields]


def _slice_rows(rows: list[dict], skip: ast.Expr | None, limit: ast.Expr | None,
                ev: EvalContext) -> list[dict]:
    start = _non_negative_int(skip, ev, "SKIP", 0)
    count = _non_negative_int(limit, ev, "LIMIT", None)
    rows = rows[start:]
    if count is not None:
        rows = rows[:count]
    return rows


def _non_negative_int(expr: ast.Expr | None, ev: EvalContext, name: str,
                      default: int | None) -> int | None:
    if expr is None:
        return default
    value = evaluate(expr, {}, ev)
    if isinstance(value, bool) or not isinstance(value, int):
        raise Neo4jError(ARGUMENT_ERROR,
                         f"Invalid input. '{values.display(value)}' is not a valid "
                         f"value. Must be a non-negative integer（{name}）")
    if value < 0:
        raise Neo4jError(ARGUMENT_ERROR,
                         f"Invalid input. '{value}' is not a valid value. Must be a "
                         f"non-negative integer（{name}）")
    return value


# ================================================================ 过程表扩展点


def procedure_names() -> list[str]:
    """本实现支持的过程名（供 `CALL` 报错信息与文档使用）。"""
    return ["db.labels", "db.relationshipTypes", "db.propertyKeys", "dbms.components"]


def now_millis() -> int:  # pragma: no cover - 小工具
    return int(time.time() * 1000)
