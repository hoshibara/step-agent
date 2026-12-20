"""表达式加载期静态校验（REQ-EXE-082；设计 §6.9）。

三项检查：
1. 引用字段 ⊆ reads（前缀匹配——reads 声明的写入区域含子树）；
2. 非 exists 运算引用的子路径必须被上游覆盖（reads 声明即蕴含，规则 2 由
   validator 保证上游来源）；
3. 来源 schema 中 optional 的子路径必须经 exists 守卫——免守卫的唯一
   依据是来源 schema 的保守必写判定（沿路径全链 required 且 type 为
   object）；SchemaSet 中查不到对应 schema 的引用路径一律要求守卫
   （判不出即拒绝，保守方向）。reads 声明只决定引用合法性（⊆ reads），
   不决定存在性。

守卫环境传播：``exists f and X`` 中 X 的求值前提是 f 存在（短路求值）；
``not exists f or X`` 同理。守卫匹配为精确路径匹配——``exists f`` 只确认
f 自身存在，不守卫其子路径。guaranteed 集合按保守交集语义计算
（sound but incomplete：判不出必写即要求守卫，方向为保守）。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TypeAlias

from stepagent import JsonValue
from stepagent.dsl.expr.ast import And, Compare, Exists, Expr, FieldRef, Not, Or, SizeOf
from stepagent.dsl.path import is_ancestor, parse_path

SchemaSet: TypeAlias = Mapping[str, tuple[JsonValue, ...]]


@dataclass(frozen=True)
class ExprError:
    """一条表达式静态校验错误（调用方归属规则 7/14 并补充节点 id）。"""

    message: str
    path: str | None = None


def check_expr(
    ast: Expr, reads: Sequence[str], schemas: SchemaSet
) -> tuple[ExprError, ...]:
    """校验表达式引用合法性；返回空元组 = 通过。

    schemas 键为 schema 挂载路径（上游写入路径），值为其挂载 schema 集的
    并集（挂载语义见设计规则 9）；引用路径无覆盖挂载点或任一来源判非
    必写即要求 exists 守卫（判不出即拒绝，保守方向）。
    """
    errors: list[ExprError] = []
    _check(ast, reads, schemas, frozenset(), errors)
    return tuple(errors)


def _covered_by_reads(path: str, reads: Sequence[str]) -> bool:
    return any(is_ancestor(read, path) for read in reads)


def _guarded(path: str, guarded: frozenset[str]) -> bool:
    seg = parse_path(path)
    return any(parse_path(g) == seg for g in guarded)


def _relative(path: str, ancestor: str) -> tuple[str, ...]:
    seg_path = parse_path(path)
    seg_anc = parse_path(ancestor)
    return tuple(seg_path[len(seg_anc) :])


def _must_write(schema: JsonValue, rel: tuple[str, ...]) -> bool:
    """保守判定：rel 路径在 schema 的所有合法形态下必写才 True。"""
    if not rel:
        return True
    if not isinstance(schema, dict):
        return False
    if "$ref" in schema:
        return False
    type_decl = schema.get("type")
    if type_decl != "object" and type_decl != ["object"]:
        return False
    seg, rest = rel[0], rel[1:]
    result = False
    props = schema.get("properties")
    required = schema.get("required")
    if isinstance(props, dict) and isinstance(required, list) and seg in required:
        if not rest:
            result = True
        elif seg in props and _must_write(props[seg], rest):
            result = True
    for key in ("anyOf", "oneOf"):
        branches = schema.get(key)
        if isinstance(branches, list) and branches:
            if all(_must_write(branch, rel) for branch in branches):
                result = True
    subs = schema.get("allOf")
    if isinstance(subs, list) and subs:
        if any(_must_write(sub, rel) for sub in subs):
            result = True
    return result


def _is_optional(path: str, schemas: SchemaSet) -> bool:
    """保守 optional 判定：免守卫唯一依据是来源 schema 的保守必写判定。

    SchemaSet 键为 schema 挂载路径（上游写入路径），值为其挂载 schema 集。
    引用路径无覆盖挂载点（含 SchemaSet 为空）或任一来源判非必写即视为
    optional——判不出即拒绝，保守方向（REQ-EXE-082）。reads 声明只决定
    引用合法性（⊆ reads），不决定存在性。
    """
    mounts = [key for key in schemas if is_ancestor(key, path)]
    if not mounts:
        return True
    for mount in mounts:
        for schema in schemas[mount]:
            if not _must_write(schema, _relative(path, mount)):
                return True
    return False


def _check_ref(
    path: str,
    reads: Sequence[str],
    schemas: SchemaSet,
    guarded: frozenset[str],
    errors: list[ExprError],
) -> None:
    if not _covered_by_reads(path, reads):
        errors.append(
            ExprError(f"引用字段 {path} 未在 reads 中声明（含子路径）", path=path)
        )
        return
    if _guarded(path, guarded):
        return
    if _is_optional(path, schemas):
        errors.append(
            ExprError(f"引用字段 {path} 为 optional 子路径，必须经 exists 守卫", path=path)
        )


def _operand_paths(ast: Compare) -> frozenset[str]:
    paths: set[str] = set()
    for operand in (ast.left, ast.right):
        if isinstance(operand, (FieldRef, SizeOf)):
            paths.add(operand.path)
    return frozenset(paths)


def _check(
    expr: Expr,
    reads: Sequence[str],
    schemas: SchemaSet,
    guarded: frozenset[str],
    errors: list[ExprError],
) -> tuple[frozenset[str], frozenset[str]]:
    """递归校验并返回 (求值为真时确认存在, 求值为假时确认存在) 的路径集合。"""
    if isinstance(expr, Exists):
        if not _covered_by_reads(expr.path, reads):
            errors.append(
                ExprError(f"引用字段 {expr.path} 未在 reads 中声明（含子路径）", path=expr.path)
            )
        return frozenset({expr.path}), frozenset()
    if isinstance(expr, Compare):
        for operand in (expr.left, expr.right):
            if isinstance(operand, (FieldRef, SizeOf)):
                _check_ref(operand.path, reads, schemas, guarded, errors)
        paths = _operand_paths(expr)
        return paths, paths
    if isinstance(expr, And):
        gt_l, gf_l = _check(expr.left, reads, schemas, guarded, errors)
        gt_r, gf_r = _check(expr.right, reads, schemas, guarded | gt_l, errors)
        return gt_l | gt_r, gf_l & (gt_l | gf_r)
    if isinstance(expr, Or):
        gt_l, gf_l = _check(expr.left, reads, schemas, guarded, errors)
        gt_r, gf_r = _check(expr.right, reads, schemas, guarded | gf_l, errors)
        return gt_l & (gf_l | gt_r), gf_l | gf_r
    if isinstance(expr, Not):
        gt, gf = _check(expr.operand, reads, schemas, guarded, errors)
        return gf, gt
    raise AssertionError(f"未知 AST 节点: {expr!r}")
