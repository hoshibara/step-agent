"""表达式运行期求值（REQ-EXE-081；设计 §6.9）。

无状态纯函数；只接受已过 ``check_expr`` 的 AST——运行期不存在分支失败。
防御行为：违反前置条件（引用路径缺失、``.size`` 作用于非集合）抛
``ExprEvalError``——它是编程错误信号（check 与 schema 一致性缺陷），
不是业务失败通道（业务失败只走 on_failure）。

求值语义：
- ``exists``：路径全部段存在即真（已写入 null 也算存在——键存在即事实）；
- 有序比较（< <= > >=）仅对数值（bool 不参与）成立，类型不匹配取 False；
- 相等（== !=）为 JSON 值深比较，bool 与数值互不相等（true ≠ 1），
  int 与 float 数值互通（1 == 1.0）；
- and/or 短路求值（守卫语义的运行期对应物）。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TypeAlias, TypeGuard

from stepagent import JsonValue
from stepagent.dsl.expr.ast import (
    And,
    Compare,
    Const,
    Exists,
    Expr,
    FieldRef,
    Not,
    Operand,
    Or,
    SizeOf,
)
from stepagent.dsl.path import parse_path

Snapshot: TypeAlias = Mapping[str, JsonValue]


class ExprEvalError(Exception):
    """求值前置条件被违反——编程错误信号，非业务失败通道。"""


class _Missing:
    """路径未写入哨兵（区别于已写入的 null 值）。"""

    def __repr__(self) -> str:
        return "<missing>"


_MISSING = _Missing()


def _lookup(snapshot: Snapshot, path: str) -> JsonValue | _Missing:
    segments = parse_path(path)
    first = segments[0]
    if first not in snapshot:
        return _MISSING
    current: JsonValue = snapshot[first]
    for seg in segments[1:]:
        if not isinstance(current, dict) or seg not in current:
            return _MISSING
        current = current[seg]
    return current


def _is_number(value: JsonValue) -> TypeGuard[int | float]:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _json_equal(a: JsonValue, b: JsonValue) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    if isinstance(a, str) and isinstance(b, str):
        return a == b
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_json_equal(x, y) for x, y in zip(a, b, strict=False))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_json_equal(a[k], b[k]) for k in a)
    return False


def _eval_operand(operand: Operand, snapshot: Snapshot) -> JsonValue:
    if isinstance(operand, Const):
        return operand.value
    if isinstance(operand, FieldRef):
        found = _lookup(snapshot, operand.path)
        if isinstance(found, _Missing):
            raise ExprEvalError(
                f"字段 {operand.path} 未写入——AST 未过 check 或快照不满足就绪语义"
            )
        return found
    if isinstance(operand, SizeOf):
        found = _lookup(snapshot, operand.path)
        if isinstance(found, _Missing):
            raise ExprEvalError(
                f"字段 {operand.path} 未写入——AST 未过 check 或快照不满足就绪语义"
            )
        if isinstance(found, list | str | dict):
            return len(found)
        raise ExprEvalError(f"字段 {operand.path} 非 array/string/object，无法求 .size")
    raise ExprEvalError(f"未知操作数节点: {operand!r}")


def _compare(expr: Compare, snapshot: Snapshot) -> bool:
    left = _eval_operand(expr.left, snapshot)
    right = _eval_operand(expr.right, snapshot)
    if expr.op == "==":
        return _json_equal(left, right)
    if expr.op == "!=":
        return not _json_equal(left, right)
    if not (_is_number(left) and _is_number(right)):
        return False
    if expr.op == "<":
        return left < right
    if expr.op == "<=":
        return left <= right
    if expr.op == ">":
        return left > right
    if expr.op == ">=":
        return left >= right
    raise ExprEvalError(f"未知比较运算符: {expr.op}")


def _eval_bool(expr: Expr, snapshot: Snapshot) -> bool:
    if isinstance(expr, Exists):
        return not isinstance(_lookup(snapshot, expr.path), _Missing)
    if isinstance(expr, Compare):
        return _compare(expr, snapshot)
    if isinstance(expr, And):
        return _eval_bool(expr.left, snapshot) and _eval_bool(expr.right, snapshot)
    if isinstance(expr, Or):
        return _eval_bool(expr.left, snapshot) or _eval_bool(expr.right, snapshot)
    if isinstance(expr, Not):
        return not _eval_bool(expr.operand, snapshot)
    raise ExprEvalError(f"未知 AST 节点: {expr!r}")


def eval_expr(ast: Expr, snapshot: Snapshot) -> JsonValue:
    """求值已过 check 的表达式；结果恒为 bool（签名按接口契约标 JsonValue）。"""
    return _eval_bool(ast, snapshot)
