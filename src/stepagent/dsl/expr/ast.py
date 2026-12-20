"""受限表达式 AST（REQ-EXE-081；设计 §6.9）。

受限子集：字段取值（点分路径）、比较（==/!=/</<=/>/>=）、``.size``
（数组长度/字符串长度/对象键数）、``exists``、and/or/not。
禁止函数调用与任意代码；全部节点为 frozen 不可变。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, TypeAlias

from stepagent import JsonValue

CompareOp = Literal["==", "!=", "<", "<=", ">", ">="]


@dataclass(frozen=True)
class Const:
    """标量字面量（None/bool/int/float/str）。"""

    value: JsonValue


@dataclass(frozen=True)
class FieldRef:
    """字段取值——path 为原始路径文本（含 ``\\.`` 转义）。"""

    path: str


@dataclass(frozen=True)
class SizeOf:
    """``path.size``——数组长度 / 字符串长度 / 对象键数。"""

    path: str


@dataclass(frozen=True)
class Exists:
    """``exists path``——可选子字段存在性判定。"""

    path: str


Operand: TypeAlias = FieldRef | SizeOf | Const


@dataclass(frozen=True)
class Compare:
    """比较运算——操作数为字段取值、.size 或字面量。"""

    op: CompareOp
    left: Operand
    right: Operand


@dataclass(frozen=True)
class And:
    """逻辑与（短路求值——右侧可被左侧 exists 守卫）。"""

    left: Expr
    right: Expr


@dataclass(frozen=True)
class Or:
    """逻辑或（短路求值）。"""

    left: Expr
    right: Expr


@dataclass(frozen=True)
class Not:
    """逻辑非。"""

    operand: Expr


Expr: TypeAlias = Exists | Compare | And | Or | Not
ExprAst: TypeAlias = Expr
