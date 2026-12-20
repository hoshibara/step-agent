"""mustache 子集模板变量提取（规则 8/14 共用；REQ-VAL-014）。

受限子集：``{{name}}`` 变量、``{{#name}}...{{/name}}`` 正向 section、
``{{^name}}...{{/name}}`` 反向 section、``{{!...}}`` 注释；变量名为点分
路径（``\\.`` 转义同字段路径规范，设计 §3.1）。

守卫语义与表达式 exists 一致（精确路径匹配）：正向 section 确认该路径
存在，精确守卫同路径引用（不守卫其子路径的 optional 性——祖先存在不
代表子字段必写）；反向 section 不守卫（该路径不存在才渲染）。三花括
号、partial、隐式迭代器超出子集——保守拒绝（判不出即拒绝，规范 §5.2）。
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from stepagent.dsl.expr.ast import And, Compare, Const, Exists, Expr, FieldRef
from stepagent.dsl.path import parse_path

_TAG = re.compile(r"\{\{(.+?)\}\}", re.DOTALL)


@dataclass(frozen=True)
class TemplateVar:
    """一条模板字段引用：路径 + 所处正向 section 路径栈（外→内）。

    existence_only 为真表示该引用是 section 名本身（正向或反向）——
    检查语义与 exists 相同（⊆ reads，不做 optional 守卫判定）。
    """

    path: str
    guards: tuple[str, ...] = ()
    existence_only: bool = False


def _check_name(name: str) -> None:
    if not name:
        raise ValueError("模板变量名为空")
    try:
        parse_path(name)
    except ValueError as exc:
        raise ValueError(f"模板变量名 {name!r} 非法: {exc}") from exc


def extract_vars(text: str) -> tuple[TemplateVar, ...]:
    """提取模板变量引用（含正向 section 守卫栈）。

    语法错误（超出受限子集、section 未闭合/不匹配）抛 ``ValueError``，
    由调用方归属规则 8/14 通道。
    """
    stack: list[tuple[str, bool]] = []
    variables: list[TemplateVar] = []
    for match in _TAG.finditer(text):
        tag = match.group(1).strip()
        if tag.startswith("!"):
            continue
        if tag.startswith("#"):
            name = tag[1:].strip()
            _check_name(name)
            stack.append((name, True))
            variables.append(TemplateVar(path=name, existence_only=True))
            continue
        if tag.startswith("^"):
            name = tag[1:].strip()
            _check_name(name)
            stack.append((name, False))
            variables.append(TemplateVar(path=name, existence_only=True))
            continue
        if tag.startswith("/"):
            name = tag[1:].strip()
            if not stack or stack[-1][0] != name:
                raise ValueError(f"section 闭合不匹配: {name!r}")
            stack.pop()
            continue
        if tag.startswith("{") or tag.startswith(">") or tag == "." or not tag:
            raise ValueError(f"模板语法超出受限子集: {tag!r}")
        _check_name(tag)
        guards = tuple(name for name, positive in stack if positive)
        variables.append(TemplateVar(path=tag, guards=guards))
    if stack:
        raise ValueError(f"section 未闭合: {stack[-1][0]!r}")
    return tuple(variables)


def guard_expr(var: TemplateVar) -> Expr:
    """构造等价校验表达式：section 名 → exists；变量 → 守卫链 + 比较引用。

    供规则 8/14 复用——模板/prompt 变量与表达式静态校验共享同一守卫
    语义（精确路径匹配，REQ-EXE-082 同源判据）。
    """
    if var.existence_only:
        return Exists(var.path)
    expr: Expr = Compare("==", FieldRef(var.path), Const(None))
    for guard in var.guards:
        expr = And(Exists(guard), expr)
    return expr
