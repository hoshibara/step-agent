"""规则 8：TEMPLATE 模板变量与 optional 守卫（REQ-VAL-014；设计 §12 规则 8）。

模板变量 ⊆ reads（前缀匹配）；引用来源 schema 中 optional 的子字段
必须处于正向 section 守卫内。强度随 impl.strict 分级：strict（缺省）
→ 硬校验拒绝；非 strict → lint 警告（缺失变量渲染为空字符串）。模板
内容不可得与语法超出受限子集恒硬——无法静态校验即拒绝（保守方向，
规范 §5.2）。变量检查复用 dsl 表达式静态校验：每条变量构造
``exists g1 and ... and (path == null)`` 等价表达式，守卫语义与
exists 精确匹配一致（祖先 section 不守卫子路径 optional 性）。
"""

from __future__ import annotations

from stepagent.dsl.expr.ast import And, Compare, Const, Exists, Expr, FieldRef
from stepagent.dsl.expr.check import check_expr
from stepagent.dsl.flow import Flow, Node, TemplateImpl
from stepagent.validator.api import (
    LintWarning,
    ValidationError,
    register_lint,
    register_rule,
)
from stepagent.validator.content import build_schema_set, content_source, ref_name
from stepagent.validator.template_vars import TemplateVar, extract_vars


def _guard_expr(var: TemplateVar) -> Expr:
    """构造等价校验表达式：section 名 → exists；变量 → 守卫链 + 比较引用。"""
    if var.existence_only:
        return Exists(var.path)
    expr: Expr = Compare("==", FieldRef(var.path), Const(None))
    for guard in var.guards:
        expr = And(Exists(guard), expr)
    return expr


def _audit(flow: Flow, node: Node, impl: TemplateImpl) -> tuple[list[str], list[str]]:
    """审计单个 TEMPLATE 节点，返回 (恒硬违规, 按 strict 分级违规)。"""
    text = content_source().templates.get(ref_name(impl.template))
    if text is None:
        return ([f"模板内容不可得: {impl.template!r}（无法静态校验变量 ⊆ reads）"], [])
    try:
        variables = extract_vars(text)
    except ValueError as exc:
        return ([f"模板语法错误: {exc}"], [])
    schema_set = build_schema_set(flow)
    graded: list[str] = []
    for var in variables:
        for err in check_expr(_guard_expr(var), node.reads, schema_set):
            graded.append(err.message)
    return ([], graded)


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 8 硬通道：内容/语法恒硬 + strict 分级违规。"""
    errors: list[ValidationError] = []
    for node in flow.nodes:
        impl = node.impl
        if node.type != "TEMPLATE" or not isinstance(impl, TemplateImpl):
            continue
        hard, graded = _audit(flow, node, impl)
        for message in hard:
            errors.append(ValidationError(rule=8, message=message, node_id=node.id))
        if impl.strict:
            for message in graded:
                errors.append(
                    ValidationError(
                        rule=8,
                        message=f"strict 模板变量校验失败: {message}",
                        node_id=node.id,
                    )
                )
    return tuple(errors)


def lint_check(flow: Flow) -> tuple[LintWarning, ...]:
    """规则 8 软通道：非 strict 模板的变量缺失/optional 无守卫警告。"""
    warnings: list[LintWarning] = []
    for node in flow.nodes:
        impl = node.impl
        if node.type != "TEMPLATE" or not isinstance(impl, TemplateImpl):
            continue
        if impl.strict:
            continue
        _, graded = _audit(flow, node, impl)
        for message in graded:
            warnings.append(
                LintWarning(
                    rule=8,
                    message=f"非 strict 模板变量校验失败: {message}（缺失变量渲染为空字符串）",
                    node_id=node.id,
                )
            )
    return tuple(warnings)


register_rule(check)
register_lint(lint_check)
