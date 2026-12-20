"""规则 14：impl 表达式引用 ⊆ 声明（REQ-VAL-019；设计 §12 规则 14）。

所有 impl 表达式引用的黑板字段 ⊆ 该节点 reads（API params、SCRIPT
args、IO_EGRESS target 与 template 变量、JUDGE prompt 变量、assignee）；
IO_INGRESS mapping 右值 ⊆ writes、API response_mapping 右值 ⊆ writes
（左值属外部消息/响应域，不检）；IO_INGRESS 的 dedup_key 表达式属外部
消息域，不检。右值含 ``://`` 前缀的视为外部引用不检（role:// 等），
其余一律按黑板路径要求前缀匹配声明（含子树）。

模板/prompt 变量经 mustache 子集提取 + 表达式静态校验（与规则 8 共享
守卫语义）；内容不可得、语法超子集恒硬（保守方向，规范 §5.2）。
task_schema / question_schema 的组装引用无静态语法（组装动作属执行器
实现期），不在本规则范围。impl 必填字段按第 6 节字段表校验已由 dsl
结构装载承担（validate 前置条件）。
"""

from __future__ import annotations

from collections.abc import Mapping

from stepagent import JsonValue
from stepagent.dsl.expr.check import check_expr
from stepagent.dsl.flow import (
    ApiImpl,
    EgressImpl,
    Flow,
    IngressImpl,
    JudgeHumanImpl,
    JudgeModelImpl,
    ScriptImpl,
)
from stepagent.dsl.path import is_ancestor, parse_path
from stepagent.validator.api import ValidationError, register_rule
from stepagent.validator.content import build_schema_set, content_source, ref_name
from stepagent.validator.template_vars import extract_vars, guard_expr


def _path_violation(value: str, declared: tuple[str, ...], kind: str) -> str | None:
    """黑板路径检查：非法路径或未在声明集合（前缀含子树）→ 违规消息。"""
    try:
        parse_path(value)
    except ValueError as exc:
        return f"非法黑板路径 {value!r}: {exc}"
    if not any(is_ancestor(item, value) for item in declared):
        return f"引用 {value!r} 未在节点 {kind} 中声明（含子路径）"
    return None


def _uri(value: str) -> bool:
    return "://" in value


def _content_violations(
    uri: str,
    kind: str,
    reads: tuple[str, ...],
    schema_set: Mapping[str, tuple[JsonValue, ...]],
) -> tuple[str, ...]:
    """模板/prompt 内容级检查：内容可得性、语法、变量 ⊆ reads。"""
    source = content_source()
    if kind == "template":
        content = source.templates.get(ref_name(uri))
    else:
        content = source.prompts.get(ref_name(uri))
    if content is None:
        return (f"{kind} 内容不可得: {uri!r}（无法静态校验变量 ⊆ reads）",)
    try:
        variables = extract_vars(content)
    except ValueError as exc:
        return (f"{kind} 语法错误: {exc}",)
    violations: list[str] = []
    for var in variables:
        for err in check_expr(guard_expr(var), reads, schema_set):
            violations.append(err.message)
    return tuple(violations)


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 14 检查：impl 表达式引用 ⊆ 声明。"""
    errors: list[ValidationError] = []
    has_content_refs = any(
        isinstance(node.impl, (EgressImpl, JudgeModelImpl)) for node in flow.nodes
    )
    schema_set: Mapping[str, tuple[JsonValue, ...]] = (
        build_schema_set(flow) if has_content_refs else {}
    )
    for node in flow.nodes:
        impl = node.impl
        if isinstance(impl, IngressImpl):
            for right in impl.mapping.values():
                violation = _path_violation(right, node.writes, "writes")
                if violation is not None:
                    errors.append(
                        ValidationError(
                            rule=14,
                            message=f"impl.mapping 右值违规: {violation}",
                            node_id=node.id,
                        )
                    )
        elif isinstance(impl, ApiImpl):
            for value in impl.params.values():
                violation = _path_violation(value, node.reads, "reads")
                if violation is not None and not _uri(value):
                    errors.append(
                        ValidationError(
                            rule=14,
                            message=f"impl.params 右值违规: {violation}",
                            node_id=node.id,
                        )
                    )
            for right in impl.response_mapping.values():
                violation = _path_violation(right, node.writes, "writes")
                if violation is not None:
                    errors.append(
                        ValidationError(
                            rule=14,
                            message=f"impl.response_mapping 右值违规: {violation}",
                            node_id=node.id,
                        )
                    )
        elif isinstance(impl, ScriptImpl):
            for value in impl.args.values():
                violation = _path_violation(value, node.reads, "reads")
                if violation is not None and not _uri(value):
                    errors.append(
                        ValidationError(
                            rule=14,
                            message=f"impl.args 右值违规: {violation}",
                            node_id=node.id,
                        )
                    )
        elif isinstance(impl, EgressImpl):
            if not _uri(impl.target):
                violation = _path_violation(impl.target, node.reads, "reads")
                if violation is not None:
                    errors.append(
                        ValidationError(
                            rule=14,
                            message=f"impl.target 违规: {violation}",
                            node_id=node.id,
                        )
                    )
            for violation in _content_violations(
                impl.template, "template", node.reads, schema_set
            ):
                errors.append(
                    ValidationError(
                        rule=14,
                        message=f"impl.template 变量违规: {violation}",
                        node_id=node.id,
                    )
                )
        elif isinstance(impl, JudgeModelImpl):
            for violation in _content_violations(
                impl.prompt, "prompt", node.reads, schema_set
            ):
                errors.append(
                    ValidationError(
                        rule=14,
                        message=f"impl.prompt 变量违规: {violation}",
                        node_id=node.id,
                    )
                )
        elif isinstance(impl, JudgeHumanImpl):
            if not _uri(impl.assignee):
                violation = _path_violation(impl.assignee, node.reads, "reads")
                if violation is not None:
                    errors.append(
                        ValidationError(
                            rule=14,
                            message=f"impl.assignee 违规: {violation}",
                            node_id=node.id,
                        )
                    )
    return tuple(errors)


register_rule(check)
