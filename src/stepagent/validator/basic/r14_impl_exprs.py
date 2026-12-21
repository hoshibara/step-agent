"""规则 14：impl 表达式引用 ⊆ 声明（REQ-VAL-019；设计 §12 规则 14）。

所有 impl 表达式引用的黑板字段 ⊆ 该节点 reads（API params、SCRIPT
args、IO_EGRESS target 与 template 变量、JUDGE prompt 变量、assignee）；
IO_INGRESS mapping 右值 ⊆ writes、API response_mapping 右值 ⊆ writes
（右值黑板域检查；左值属外部消息域不查黑板引用）；IO_INGRESS 的
dedup_key 表达式属外部消息域，不检。右值含 ``://`` 前缀的视为外部引用
不检（role:// 等），其余一律按黑板路径要求前缀匹配声明（含子树）。

模板/prompt 变量经 mustache 子集提取 + 表达式静态校验（与规则 8 共享
守卫语义）；内容不可得、语法超子集恒硬（保守方向，规范 §5.2）。
task_schema / question_schema 组装引用（设计规则 14 明列）：引用 schema
内容中的 mustache 变量（材料/问题界面的组装声明）经同一管道校验
⊆ reads——引擎只交付 reads 快照，越界组装引用运行期取不到数据；
纯 JSON Schema（无 ``{{...}}``）零引用零检查；内容不可得跳过（组装
越界仅材料渲染缺数据的软失效，非不可达缝隙，不取恒硬）。
decision_schema 为人回填的输出结构（非组装输入），不检。impl 必填
字段按第 6 节字段表校验已由 dsl 结构装载承担（validate 前置条件）。

IO_INGRESS mapping 左值与 input_schema 的一致性（设计 §6.2 运行期
承诺封闭）：左值每段必须 ∈ 父层 required（properties 可导航）——否则
optional 字段合法缺失时执行器投影必失败，而 IO_INGRESS 豁免 on_failure，
缺口会外溢为实例失败终态（违反 §6.2"不存在执行失败"）。多形态
（anyOf/allOf）取全部分支必满足的保守判定（同 §6.9 保守 optional 方
向）。内容不可得时跳过：Guard 对未注册 schema 拒收（``schema_unknown``），
事件到不了执行器，缝隙不可达；validator 与 Guard 的内容注册同源于宿主，
可得性对齐（两侧不同源属装配错误，超出框架契约）。
"""

from __future__ import annotations

import json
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
    WaitImpl,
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


def _branches(schema: JsonValue) -> tuple[JsonValue, ...]:
    """schema 合法形态展开：anyOf/allOf 全分支（保守：每分支独立满足），
    其余组合键不解析（判不出即拒绝），无组合键视为单形态。"""
    if isinstance(schema, dict):
        for key in ("anyOf", "allOf"):
            sub = schema.get(key)
            if isinstance(sub, list) and sub:
                return tuple(sub)
    return (schema,)


def _required_child(schema: JsonValue, key: str) -> JsonValue | None:
    """key ∈ schema.required 且 properties 可导航时返回子 schema，否则 None。"""
    if not isinstance(schema, dict):
        return None
    props = schema.get("properties")
    if not isinstance(props, dict) or key not in props:
        return None
    required = schema.get("required")
    if not isinstance(required, list) or key not in required:
        return None
    return props[key]


def _mapping_left_violation(schema: JsonValue, msg_path: str) -> str | None:
    """mapping 左值逐段下钻 input_schema：每段 ∈ 父层 required。"""
    try:
        segments = parse_path(msg_path)
    except ValueError as exc:
        return f"非法消息路径 {msg_path!r}: {exc}"
    current = _branches(schema)
    for seg in segments:
        nxt: list[JsonValue] = []
        for branch in current:
            child = _required_child(branch, seg)
            if child is None:
                return (
                    f"消息路径段 {seg!r} 不在 input_schema required 中（或父层"
                    "不可导航）——运行期合法载荷可缺失该字段，投影必失败"
                )
            nxt.extend(_branches(child))
        current = tuple(nxt)
    return None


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


def _schema_assembly_violations(
    uri: str,
    kind: str,
    reads: tuple[str, ...],
    schema_set: Mapping[str, tuple[JsonValue, ...]],
) -> tuple[str, ...]:
    """task_schema/question_schema 组装引用检查（设计规则 14 明列）：
    schema 内容（JSON 序列化全文）中的 mustache 变量经同一守卫管道校验
    ⊆ reads。内容不可得跳过（软失效分级，见模块 docstring）；语法超
    子集恒硬（与模板/prompt 同向）。"""
    content = content_source().schemas.get(ref_name(uri))
    if content is None:
        return ()
    try:
        variables = extract_vars(json.dumps(content, ensure_ascii=False))
    except ValueError as exc:
        return (f"{kind} 组装语法错误: {exc}",)
    violations: list[str] = []
    for var in variables:
        for err in check_expr(guard_expr(var), reads, schema_set):
            violations.append(err.message)
    return tuple(violations)


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 14 检查：impl 表达式引用 ⊆ 声明。"""
    errors: list[ValidationError] = []
    has_content_refs = any(
        isinstance(node.impl, (EgressImpl, JudgeModelImpl, JudgeHumanImpl, WaitImpl))
        for node in flow.nodes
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
            input_schema = content_source().schemas.get(ref_name(impl.input_schema))
            if input_schema is not None:
                for left in impl.mapping:
                    violation = _mapping_left_violation(input_schema, left)
                    if violation is not None:
                        errors.append(
                            ValidationError(
                                rule=14,
                                message=f"impl.mapping 左值违规: {violation}",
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
            for violation in _schema_assembly_violations(
                impl.task_schema, "task_schema", node.reads, schema_set
            ):
                errors.append(
                    ValidationError(
                        rule=14,
                        message=f"impl.task_schema 组装引用违规: {violation}",
                        node_id=node.id,
                    )
                )
        elif isinstance(impl, WaitImpl):
            for violation in _schema_assembly_violations(
                impl.question_schema, "question_schema", node.reads, schema_set
            ):
                errors.append(
                    ValidationError(
                        rule=14,
                        message=f"impl.question_schema 组装引用违规: {violation}",
                        node_id=node.id,
                    )
                )
    return tuple(errors)


register_rule(check)
