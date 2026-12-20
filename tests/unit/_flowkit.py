"""validator 测试的 Flow 构造辅助（tests 内部使用，非测试模块）。

最小八类型节点工厂 + 装载聚合——用例只声明与被测规则相关的差异，其余
字段由工厂补全为合法缺省；全部经 ``load`` 装载（validate 的前置条件是
结构装载成功）。工厂缺省控制引用指向 egress_error / egress_timeout，
用例自行保证图中存在对应节点（或显式覆盖）。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from stepagent import JsonValue
from stepagent.dsl.flow import Flow
from stepagent.dsl.loader import load
from stepagent.validator.api import ValidationError, validate

NodeJson = dict[str, JsonValue]


def build_flow(nodes: Sequence[NodeJson], meta: Mapping[str, JsonValue] | None = None) -> Flow:
    """装载节点列表为 Flow；结构非法直接断言失败（测试图必须可装载）。"""
    doc: dict[str, JsonValue] = {"nodes": list(nodes)}
    if meta is not None:
        doc["meta"] = dict(meta)
    result = load(doc)
    assert result.flow is not None, f"测试图装载失败: {[str(e) for e in result.errors]}"
    return result.flow


def errors_of(nodes: Sequence[NodeJson], meta: Mapping[str, JsonValue] | None = None) -> (
    tuple[ValidationError, ...]
):
    """装载 + 全量校验，返回硬错误元组。"""
    return validate(build_flow(nodes, meta))


def rule_errors(errors: Sequence[ValidationError], rule: int) -> tuple[ValidationError, ...]:
    """过滤指定规则的错误——用例只断言被测规则，不受其他规则影响。"""
    return tuple(e for e in errors if e.rule == rule)


def ingress(
    node_id: str = "ingress", writes: Sequence[str] = ("request",)
) -> NodeJson:
    return {
        "id": node_id,
        "type": "IO_INGRESS",
        "title": "触发",
        "writes": list(writes),
        "impl": {
            "channel": "channel://wecom",
            "input_schema": "schema://incoming-msg",
            "mapping": {"msg.body": "request.text"},
        },
    }


def egress(
    node_id: str = "egress",
    reads: Sequence[str] = ("request",),
    on_failure: str | None = None,
    target: str = "request.sender",
) -> NodeJson:
    node: NodeJson = {
        "id": node_id,
        "type": "IO_EGRESS",
        "title": "终点",
        "reads": list(reads),
        "timeout": 10,
        "impl": {
            "channel": "channel://wecom",
            "template": "template://reply.md",
            "target": target,
        },
    }
    if on_failure is not None:
        node["on_failure"] = on_failure
    return node


def wait(
    node_id: str,
    reads: Sequence[str],
    writes: Sequence[str],
    on_failure: str | None = "egress_error",
    on_timeout: str | None = "egress_timeout",
    sla_seconds: int = 86400,
) -> NodeJson:
    node: NodeJson = {
        "id": node_id,
        "type": "IO_WAIT",
        "title": "追问",
        "reads": list(reads),
        "writes": list(writes),
        "impl": {
            "channel": "channel://wecom",
            "question_schema": "schema://clarify-question",
            "reply_schema": "schema://clarify-reply",
            "sla_seconds": sla_seconds,
            "on_timeout": on_timeout or "egress_timeout",
        },
    }
    if on_failure is not None:
        node["on_failure"] = on_failure
    return node


def api_get(
    node_id: str,
    reads: Sequence[str],
    writes: Sequence[str],
    on_failure: str = "egress_error",
    params: Mapping[str, str] | None = None,
    response_mapping: Mapping[str, str] | None = None,
) -> NodeJson:
    return {
        "id": node_id,
        "type": "API",
        "title": "取数",
        "reads": list(reads),
        "writes": list(writes),
        "timeout": 5,
        "idempotent": True,
        "on_failure": on_failure,
        "impl": {
            "endpoint": "api://ticket/search-dup",
            "method": "GET",
            "params": dict(params) if params is not None else {"key": "request.text"},
            "response_schema": "schema://dup-search-resp",
            "response_mapping": dict(response_mapping)
            if response_mapping is not None
            else {"items": writes[0] if writes else "duplicates"},
        },
    }


def api_write(
    node_id: str,
    reads: Sequence[str],
    writes: Sequence[str],
    on_failure: str = "egress_error",
    method: str = "POST",
    idempotency_key: str | None = "request.text",
    idempotent: bool | None = False,
) -> NodeJson:
    impl: dict[str, JsonValue] = {
        "endpoint": "api://ticket/create",
        "method": method,
        "response_schema": "schema://create-resp",
        "response_mapping": {"id": writes[0] if writes else "created_id"},
    }
    if idempotency_key is not None:
        impl["idempotency_key"] = idempotency_key
    node: NodeJson = {
        "id": node_id,
        "type": "API",
        "title": "动作",
        "reads": list(reads),
        "writes": list(writes),
        "timeout": 5,
        "on_failure": on_failure,
        "impl": impl,
    }
    if idempotent is not None:
        node["idempotent"] = idempotent
    return node


def script(
    node_id: str,
    reads: Sequence[str],
    writes: Sequence[str],
    on_failure: str | None = "egress_error",
    args: Mapping[str, str] | None = None,
) -> NodeJson:
    node: NodeJson = {
        "id": node_id,
        "type": "SCRIPT",
        "title": "计算",
        "reads": list(reads),
        "writes": list(writes),
        "timeout": 30,
        "idempotent": True,
        "impl": {
            "runtime": "python",
            "entry": "scripts/validate.py",
            "args": dict(args) if args is not None else {"text": "request.text"},
        },
    }
    if on_failure is not None:
        node["on_failure"] = on_failure
    return node


def template(
    node_id: str,
    reads: Sequence[str],
    writes: Sequence[str],
    on_failure: str = "egress",
    strict: bool = True,
) -> NodeJson:
    return {
        "id": node_id,
        "type": "TEMPLATE",
        "title": "渲染",
        "reads": list(reads),
        "writes": list(writes),
        "timeout": 1,
        "idempotent": True,
        "on_failure": on_failure,
        "impl": {
            "template": "template://ticket.md",
            "engine": "mustache",
            "strict": strict,
        },
    }


def judge_model(
    node_id: str,
    reads: Sequence[str],
    writes: Sequence[str],
    on_failure: str | None = "egress_error",
    retry: int | None = None,
    output_schema: str = "schema://verdict",
) -> NodeJson:
    node: NodeJson = {
        "id": node_id,
        "type": "JUDGE",
        "title": "判断",
        "reads": list(reads),
        "writes": list(writes),
        "timeout": 30,
        "idempotent": True,
        "impl": {
            "backend": "model",
            "prompt": "prompt://judge-root-cause",
            "model": "model://default",
            "output_schema": output_schema,
            "temperature": 0,
            "max_tokens": 800,
        },
    }
    if on_failure is not None:
        node["on_failure"] = on_failure
    if retry is not None:
        node["retry"] = retry
    return node


def judge_human(
    node_id: str,
    reads: Sequence[str],
    writes: Sequence[str],
    on_failure: str | None = "egress_error",
    on_timeout: str | None = "egress_timeout",
    sla_seconds: int | None = 3600,
) -> NodeJson:
    impl: dict[str, JsonValue] = {
        "backend": "human",
        "assignee": "role://support-lead",
        "task_schema": "schema://review-task",
        "decision_schema": "schema://verdict",
        "on_timeout": on_timeout or "egress_timeout",
    }
    if sla_seconds is not None:
        impl["sla_seconds"] = sla_seconds
    node: NodeJson = {
        "id": node_id,
        "type": "JUDGE",
        "title": "复核",
        "reads": list(reads),
        "writes": list(writes),
        "idempotent": True,
        "impl": impl,
    }
    if on_failure is not None:
        node["on_failure"] = on_failure
    return node


def router(
    node_id: str,
    reads: Sequence[str],
    branches: Sequence[Mapping[str, str]],
    default_to: str,
) -> NodeJson:
    return {
        "id": node_id,
        "type": "ROUTER",
        "title": "分支",
        "reads": list(reads),
        "branches": [dict(b) for b in branches],
        "default_to": default_to,
    }
