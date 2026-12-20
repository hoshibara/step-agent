"""测试用 Flow/Node 构造器（M2b 场景集自建最小流程）。

直接构造 frozen dataclass（不经 dsl 装载），impl 字段按设计 §6.2–6.9
的最小合法形态；canonical_json 采用节点 id 清单的规范化序列化——
内容寻址版本只需确定性，不需与 dsl 装载产物逐字节一致。
"""

from __future__ import annotations

import json
from collections.abc import Mapping

from stepagent import JsonValue
from stepagent.dsl.flow import (
    ApiImpl,
    Branch,
    EgressImpl,
    Flow,
    Impl,
    IngressImpl,
    JudgeHumanImpl,
    JudgeModelImpl,
    Node,
    NodeType,
    TemplateImpl,
    WaitImpl,
)
from stepagent.dsl.policy import DEFAULT_POLICY


def mk_flow(*nodes: Node) -> Flow:
    canonical = json.dumps(
        {"nodes": [n.id for n in nodes]},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return Flow(nodes=nodes, policy=DEFAULT_POLICY, canonical_json=canonical)


def mk_node(
    nid: str,
    ntype: NodeType,
    *,
    reads: tuple[str, ...] = (),
    writes: tuple[str, ...] = (),
    impl: Impl | None = None,
    timeout: int | None = None,
    retry: int | None = None,
    idempotent: bool | None = None,
    on_failure: str | None = None,
    branches: tuple[Branch, ...] = (),
    default_to: str | None = None,
) -> Node:
    return Node(
        id=nid,
        type=ntype,
        title=nid,
        reads=reads,
        writes=writes,
        impl=impl,
        timeout=timeout,
        retry=retry,
        idempotent=idempotent,
        on_failure=on_failure,
        branches=branches,
        default_to=default_to,
    )


def mk_ingress(nid: str = "ingress", writes: tuple[str, ...] = ("request",)) -> Node:
    return mk_node(
        nid,
        "IO_INGRESS",
        writes=writes,
        impl=IngressImpl(
            channel="channel://t",
            input_schema="schema://in",
            mapping={"msg.body": "request.text"},
        ),
    )


def mk_egress(nid: str, reads: tuple[str, ...], on_failure: str | None = None) -> Node:
    return mk_node(
        nid,
        "IO_EGRESS",
        reads=reads,
        on_failure=on_failure,
        impl=EgressImpl(channel="channel://t", template="template://t", target="request.sender"),
    )


def mk_api(
    nid: str,
    reads: tuple[str, ...],
    writes: tuple[str, ...],
    on_failure: str | None = None,
) -> Node:
    return mk_node(
        nid,
        "API",
        reads=reads,
        writes=writes,
        on_failure=on_failure,
        idempotent=True,
        impl=ApiImpl(
            endpoint="api://t",
            method="GET",
            response_schema="schema://r",
            response_mapping={"items": "out"},
        ),
    )


def mk_router(
    nid: str, reads: tuple[str, ...], branches: tuple[Branch, ...], default_to: str
) -> Node:
    return mk_node(nid, "ROUTER", reads=reads, branches=branches, default_to=default_to)


def mk_judge_model(
    nid: str,
    reads: tuple[str, ...],
    writes: tuple[str, ...],
    on_failure: str | None = None,
    retry: int | None = None,
) -> Node:
    return mk_node(
        nid,
        "JUDGE",
        reads=reads,
        writes=writes,
        on_failure=on_failure,
        retry=retry,
        idempotent=True,
        impl=JudgeModelImpl(
            backend="model",
            prompt="prompt://t",
            model="model://t",
            output_schema="schema://o",
        ),
    )


def mk_judge_human(
    nid: str,
    reads: tuple[str, ...],
    writes: tuple[str, ...],
    on_timeout: str,
    on_failure: str | None = None,
    sla_seconds: int = 3600,
) -> Node:
    return mk_node(
        nid,
        "JUDGE",
        reads=reads,
        writes=writes,
        on_failure=on_failure,
        idempotent=True,
        impl=JudgeHumanImpl(
            backend="human",
            assignee="role://t",
            task_schema="schema://task",
            decision_schema="schema://d",
            on_timeout=on_timeout,
            sla_seconds=sla_seconds,
        ),
    )


def mk_wait(
    nid: str,
    reads: tuple[str, ...],
    writes: tuple[str, ...],
    on_timeout: str,
    on_failure: str | None = None,
    sla_seconds: int = 3600,
) -> Node:
    return mk_node(
        nid,
        "IO_WAIT",
        reads=reads,
        writes=writes,
        on_failure=on_failure,
        impl=WaitImpl(
            channel="channel://t",
            question_schema="schema://q",
            reply_schema="schema://rep",
            sla_seconds=sla_seconds,
            on_timeout=on_timeout,
        ),
    )


def mk_template(
    nid: str,
    reads: tuple[str, ...],
    writes: tuple[str, ...],
    on_failure: str | None = None,
) -> Node:
    return mk_node(
        nid,
        "TEMPLATE",
        reads=reads,
        writes=writes,
        on_failure=on_failure,
        idempotent=True,
        impl=TemplateImpl(template="template://t", engine="mustache", strict=True),
    )


def outcome_detail(entry_node_id: str, payload: Mapping[str, JsonValue]) -> Mapping[str, JsonValue]:
    """测试辅助：构造日志 detail 断言片段。"""
    return {"node": entry_node_id, "payload": dict(payload)}
