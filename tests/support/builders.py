"""测试用 Flow/Node 构造器（M2b 场景集自建最小流程）。

直接构造 frozen dataclass（不经 dsl 装载），impl 字段按设计 §6.2–6.9
的最小合法形态；canonical_json 采用节点 id 清单的规范化序列化——
内容寻址版本只需确定性，不需与 dsl 装载产物逐字节一致。

内容源约定：工厂 impl 引用 schema://r|o|d|rep、template://t、
prompt://t 等测试 URI；规则 8/9/14 的内容级校验在内容不可得时按
保守方向拒绝（规范 §5.2），故 ``mk_flow`` 构造时同步注册配套
内容源（``_ENGINE_CONTENT``）——engine.start 强制硬校验要求引用
内容可得。conftest 的内容源隔离 fixture 保证测试前后清空。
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
from stepagent.dsl.path import is_ancestor
from stepagent.dsl.policy import DEFAULT_POLICY
from stepagent.validator.content import ContentSource, set_content_source

_ENGINE_CONTENT = ContentSource(
    schemas={
        # API 响应：response_mapping {"items": writes[0]} → items 子 schema
        # 挂载到首 writes 路径（size/id 判必写，ROUTER 表达式免 exists 守卫）
        "r": {
            "type": "object",
            "properties": {
                "items": {
                    "type": "object",
                    "properties": {"size": {"type": "integer"}, "id": {"type": "string"}},
                    "required": ["size", "id"],
                }
            },
            "required": ["items"],
        },
        # JUDGE(model) output_schema：单 writes 直接挂载
        "o": {
            "type": "object",
            "properties": {"level": {"type": "string"}, "cause": {"type": "string"}},
            "required": ["level", "cause"],
        },
        # JUDGE(human) decision_schema：单 writes 直接挂载
        "d": {"type": "object", "properties": {"ok": {"type": "boolean"}}, "required": ["ok"]},
        # IO_WAIT reply_schema：单 writes 直接挂载
        "rep": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
    },
    # 模板/prompt 无变量：任意 reads 声明均可通过 ⊆ 校验
    templates={"t": "工单已生成。"},
    prompts={"t": "请根据上游材料判断。"},
)


def mk_flow(*nodes: Node) -> Flow:
    set_content_source(_ENGINE_CONTENT)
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


def mk_egress(
    nid: str,
    reads: tuple[str, ...],
    on_failure: str | None = None,
    target: str | None = None,
) -> Node:
    """出口节点；target 缺省从非 error 的首个 reads 推导（规则 14：
    impl.target 引用 ⊆ reads），无可用字段时退化为外部引用。"""
    if target is None:
        board_fields = [read for read in reads if not is_ancestor("error", read)]
        target = board_fields[0] if board_fields else "channel://static"
    return mk_node(
        nid,
        "IO_EGRESS",
        reads=reads,
        on_failure=on_failure,
        impl=EgressImpl(channel="channel://t", template="template://t", target=target),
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
            response_mapping={"items": writes[0]} if writes else {},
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
