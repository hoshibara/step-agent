"""IO_INGRESS 执行器测试（M4b；REQ-EXE-010）。

覆盖：mapping 投影（左值字面取值 → 右值黑板路径）、左值缺失/右值
越界映射、结构防御，以及真实触发载荷的引擎闭环（TriggerEvent →
build_snapshot 交付 → mapping 落黑板 → 下游激活 → 终态）。
"""

from __future__ import annotations

from tests.support.builders import mk_egress, mk_flow, mk_node, mk_template
from tests.support.fake_executors import registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import IngressImpl, Node
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.io_ingress import IngressExecutor
from stepagent.executors.template import TemplateExecutor
from stepagent.persistence.records import WriteOp


def _node(
    mapping: dict[str, str], writes: tuple[str, ...] = ("request",)
) -> Node:
    return mk_node(
        "ingress",
        "IO_INGRESS",
        writes=writes,
        impl=IngressImpl(
            channel="channel://t",
            input_schema="schema://in",
            mapping=mapping,
        ),
    )


async def _exec(
    snapshot: dict[str, JsonValue],
    mapping: dict[str, str],
    writes: tuple[str, ...] = ("request",),
) -> ExecutorOutcome:
    ctx = ExecutionContext(node=_node(mapping, writes), snapshot=snapshot, clock=FixedClock())
    return await IngressExecutor().execute(ctx)


# ---- mapping 投影（REQ-EXE-010）----


async def test_mapping_projects_literal_snapshot_keys() -> None:
    """快照键 = 左值原文（engine build_snapshot 交付语义）——字面访问。"""
    outcome = await _exec(
        {"msg.body": "hi", "msg.from": "alice"},
        {"msg.body": "request.text", "msg.from": "request.sender"},
        writes=("request",),
    )
    assert isinstance(outcome, Produced)
    assert outcome.writes == (
        WriteOp(path="request.text", value="hi"),
        WriteOp(path="request.sender", value="alice"),
    )


async def test_missing_msg_field_maps_schema_mismatch() -> None:
    outcome = await _exec(
        {"msg.body": "hi"},  # msg.from 未命中
        {"msg.body": "request.text", "msg.from": "request.sender"},
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert "msg.from" in outcome.message


async def test_mapping_target_outside_writes_maps_schema_mismatch() -> None:
    outcome = await _exec(
        {"msg.body": "hi"},
        {"msg.body": "other.path"},
        writes=("request",),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert "未被 writes 声明覆盖" in outcome.message


# ---- 结构防御 ----


async def test_wrong_node_type_maps_infra_failure() -> None:
    ctx = ExecutionContext(
        node=mk_template("render", ("request",), ("ticket_text",)),
        snapshot={},
        clock=FixedClock(),
    )
    outcome = await IngressExecutor().execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


# ---- 引擎闭环：真实触发载荷 → mapping 落黑板 → 下游激活 → 终态----


async def test_engine_pipeline_real_trigger_payload_lands() -> None:
    class _Pipeline:
        def __init__(
            self,
            ingress: IngressExecutor,
            template: TemplateExecutor,
        ) -> None:
            self._ingress = ingress
            self._template = template
            self.calls: list[str] = []

        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            self.calls.append(ctx.node.id)
            if ctx.node.type == "IO_INGRESS":
                return await self._ingress.execute(ctx)
            if ctx.node.type == "TEMPLATE":
                return await self._template.execute(ctx)
            return Produced()

    ingress_node = _node({"msg": "request"})
    render_node = mk_template(
        "render", ("request",), ("ticket_text",), on_failure="egress_error"
    )
    flow = mk_flow(
        ingress_node,
        render_node,
        mk_egress("egress_main", reads=("ticket_text",), target="channel://static"),
        mk_egress("egress_error", reads=("error",)),
    )
    pipeline = _Pipeline(
        IngressExecutor(),
        TemplateExecutor({"t": "来自 {{request.from}}:{{request.body}}"}),
    )
    engine = Engine(
        store=MemoryStore(), registry=registry_of(pipeline), clock=FixedClock()
    )
    iid = await engine.start(
        flow,
        TriggerEvent(endpoint="ingress", payload={"msg": {"body": "hi", "from": "alice"}}),
    )
    assert engine.state(iid).status == "success"
    board = engine._store.board(iid)  # type: ignore[attr-defined]
    assert board["request"] == {"body": "hi", "from": "alice"}
    assert board["ticket_text"] == "来自 alice:hi"
    assert pipeline.calls == ["ingress", "render", "egress_main"]


async def test_engine_pipeline_payload_missing_field_fails_instance() -> None:
    """载荷缺声明的消息字段（Guard 层承诺被破坏）→ 节点失败 → 实例失败
    终态（IO_INGRESS 无 on_failure——拒收类失败即丢弃，流程不继续）。"""
    ingress_node = _node(
        {"msg.body": "request.text", "msg.from": "request.sender"}
    )
    render_node = mk_template(
        "render", ("request",), ("ticket_text",), on_failure="egress_error"
    )
    flow = mk_flow(
        ingress_node,
        render_node,
        mk_egress("egress_main", reads=("ticket_text",), target="channel://static"),
        mk_egress("egress_error", reads=("error",)),
    )
    calls: list[str] = []

    class _Pipeline:
        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            calls.append(ctx.node.id)
            if ctx.node.type == "IO_INGRESS":
                return await IngressExecutor().execute(ctx)
            return Produced()

    engine = Engine(
        store=MemoryStore(),
        registry=registry_of(_Pipeline()),
        clock=FixedClock(),
    )
    iid = await engine.start(
        flow,
        TriggerEvent(endpoint="ingress", payload={"msg": {"body": "hi"}}),  # 缺 from
    )
    assert engine.state(iid).status == "failure"
    assert calls == ["ingress"]  # 失败即终止，下游不执行
