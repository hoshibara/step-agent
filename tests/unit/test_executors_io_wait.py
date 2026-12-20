"""IO_WAIT 执行器测试（M4b；REQ-EXE-030–032）。

覆盖：question_schema 材料组装（reads 快照 + 实例上下文）、凭证地址与
handle_suspended 同源、SLA 由 impl.sla_seconds 承担、派发失败映射、
调度闭环（挂起 → submit 回复落黑板 → 续调度到终态）。FakeChannel
脚本化派发结果。
"""

from __future__ import annotations

from tests.support.builders import mk_egress, mk_flow, mk_ingress, mk_node, mk_wait
from tests.support.fake_executors import produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import Node, WaitImpl
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
    Suspended,
)
from stepagent.executors.io_port import (
    IngressOutcome,
    OutboundMessage,
    RawEvent,
    SendResult,
    TaskPayload,
)
from stepagent.executors.io_wait import IoWaitExecutor


class FakeChannel:
    """脚本化渠道：记录 dispatch 调用；可注入派发异常。"""

    def __init__(self, error: Exception | None = None) -> None:
        self.dispatched: list[TaskPayload] = []
        self._error = error

    async def dispatch(self, task: TaskPayload) -> None:
        self.dispatched.append(task)
        if self._error is not None:
            raise self._error

    async def ingress(self, raw: RawEvent) -> IngressOutcome:
        raise AssertionError("问题派发不触达 ingress")

    async def send(self, message: OutboundMessage) -> SendResult:
        raise AssertionError("挂起派发不触达 send")


class _DispatchError(Exception):
    """模拟渠道派发基础设施故障。"""


def _node(sla_seconds: int = 86400) -> Node:
    return mk_wait(
        "clarify",
        ("request",),
        ("clarify_reply",),
        on_timeout="egress_timeout",
        on_failure="egress_error",
    )


def _node_raw(sla_seconds: int) -> Node:
    return mk_node(
        "clarify",
        "IO_WAIT",
        reads=("request",),
        writes=("clarify_reply",),
        on_failure="egress_error",
        impl=WaitImpl(
            channel="channel://t",
            question_schema="schema://q",
            reply_schema="schema://rep",
            sla_seconds=sla_seconds,
            on_timeout="egress_timeout",
        ),
    )


def _ctx(snapshot: dict[str, JsonValue], node: Node) -> ExecutionContext:
    return ExecutionContext(
        node=node,
        snapshot=snapshot,
        clock=FixedClock(),
        instance_id="inst-1",
        generation=3,
    )


# ---- 材料组装与凭证同源（REQ-EXE-030/032）----


async def test_dispatch_payload_materials_and_credential() -> None:
    node = _node_raw(86400)
    channel = FakeChannel()
    outcome = await IoWaitExecutor(channel).execute(_ctx({"request": {"text": "hi"}}, node))
    assert isinstance(outcome, Suspended)
    assert len(channel.dispatched) == 1
    task = channel.dispatched[0]
    assert task.credential_id == "inst-1:clarify:3"
    assert task.node_id == "clarify"
    assert task.sla_seconds == 86400  # SLA 由 impl.sla_seconds 承担
    materials = task.materials
    assert materials["instance_id"] == "inst-1"
    assert materials["generation"] == 3
    assert materials["credential_id"] == "inst-1:clarify:3"
    assert materials["question_schema"] == "schema://q"
    assert materials["inputs"] == {"request": {"text": "hi"}}
    assert outcome.request == materials


# ---- 派发失败（REQ-EXE-031 基础设施错误走 on_failure）----


async def test_dispatch_failure_maps_infra_failure() -> None:
    node = _node_raw(86400)
    channel = FakeChannel(error=_DispatchError("渠道不可达"))
    outcome = await IoWaitExecutor(channel).execute(_ctx({"request": {"text": "hi"}}, node))
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "派发失败" in outcome.message
    assert len(channel.dispatched) == 1


# ---- 结构防御 ----


async def test_wrong_node_type_maps_infra_failure() -> None:
    ctx = ExecutionContext(node=mk_ingress(), snapshot={}, clock=FixedClock())
    outcome = await IoWaitExecutor(FakeChannel()).execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


# ---- 调度闭环：挂起 → submit 回复落黑板 → 续调度到终态----


async def test_engine_pipeline_wait_suspends_then_reply_lands() -> None:
    class _Pipeline:
        def __init__(self, wait: IoWaitExecutor) -> None:
            self._wait = wait
            self.calls: list[str] = []

        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            self.calls.append(ctx.node.id)
            if ctx.node.type == "IO_INGRESS":
                return produced({"request": {"text": "hi"}})
            if ctx.node.type == "IO_WAIT":
                return await self._wait.execute(ctx)
            return Produced()

    node = mk_wait(
        "clarify",
        ("request",),
        ("clarify_reply",),
        on_timeout="egress_timeout",
        on_failure="egress_error",
    )
    flow = mk_flow(
        mk_ingress(),
        node,
        mk_egress("egress_main", reads=("clarify_reply",), target="channel://static"),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )
    channel = FakeChannel()
    pipeline = _Pipeline(IoWaitExecutor(channel))
    engine = Engine(
        store=MemoryStore(), registry=registry_of(pipeline), clock=FixedClock()
    )
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress", payload={}))
    assert engine.state(iid).status == "running"  # 挂起等待，非终态
    assert len(channel.dispatched) == 1
    cid = channel.dispatched[0].credential_id
    accepted = await engine.submit(cid, {"clarify_reply": {"text": "是配置问题"}})
    assert accepted.__class__.__name__ == "Accepted"
    assert engine.state(iid).status == "success"
    board = engine._store.board(iid)  # type: ignore[attr-defined]
    assert board["clarify_reply"] == {"text": "是配置问题"}
    assert pipeline.calls == ["ingress", "clarify", "egress_main"]
