"""JUDGE(human) 执行器测试（M4b；REQ-EXE-074/075）。

覆盖：task_schema 材料组装（ctx.snapshot + 实例上下文——协议已扩展）、
凭证地址与 handle_suspended 同源、assignee 双形态解析（外部引用透传/
黑板路径导航）、派发失败映射、调度闭环（派发挂起 → submit 回填落黑板
→ 续调度到终态）。FakeChannel 脚本化派发结果。
"""

from __future__ import annotations

from tests.support.builders import mk_egress, mk_flow, mk_ingress, mk_judge_human
from tests.support.fake_executors import produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import JudgeHumanImpl, Node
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
from stepagent.executors.judge import JudgeExecutor
from stepagent.executors.judge_human import JudgeHumanExecutor
from stepagent.executors.judge_model import JudgeModelExecutor, ModelResponse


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
        raise AssertionError("挂起派发不触达 ingress")

    async def send(self, message: OutboundMessage) -> SendResult:
        raise AssertionError("挂起派发不触达 send")


class _DispatchError(Exception):
    """模拟渠道派发基础设施故障。"""


def _node_raw(assignee: str, sla_seconds: int | None) -> Node:
    from tests.support.builders import mk_node

    return mk_node(
        "human_review",
        "JUDGE",
        reads=("request",),
        writes=("verdict_final",),
        idempotent=True,
        on_failure="egress_error",
        impl=JudgeHumanImpl(
            backend="human",
            assignee=assignee,
            task_schema="schema://task",
            decision_schema="schema://d",
            on_timeout="egress_timeout",
            sla_seconds=sla_seconds,
        ),
    )


def _ctx(
    snapshot: dict[str, JsonValue],
    node: Node,
    *,
    instance_id: str = "inst-1",
    generation: int = 1,
) -> ExecutionContext:
    return ExecutionContext(
        node=node,
        snapshot=snapshot,
        clock=FixedClock(),
        instance_id=instance_id,
        generation=generation,
    )


# ---- 材料组装与凭证同源（REQ-EXE-074/075）----


async def test_dispatch_payload_materials_and_credential() -> None:
    node = mk_judge_human(
        "human_review", ("request",), ("verdict_final",), on_timeout="egress_timeout"
    )
    channel = FakeChannel()
    ctx = _ctx({"request": {"text": "hi"}}, node, instance_id="inst-1", generation=2)
    outcome = await JudgeHumanExecutor(channel).execute(ctx)
    assert isinstance(outcome, Suspended)
    assert len(channel.dispatched) == 1
    task = channel.dispatched[0]
    assert task.credential_id == "inst-1:human_review:2"
    assert task.node_id == "human_review"
    assert task.title == "human_review"
    assert task.sla_seconds == 3600
    materials = task.materials
    assert materials["instance_id"] == "inst-1"
    assert materials["node_id"] == "human_review"
    assert materials["generation"] == 2
    assert materials["credential_id"] == "inst-1:human_review:2"
    assert materials["assignee"] == "role://t"
    assert materials["task_schema"] == "schema://task"
    assert materials["decision_schema"] == "schema://d"
    assert materials["inputs"] == {"request": {"text": "hi"}}
    assert outcome.request == materials


async def test_sla_none_passthrough_for_policy_default() -> None:
    """SLA 未声明透传 None——策略 human_sla_default 由引擎裁决。"""
    node = _node_raw("role://t", None)
    channel = FakeChannel()
    outcome = await JudgeHumanExecutor(channel).execute(
        _ctx({"request": {"text": "hi"}}, node)
    )
    assert isinstance(outcome, Suspended)
    assert channel.dispatched[0].sla_seconds is None


# ---- assignee 解析（REQ-EXE-074）----


async def test_assignee_board_path_resolved() -> None:
    node = _node_raw("request.owner", 3600)
    channel = FakeChannel()
    outcome = await JudgeHumanExecutor(channel).execute(
        _ctx({"request": {"text": "hi", "owner": "alice"}}, node)
    )
    assert isinstance(outcome, Suspended)
    assert channel.dispatched[0].materials["assignee"] == "alice"


async def test_assignee_missing_maps_schema_mismatch() -> None:
    node = _node_raw("request.owner", 3600)
    channel = FakeChannel()
    outcome = await JudgeHumanExecutor(channel).execute(
        _ctx({"request": {"text": "hi"}}, node)
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert channel.dispatched == []


async def test_assignee_non_string_maps_schema_mismatch() -> None:
    node = _node_raw("request.owner", 3600)
    channel = FakeChannel()
    outcome = await JudgeHumanExecutor(channel).execute(
        _ctx({"request": {"owner": 42}}, node)
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"


# ---- 派发失败（REQ-EXE-075 基础设施错误走 on_failure）----


async def test_dispatch_failure_maps_infra_failure() -> None:
    node = _node_raw("role://t", 3600)
    channel = FakeChannel(error=_DispatchError("渠道不可达"))
    outcome = await JudgeHumanExecutor(channel).execute(
        _ctx({"request": {"text": "hi"}}, node)
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "派发失败" in outcome.message
    assert len(channel.dispatched) == 1


# ---- 结构防御 ----


async def test_wrong_node_type_maps_infra_failure() -> None:
    ctx = ExecutionContext(node=mk_ingress(), snapshot={}, clock=FixedClock())
    outcome = await JudgeHumanExecutor(FakeChannel()).execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


# ---- 调度闭环：派发挂起 → submit 回填 → 续调度到终态----


async def test_engine_pipeline_human_suspends_then_submit_lands() -> None:
    class _Pipeline:
        def __init__(self, human: JudgeHumanExecutor) -> None:
            self._human = human
            self.calls: list[str] = []

        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            self.calls.append(ctx.node.id)
            if ctx.node.type == "IO_INGRESS":
                return produced({"request": {"text": "hi"}})
            if ctx.node.type == "JUDGE":
                return await self._human.execute(ctx)
            return Produced()

    node = mk_judge_human(
        "human_review",
        ("request",),
        ("verdict_final",),
        on_timeout="egress_timeout",
        on_failure="egress_error",
    )
    flow = mk_flow(
        mk_ingress(),
        node,
        mk_egress("egress_main", reads=("verdict_final",), target="channel://static"),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )
    channel = FakeChannel()
    pipeline = _Pipeline(JudgeHumanExecutor(channel))
    engine = Engine(
        store=MemoryStore(), registry=registry_of(pipeline), clock=FixedClock()
    )
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress", payload={}))
    assert engine.state(iid).status == "running"  # 挂起等待，非终态
    assert len(channel.dispatched) == 1
    cid = channel.dispatched[0].credential_id
    accepted = await engine.submit(cid, {"verdict_final": {"ok": True}})
    assert accepted.__class__.__name__ == "Accepted"
    assert engine.state(iid).status == "success"
    board = engine._store.board(iid)  # type: ignore[attr-defined]
    assert board["verdict_final"] == {"ok": True}
    assert pipeline.calls == ["ingress", "human_review", "egress_main"]


# ---- JUDGE 门面（model/human 同构分派）----


async def test_judge_facade_dispatches_by_backend() -> None:
    class _StubModel:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            self.calls += 1
            return Produced()

    human_node = mk_judge_human(
        "human_review", ("request",), ("verdict_final",), on_timeout="egress_timeout"
    )
    human_channel = FakeChannel()
    stub = _StubModel()
    facade = JudgeExecutor(
        model=JudgeModelExecutor(_NoopClient(), {}, {}),
        human=JudgeHumanExecutor(human_channel),
    )
    outcome = await facade.execute(
        _ctx({"request": {"text": "hi"}}, human_node)
    )
    assert isinstance(outcome, Suspended)
    assert len(human_channel.dispatched) == 1
    assert stub.calls == 0


class _NoopClient:
    async def complete(self, request: object) -> ModelResponse:
        raise AssertionError("门面分派 human 不应触达模型客户端")
