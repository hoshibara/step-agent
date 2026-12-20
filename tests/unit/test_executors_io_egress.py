"""IO_EGRESS 执行器测试（M4b；REQ-EXE-020/021）。

覆盖：reads 快照模板渲染、target 双形态解析（外部引用透传/黑板路径
导航）、SendResult 三态处理（delivered → Produced；exhausted/
unsupported_dedup → Failed 交 engine 决策）、发送异常映射、调度闭环
（出口 delivered → 实例 success 终态 + 渠道收到的消息内容断言）。
"""

from __future__ import annotations

from tests.support.builders import mk_egress, mk_flow, mk_ingress, mk_node
from tests.support.fake_executors import registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import EgressImpl, IngressImpl, Node
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.io_egress import EgressExecutor
from stepagent.executors.io_ingress import IngressExecutor
from stepagent.executors.io_port import (
    IngressOutcome,
    OutboundMessage,
    RawEvent,
    SendResult,
    TaskPayload,
)


class FakeChannel:
    """脚本化渠道：记录 send 调用；脚本化 SendResult 或注入异常。"""

    def __init__(self, result: SendResult = "delivered", error: Exception | None = None) -> None:
        self.sent: list[OutboundMessage] = []
        self._result = result
        self._error = error

    async def send(self, message: OutboundMessage) -> SendResult:
        self.sent.append(message)
        if self._error is not None:
            raise self._error
        return self._result

    async def dispatch(self, task: TaskPayload) -> None:
        raise AssertionError("EGRESS 不触达 dispatch")

    async def ingress(self, raw: RawEvent) -> IngressOutcome:
        raise AssertionError("EGRESS 不触达 ingress")


class _SendError(Exception):
    """模拟渠道实现崩溃。"""


def _node(
    template: str = "template://t",
    target: str = "channel://static",
    reads: tuple[str, ...] = ("ticket_text", "request.sender"),
) -> Node:
    return mk_node(
        "egress",
        "IO_EGRESS",
        reads=reads,
        impl=EgressImpl(
            channel="channel://t", template=template, target=target
        ),
    )


async def _exec(
    snapshot: dict[str, JsonValue],
    channel: FakeChannel,
    node: Node,
    *,
    templates: dict[str, str] | None = None,
) -> ExecutorOutcome:
    ctx = ExecutionContext(node=node, snapshot=snapshot, clock=FixedClock())
    executor = EgressExecutor(channel, templates if templates is not None else _TEMPLATES)
    return await executor.execute(ctx)


_TEMPLATES: dict[str, str] = {
    "t": "结果:{{ticket_text}}",
    "sender": "收件:{{request.sender}}",
    "missing-var": "缺:{{ticket_text.absent}}",
}


# ---- 渲染与 target 解析（REQ-EXE-020）----


async def test_delivered_produces_and_sends_rendered_message() -> None:
    channel = FakeChannel()
    outcome = await _exec(
        {"ticket_text": "工单A", "request": {"sender": "alice"}},
        channel,
        _node(template="template://t", target="request.sender"),
    )
    assert isinstance(outcome, Produced)
    assert len(channel.sent) == 1
    assert channel.sent[0].target == "alice"
    assert channel.sent[0].body == "结果:工单A"


async def test_target_external_reference_passthrough() -> None:
    channel = FakeChannel()
    await _exec(
        {"ticket_text": "工单A", "request": {"sender": "alice"}},
        channel,
        _node(template="template://t", target="channel://static"),
    )
    assert channel.sent[0].target == "channel://static"


async def test_target_missing_maps_schema_mismatch() -> None:
    channel = FakeChannel()
    outcome = await _exec(
        {"ticket_text": "工单A"},
        channel,
        _node(template="template://t", target="request.sender"),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert channel.sent == []


async def test_template_variable_missing_maps_schema_mismatch() -> None:
    channel = FakeChannel()
    outcome = await _exec(
        {"request": {"sender": "alice"}},
        channel,
        _node(template="template://missing-var"),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert channel.sent == []


async def test_missing_template_asset_maps_infra_failure() -> None:
    channel = FakeChannel()
    outcome = await _exec(
        {"ticket_text": "工单A"},
        channel,
        _node(template="template://absent"),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "模板资产缺失" in outcome.message


# ---- SendResult 三态（REQ-EXE-021）----


async def test_send_exhausted_maps_infra_failure() -> None:
    channel = FakeChannel(result="exhausted")
    outcome = await _exec(
        {"ticket_text": "工单A", "request": {"sender": "alice"}},
        channel,
        _node(),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "exhausted" in outcome.message


async def test_unsupported_dedup_maps_infra_failure() -> None:
    channel = FakeChannel(result="unsupported_dedup")
    outcome = await _exec(
        {"ticket_text": "工单A", "request": {"sender": "alice"}},
        channel,
        _node(),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


async def test_send_exception_maps_infra_failure() -> None:
    channel = FakeChannel(error=_SendError("渠道崩溃"))
    outcome = await _exec(
        {"ticket_text": "工单A", "request": {"sender": "alice"}},
        channel,
        _node(),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "发送失败" in outcome.message


# ---- 结构防御 ----


async def test_wrong_node_type_maps_infra_failure() -> None:
    ctx = ExecutionContext(node=mk_ingress(), snapshot={}, clock=FixedClock())
    outcome = await EgressExecutor(FakeChannel(), _TEMPLATES).execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


# ---- 调度闭环：INGRESS 真实载荷 → EGRESS 发送 → success 终态----


async def test_engine_pipeline_ingress_to_egress_success() -> None:
    class _Pipeline:
        def __init__(self, channel: FakeChannel) -> None:
            self._ingress = IngressExecutor()
            self._egress = EgressExecutor(
                channel, {"t": "来自 {{request.from}}:{{request.body}}"}
            )
            self.calls: list[str] = []

        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            self.calls.append(ctx.node.id)
            if ctx.node.type == "IO_INGRESS":
                return await self._ingress.execute(ctx)
            if ctx.node.type == "IO_EGRESS":
                return await self._egress.execute(ctx)
            return Produced()

    ingress_node = mk_node(
        "ingress",
        "IO_INGRESS",
        writes=("request",),
        impl=IngressImpl(
            channel="channel://t",
            input_schema="schema://in",
            mapping={"msg": "request"},
        ),
    )
    flow = mk_flow(
        ingress_node,
        mk_egress(
            "egress",
            reads=("request",),
            target="request.from",
        ),
    )
    channel = FakeChannel()
    pipeline = _Pipeline(channel)
    engine = Engine(
        store=MemoryStore(), registry=registry_of(pipeline), clock=FixedClock()
    )
    iid = await engine.start(
        flow,
        TriggerEvent(
            endpoint="ingress", payload={"msg": {"body": "hi", "from": "alice"}}
        ),
    )
    assert engine.state(iid).status == "success"
    assert channel.sent == [OutboundMessage(target="alice", body="来自 alice:hi")]
    assert pipeline.calls == ["ingress", "egress"]
