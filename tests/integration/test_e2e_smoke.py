"""M4 集成冒烟：组合根三层注入端到端（任务 11.4，REQ-COL-064）。

真实执行器（INGRESS/TEMPLATE/EGRESS）+ MemoryChannel + MemoryStore +
FixedClock 全链路：合规触发 → 契约拦截 → 调度 → 渲染发送 → 终态；
不合规触发在 channel 层拒收且引擎零触碰。模板无变量（与 builders
约定一致——规则 8 对无 schema 来源的变量保守要求守卫，变量级语义
由 TemplateExecutor 单测覆盖）。
"""

from __future__ import annotations

from collections.abc import Mapping

import pytest

from stepagent import JsonValue
from stepagent.channel.adapters.memory import MemoryChannel
from stepagent.channel.api import ingress_route
from stepagent.channel.dedup import DedupGate
from stepagent.channel.guard import SchemaGuard
from stepagent.dsl.flow import Flow, TemplateImpl
from stepagent.engine.api import Engine, SubmitOutcome, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.executors.io_port import IngressOutcome, RawEvent
from stepagent.executors.registry import ExecutorAssets, default_registry
from stepagent.persistence.records import InstanceId
from stepagent.validator.content import ContentSource, set_content_source
from tests.support.builders import mk_egress, mk_flow, mk_ingress, mk_node
from tests.support.memory_store import MemoryStore

_SCHEMAS: dict[str, JsonValue] = {
    "in": {
        "type": "object",
        "properties": {
            "msg": {
                "type": "object",
                "properties": {"body": {"type": "string"}, "to": {"type": "string"}},
                "required": ["body"],
            }
        },
        "required": ["msg"],
    },
}


class LateBoundEngine:
    """组合根循环依赖解法：channel 先建（持代理），engine 建好后回填。

    记录 start/submit 调用——不合规提交的"引擎零触碰"断言依据。
    """

    def __init__(self) -> None:
        self._engine: Engine | None = None
        self.start_calls: list[str] = []
        self.submit_calls: list[str] = []

    def attach(self, engine: Engine) -> None:
        self._engine = engine

    async def start(self, flow: Flow, trigger: TriggerEvent) -> InstanceId:
        self.start_calls.append(trigger.endpoint)
        assert self._engine is not None
        return await self._engine.start(flow, trigger)

    async def submit(
        self, credential_id: str, payload: Mapping[str, JsonValue]
    ) -> SubmitOutcome:
        self.submit_calls.append(credential_id)
        assert self._engine is not None
        return await self._engine.submit(credential_id, payload)


def make_content_source() -> ContentSource:
    return ContentSource(
        schemas=dict(_SCHEMAS),
        templates={"render_tpl": "渲染完成。", "out_tpl": "转发完成。", "t": "备用出口。"},
        prompts={"noop": "无需提示。"},
    )


def smoke_flow() -> Flow:
    flow = mk_flow(
        mk_ingress("ingress", writes=("request",)),
        mk_node(
            "render",
            "TEMPLATE",
            reads=("request",),
            writes=("greeting",),
            on_failure="egress_fail",
            idempotent=True,
            impl=TemplateImpl(
                template="template://render_tpl", engine="mustache", strict=True
            ),
        ),
        mk_egress("egress", reads=("greeting",), target="channel://u1"),
        mk_egress("egress_fail", reads=()),
    )
    # mk_flow 强制注册 builders 内容源——本测试的引用内容在此回设
    set_content_source(make_content_source())
    return flow


@pytest.fixture()
def content_source() -> ContentSource:
    src = make_content_source()
    set_content_source(src)
    return src


def build_channel(flow: Flow) -> tuple[MemoryChannel, LateBoundEngine, Engine]:
    late = LateBoundEngine()
    assets = ExecutorAssets(
        templates={
            "render_tpl": "渲染完成。",
            "out_tpl": "转发完成。",
            "t": "备用出口。",
        }
    )
    channel = MemoryChannel(
        late,
        SchemaGuard(_SCHEMAS),
        DedupGate(),
        routes={"main": ingress_route(flow, "ingress")},
    )
    store = MemoryStore()
    engine = Engine(
        store=store,
        registry=default_registry(channel, assets=assets),
        clock=FixedClock(),
    )
    late.attach(engine)
    return channel, late, engine


async def test_e2e_ingress_to_egress_smoke(content_source: ContentSource) -> None:
    """合规触发全链路：拦截 → 启动 → 渲染 → 发送 → 成功终态。"""
    flow = smoke_flow()
    channel, late, engine = build_channel(flow)

    outcome: IngressOutcome = await channel.ingress(
        RawEvent("main", {"msg": {"body": "hello", "to": "u1"}})
    )
    assert outcome.outcome == "accepted"
    assert outcome.instance_id is not None

    state = engine.state(outcome.instance_id)
    assert state.status == "success"
    assert len(channel.sent_messages) == 1
    # EGRESS target 为外部引用（URI 形态直传，规则 14 豁免路径检查）
    assert channel.sent_messages[0].target == "channel://u1"
    assert channel.sent_messages[0].body == "备用出口。"  # mk_egress 固定引用 template://t
    # 挂起通道未被触碰（本流程无挂起节点）
    assert channel.dispatched_tasks == ()
    # 引擎只被合规触发启动一次（trigger endpoint = INGRESS 节点 id）
    assert late.start_calls == ["ingress"]


async def test_e2e_rejected_submit_never_reaches_engine(
    content_source: ContentSource,
) -> None:
    """不合规触发在 channel 层拒收——引擎零触碰、流程不启动（REQ-CHN-001）。"""
    flow = smoke_flow()
    channel, late, _engine = build_channel(flow)

    outcome = await channel.ingress(RawEvent("main", {"wrong": 1}))
    assert outcome.outcome == "rejected"
    assert outcome.reason is not None
    assert late.start_calls == []
    assert channel.sent_messages == ()
