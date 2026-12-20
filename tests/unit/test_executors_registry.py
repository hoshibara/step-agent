"""default_registry 八类型装配测试（M4b 任务 6；REQ-EXE-002/003）。

覆盖：八类型全绑定与执行器类型断言、model_client 未注入时 JUDGE(model)
部署缺陷即失败（不静默）、全真执行器组合的引擎闭环（真实 INGRESS 映射
→ API 查重 → ROUTER 选边 → EGRESS 发送 → success 终态）。
"""

from __future__ import annotations

import httpx
from tests.support.builders import (
    mk_egress,
    mk_flow,
    mk_judge_model,
    mk_node,
    mk_router,
)
from tests.support.memory_store import MemoryStore

from stepagent.dsl.flow import ApiImpl, Branch, IngressImpl
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import (
    ExecutionContext,
    Failed,
)
from stepagent.executors.api_client import ApiExecutor
from stepagent.executors.io_egress import EgressExecutor
from stepagent.executors.io_ingress import IngressExecutor
from stepagent.executors.io_port import (
    IngressOutcome,
    OutboundMessage,
    RawEvent,
    SendResult,
    TaskPayload,
)
from stepagent.executors.io_wait import IoWaitExecutor
from stepagent.executors.judge import JudgeExecutor
from stepagent.executors.registry import ExecutorAssets, default_registry
from stepagent.executors.router import RouterExecutor
from stepagent.executors.script_executor import ScriptExecutor
from stepagent.executors.template import TemplateExecutor


class FakeChannel:
    """真协议假渠道：send 记录并投递成功；派发/入口断言不触达。"""

    def __init__(self) -> None:
        self.sent: list[OutboundMessage] = []

    async def send(self, message: OutboundMessage) -> SendResult:
        self.sent.append(message)
        return "delivered"

    async def dispatch(self, task: TaskPayload) -> None:
        raise AssertionError("装配闭环测试不触达 dispatch")

    async def ingress(self, raw: RawEvent) -> IngressOutcome:
        raise AssertionError("装配闭环测试不触达 ingress")


# ---- 八类型绑定与类型断言 ----


def test_registry_binds_expected_executor_types() -> None:
    registry = default_registry(
        FakeChannel(),
        http_client=httpx.AsyncClient(trust_env=False),
    )
    assert isinstance(registry.get("IO_INGRESS"), IngressExecutor)
    assert isinstance(registry.get("IO_EGRESS"), EgressExecutor)
    assert isinstance(registry.get("IO_WAIT"), IoWaitExecutor)
    assert isinstance(registry.get("API"), ApiExecutor)
    assert isinstance(registry.get("SCRIPT"), ScriptExecutor)
    assert isinstance(registry.get("TEMPLATE"), TemplateExecutor)
    assert isinstance(registry.get("JUDGE"), JudgeExecutor)
    assert isinstance(registry.get("ROUTER"), RouterExecutor)


# ---- model_client 未注入：JUDGE(model) 部署缺陷即失败（不静默）----


async def test_unconfigured_model_client_fails_model_error() -> None:
    node = mk_judge_model("judge", ("request",), ("verdict",), on_failure="egress_error")
    ctx = ExecutionContext(
        node=node, snapshot={"request": {"text": "hi"}}, clock=FixedClock()
    )
    registry = default_registry(
        FakeChannel(),
        assets=ExecutorAssets(prompts={"t": "判断"}, schemas={"o": {"type": "object"}}),
        http_client=httpx.AsyncClient(trust_env=False),
    )
    executor = registry.get("JUDGE")
    assert executor is not None
    outcome = await executor.execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "model_error"
    assert "未装配" in outcome.message


# ---- 全真执行器引擎闭环：INGRESS → API → ROUTER → EGRESS → success----


async def test_engine_pipeline_full_registry_to_success() -> None:
    async def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"items": {"size": 1, "id": "t1"}})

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
    api_node = mk_node(
        "dedup",
        "API",
        reads=("request",),
        writes=("duplicates",),
        idempotent=True,
        on_failure="egress_error",
        impl=ApiImpl(
            endpoint="api://t",
            method="GET",
            params={"key": "request.text"},
            response_schema="schema://r",
            response_mapping={"items": "duplicates"},
        ),
    )
    router_node = mk_router(
        "dup_router",
        ("duplicates",),
        (Branch(when="duplicates.size > 0", to="egress_dup"),),
        default_to="egress_main",
    )
    flow = mk_flow(
        ingress_node,
        api_node,
        router_node,
        mk_egress("egress_main", reads=("duplicates",), target="channel://static"),
        mk_egress("egress_dup", reads=("duplicates",), target="channel://static"),
        mk_egress("egress_error", reads=("error",)),
    )
    channel = FakeChannel()
    registry = default_registry(
        channel,
        assets=ExecutorAssets(
            templates={"t": "查重命中。"},
            schemas={
                "r": {
                    "type": "object",
                    "properties": {
                        "items": {
                            "type": "object",
                            "properties": {
                                "size": {"type": "integer"},
                                "id": {"type": "string"},
                            },
                            "required": ["size", "id"],
                        }
                    },
                    "required": ["items"],
                }
            },
        ),
        endpoint_urls={"t": "http://test/dup"},
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(_handler), trust_env=False
        ),
    )
    engine = Engine(store=MemoryStore(), registry=registry, clock=FixedClock())
    iid = await engine.start(
        flow,
        TriggerEvent(endpoint="ingress", payload={"msg": {"text": "hi", "from": "alice"}}),
    )
    assert engine.state(iid).status == "success"
    board = engine._store.board(iid)  # type: ignore[attr-defined]
    assert board["request"] == {"text": "hi", "from": "alice"}
    assert board["duplicates"] == {"size": 1, "id": "t1"}
    # ROUTER 选边 duplicates.size > 0 → egress_dup；主出口被终态拦截
    assert channel.sent == [OutboundMessage(target="channel://static", body="查重命中。")]
