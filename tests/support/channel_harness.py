"""channel 测试基座（M4c）：提交入口 spy 与挂起实例构造。

无随机、无真实时钟、无真实网络（FixedClock + ScriptedExecutor +
MemoryStore）；EngineSpy 记录引擎触碰，为"拦截不触碰引擎"断言提供
零调用证据。
"""

from __future__ import annotations

from collections.abc import Mapping

from stepagent import JsonValue
from stepagent.dsl.flow import Flow
from stepagent.engine.api import Engine, SubmitOutcome, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import Suspended
from stepagent.persistence.records import InstanceId
from tests.support.builders import mk_flow
from tests.support.fake_executors import ScriptedExecutor, produced, registry_of
from tests.support.memory_store import MemoryStore


class EngineSpy:
    """提交入口 spy：记录引擎触碰（拦截断言的零调用证据）。"""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine
        self.start_calls: list[str] = []
        self.submit_calls: list[str] = []
        self.submit_payloads: list[Mapping[str, JsonValue]] = []

    async def start(self, flow: Flow, trigger: TriggerEvent) -> InstanceId:
        self.start_calls.append(trigger.endpoint)
        return await self._engine.start(flow, trigger)

    async def submit(
        self, credential_id: str, payload: Mapping[str, JsonValue]
    ) -> SubmitOutcome:
        self.submit_calls.append(credential_id)
        self.submit_payloads.append(dict(payload))
        return await self._engine.submit(credential_id, payload)


def make_engine() -> tuple[Engine, MemoryStore]:
    """脚本化执行器 + 内存存储 + 固定时钟的引擎（ingress/w/h 可挂起）。"""
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "w": [Suspended(request={})],
            "h": [Suspended(request={})],
        }
    )
    store = MemoryStore()
    return Engine(store=store, registry=registry_of(executor), clock=FixedClock()), store


def wait_flow() -> Flow:
    """ingress → IO_WAIT 挂起 → 出口（含超时/失败出口）。"""
    from tests.support.builders import mk_egress, mk_ingress, mk_wait

    return mk_flow(
        mk_ingress(),
        mk_wait(
            "w",
            reads=("request",),
            writes=("reply",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
        ),
        mk_egress("egress_ok", reads=("reply",)),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )


def human_flow() -> Flow:
    """ingress → JUDGE(human) 挂起 → 出口（含超时/失败出口）。"""
    from tests.support.builders import mk_egress, mk_ingress, mk_judge_human

    return mk_flow(
        mk_ingress(),
        mk_judge_human(
            "h",
            reads=("request",),
            writes=("verdict",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
        ),
        mk_egress("egress_ok", reads=("verdict",)),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )


async def suspended_instance(engine: Engine, flow: Flow) -> InstanceId:
    """启动流程并停在挂起点（ingress 执行器直接产出）。"""
    return await engine.start(flow, TriggerEvent(endpoint="ingress"))


class RecordingSleeper:
    """注入 sleeper：记录退避等待序列（测试编排，无真实时钟）。"""

    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)
