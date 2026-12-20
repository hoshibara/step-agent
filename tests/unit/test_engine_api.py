"""engine API 契约测试（M2b 任务 6.1；Tech-Design §2.5.2(3)(4)）。

覆盖：四态 outcome 与上下文的不可变契约、Clock 注入、Registry 绑定、
start 强制硬校验与触发端点拒绝、实例创建落盘与确定性 id、submit/cancel
的拒收与终态路径、state 只读查询。
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Iterator

import pytest
from tests.support.builders import mk_egress, mk_flow, mk_ingress, mk_wait
from tests.support.fake_executors import ScriptedExecutor, produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import Flow
from stepagent.engine.api import (
    Accepted,
    Engine,
    EngineStartError,
    ExecutionContext,
    ExecutorRegistry,
    Failed,
    Produced,
    Rejected,
    Routed,
    Suspended,
    TriggerEvent,
)
from stepagent.engine.clock import FixedClock, SystemClock
from stepagent.persistence.records import WriteOp
from stepagent.validator.api import RuleChecker, ValidationError


@pytest.fixture
def rule_adder() -> Iterator[Callable[[RuleChecker], None]]:
    """注册临时硬校验规则（测试后清理，防全局注册表污染）。"""
    from stepagent.validator import api as vapi

    added: list[RuleChecker] = []

    def add(checker: RuleChecker) -> None:
        vapi.register_rule(checker)
        added.append(checker)

    yield add
    for checker in added:
        vapi._rule_checkers.remove(checker)


def _engine(store: MemoryStore | None = None) -> tuple[Engine, MemoryStore]:
    st = store or MemoryStore()
    executor = ScriptedExecutor(
        scripts={"ingress": [produced({"request": "v"})], "w": [Suspended(request={})]}
    )
    return Engine(store=st, registry=registry_of(executor), clock=FixedClock()), st


def _two_node_flow() -> Flow:
    """ingress → 挂起追问 → 出口：合法图且 start 后停在挂起点（running）。"""
    return mk_flow(
        mk_ingress(),
        mk_wait(
            "w",
            reads=("request",),
            writes=("reply",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
        ),
        mk_egress("egress", reads=("reply",)),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )


# ---- 协议类型 ----


def test_outcomes_are_frozen() -> None:
    produced = Produced(writes=(WriteOp(path="a", value=1),))
    routed = Routed(to="n")
    suspended = Suspended(request={"k": "v"})
    failed = Failed(code="timeout", message="m")
    with pytest.raises(dataclasses.FrozenInstanceError):
        produced.writes = ()  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        routed.to = "x"  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        suspended.request = {}  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        failed.code = "model_error"  # type: ignore[misc]
    assert produced.writes[0].path == "a"
    assert routed.to == "n"
    assert dict(suspended.request) == {"k": "v"}
    assert failed.code == "timeout"
    assert Produced().writes == ()


def test_execution_context_snapshot_immutable() -> None:
    raw: dict[str, JsonValue] = {"request": {"text": "hi"}}
    ctx = ExecutionContext(node=mk_ingress(), snapshot=raw, clock=FixedClock())
    raw["injected"] = "leak"
    with pytest.raises(TypeError):
        ctx.snapshot["request"] = {}  # type: ignore[index]
    assert "injected" not in ctx.snapshot


def test_suspended_request_immutable() -> None:
    raw: dict[str, JsonValue] = {"a": 1}
    suspended = Suspended(request=raw)
    raw["b"] = 2
    with pytest.raises(TypeError):
        suspended.request["c"] = 3  # type: ignore[index]
    assert dict(suspended.request) == {"a": 1}


def test_trigger_event_payload_immutable() -> None:
    raw: dict[str, JsonValue] = {"msg": {"id": "1"}}
    event = TriggerEvent(endpoint="ingress", payload=raw)
    raw["extra"] = True
    with pytest.raises(TypeError):
        event.payload["extra"] = False  # type: ignore[index]
    assert "extra" not in event.payload


# ---- Clock ----


def test_fixed_clock_advance() -> None:
    clock = FixedClock(start=100)
    assert clock.now() == 100
    clock.advance(50)
    assert clock.now() == 150


def test_system_clock_monotonic() -> None:
    clock = SystemClock()
    first = clock.now()
    second = clock.now()
    assert second >= first


# ---- Registry ----


class _NoopExecutor:
    async def execute(self, ctx: ExecutionContext) -> Produced:
        return Produced()


def test_registry_bind_and_get() -> None:
    registry = ExecutorRegistry()
    assert registry.get("API") is None
    executor = _NoopExecutor()
    registry.bind("API", executor)
    assert registry.get("API") is executor
    assert registry.get("SCRIPT") is None


# ---- start ----


async def test_start_rejects_hard_validation_errors(
    rule_adder: Callable[[RuleChecker], None],
) -> None:
    def bad_rule(flow: Flow) -> tuple[ValidationError, ...]:
        return (ValidationError(rule=3, message="反例", node_id="ingress"),)

    rule_adder(bad_rule)
    engine, _ = _engine()
    with pytest.raises(EngineStartError) as excinfo:
        await engine.start(_two_node_flow(), TriggerEvent(endpoint="ingress"))
    assert excinfo.value.errors[0].rule == 3
    assert excinfo.value.errors[0].node_id == "ingress"


async def test_start_rejects_unknown_endpoint() -> None:
    engine, _ = _engine()
    with pytest.raises(EngineStartError):
        await engine.start(_two_node_flow(), TriggerEvent(endpoint="missing"))


async def test_start_rejects_non_ingress_endpoint() -> None:
    engine, _ = _engine()
    with pytest.raises(EngineStartError):
        await engine.start(_two_node_flow(), TriggerEvent(endpoint="egress"))


async def test_start_creates_running_instance() -> None:
    flow = _two_node_flow()
    engine, store = _engine()
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    record = await store.load_instance(iid)
    assert record is not None
    assert record.flow_version == flow.version()
    assert engine.state(iid).status == "running"


async def test_start_instance_id_deterministic() -> None:
    flow = _two_node_flow()
    trigger = TriggerEvent(endpoint="ingress")
    first, _ = _engine()
    second, _ = _engine()
    iid_a = await first.start(flow, trigger)
    iid_b = await second.start(flow, trigger)
    assert iid_a == iid_b


async def test_start_counter_distinguishes_instances() -> None:
    flow = _two_node_flow()
    engine, _ = _engine()
    iid_a = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    iid_b = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert iid_a != iid_b


# ---- state / submit / cancel ----


def test_state_unknown_instance_raises() -> None:
    engine, _ = _engine()
    with pytest.raises(KeyError):
        engine.state("nope")


async def test_submit_unknown_credential_rejected() -> None:
    engine, _ = _engine()
    outcome = await engine.submit("missing:node:1", {"v": 1})
    assert outcome == Rejected(reason="credential_invalid")


async def test_submit_rejects_after_cancel() -> None:
    engine, _ = _engine()
    iid = await engine.start(_two_node_flow(), TriggerEvent(endpoint="ingress"))
    await engine.cancel(iid)
    outcome = await engine.submit(f"{iid}:node:1", {"v": 1})
    assert outcome == Rejected(reason="instance_terminated")


async def test_cancel_unknown_instance_raises() -> None:
    engine, _ = _engine()
    with pytest.raises(KeyError):
        await engine.cancel("nope")


async def test_cancel_is_idempotent_after_terminal() -> None:
    engine, _ = _engine()
    iid = await engine.start(_two_node_flow(), TriggerEvent(endpoint="ingress"))
    await engine.cancel(iid)
    await engine.cancel(iid)
    assert engine.state(iid).status == "cancelled"


async def test_cancel_finalizes_cancelled_terminal_record() -> None:
    engine, store = _engine()
    iid = await engine.start(_two_node_flow(), TriggerEvent(endpoint="ingress"))
    await engine.cancel(iid)
    terminal = store.terminal(iid)
    assert terminal is not None
    assert terminal.outcome == "cancelled"
    assert terminal.unexecuted == ("egress", "egress_error", "egress_timeout", "w")
    kinds = [entry.kind.value for entry in store.log(iid)]
    assert "instance_terminal" in kinds
    # 挂起中取消：终态记录先行落盘，凭证作废日志随后（cancel_instance 顺序）
    assert kinds[-1] == "credential_invalidated"
    assert engine.state(iid).status == "cancelled"


def test_accepted_rejected_shapes() -> None:
    assert Accepted() == Accepted()
    assert Rejected(reason="generation_stale").reason == "generation_stale"
