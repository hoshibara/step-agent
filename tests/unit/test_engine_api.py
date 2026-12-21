"""engine API 契约测试（M2b 任务 6.1；Tech-Design §2.5.2(3)(4)）。

覆盖：四态 outcome 与上下文的不可变契约、Clock 注入、Registry 绑定、
start 强制硬校验与触发端点拒绝、实例创建落盘与确定性 id、submit/cancel
的拒收与终态路径、state 只读查询。
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Iterator, Mapping

import pytest
from tests.support.builders import mk_egress, mk_flow, mk_ingress, mk_node, mk_wait
from tests.support.fake_executors import ScriptedExecutor, produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import Flow, IngressImpl
from stepagent.engine.api import (
    Accepted,
    Engine,
    EngineStartError,
    ExecutionContext,
    ExecutorOutcome,
    ExecutorRegistry,
    Failed,
    Produced,
    Rejected,
    Routed,
    Suspended,
    TriggerEvent,
)
from stepagent.engine.clock import FixedClock, SystemClock
from stepagent.persistence.api import Store
from stepagent.persistence.records import (
    CredentialRecord,
    InstanceRecord,
    LogEntry,
    LogKind,
    WriteOp,
)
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


async def test_submit_mount_mismatch_rejected_and_retryable() -> None:
    """回填顶层键与 writes 挂载不对应 → 引擎拒收（schema_mismatch）：
    凭证保持有效可修正重提、节点状态不动、无失败跳转——闭合
    "报成功实际失败"缝隙（A4）。"""
    flow = mk_flow(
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
    executor = ScriptedExecutor(
        scripts={"ingress": [produced({"request": "v"})], "w": [Suspended(request={})]}
    )
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=FixedClock())
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress", payload={}))
    outcome = await engine.submit(f"{iid}:w:1", {"ghost": 1})
    assert outcome == Rejected(reason="schema_mismatch")
    assert engine.state(iid).status == "running"
    assert not [e for e in store.log(iid) if e.kind == LogKind.NODE_FAILED]
    assert not [e for e in store.log(iid) if e.kind == LogKind.CREDENTIAL_LANDED]
    retry = await engine.submit(f"{iid}:w:1", {"reply": "ok"})
    assert isinstance(retry, Accepted)

# ---- 执行器上下文协议支撑（M4b 前置；REQ-EXE-010/075）----


def test_execution_context_defaults_compatible() -> None:
    """新字段带默认值——旧构造点（node/snapshot/clock）保持兼容。"""
    ctx = ExecutionContext(node=mk_ingress(), snapshot={}, clock=FixedClock())
    assert ctx.instance_id == ""
    assert ctx.generation == 1


class _SnapshotRecorder(ScriptedExecutor):
    """记录各节点收到的快照（IO_INGRESS mapping 求值输入验证）。"""

    def __init__(self) -> None:
        super().__init__()
        self.ingress_snapshots: dict[str, dict[str, JsonValue]] = {}

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
        self.ingress_snapshots[ctx.node.id] = dict(ctx.snapshot)
        self.calls.append(ctx.node.id)
        return Produced()


async def _start_with_recorder(
    flow: Flow,
    executor: ScriptedExecutor,
    payload: Mapping[str, JsonValue],
    endpoint: str = "ingress",
) -> tuple[str, Store]:
    registry = ExecutorRegistry()
    for node_type in (
        "IO_INGRESS", "IO_EGRESS", "IO_WAIT", "API", "SCRIPT", "TEMPLATE", "JUDGE", "ROUTER"
    ):
        registry.bind(node_type, executor)
    engine = Engine(store=MemoryStore(), registry=registry, clock=FixedClock())
    iid = await engine.start(flow, TriggerEvent(endpoint=endpoint, payload=payload))
    return iid, engine._store


async def test_ingress_snapshot_delivers_mapping_left_values() -> None:
    """IO_INGRESS 快照 = impl.mapping 左值从触发载荷导航的字段（多端点互不掺杂）。"""
    flow = mk_flow(mk_ingress("ingress"), mk_egress("egress", reads=("request",)))
    executor = _SnapshotRecorder()
    await _start_with_recorder(
        flow, executor, {"msg": {"body": "hi", "from": "u1"}}
    )
    assert executor.ingress_snapshots["ingress"] == {"msg.body": "hi"}


async def test_ingress_snapshot_skips_missing_left_values() -> None:
    """载荷缺失的左值路径不交付（null 值与缺失可区分——已存在即交付）。"""
    flow = mk_flow(mk_ingress("ingress"), mk_egress("egress", reads=("request",)))
    executor = _SnapshotRecorder()
    await _start_with_recorder(flow, executor, {"msg": {"body": None}})
    assert executor.ingress_snapshots["ingress"] == {"msg.body": None}


async def test_context_delivers_instance_id_and_generation() -> None:
    """挂起执行器凭 ctx 构造确定性凭证 id（与 handle_suspended 签发同源）。"""
    captured: dict[str, str] = {}

    class Capturer(ScriptedExecutor):
        def __init__(self) -> None:
            super().__init__(
                scripts={"ingress": [produced({"request": "v"})], "w": [Suspended(request={})]}
            )

        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            if ctx.node.type == "IO_WAIT":
                captured["instance_id"] = ctx.instance_id
                captured["generation"] = str(ctx.generation)
                captured["node_id"] = ctx.node.id
            return await super().execute(ctx)

    flow = mk_flow(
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
    iid, store = await _start_with_recorder(flow, Capturer(), {})
    assert captured["instance_id"] == iid
    assert captured["generation"] == "1"
    creds = await store.load_credentials(iid)
    assert any(c.credential_id == f"{iid}:w:1" for c in creds)


async def test_ingress_snapshot_escaped_left_value() -> None:
    """转义左值（\\. 还原字面点段）按字面键导航载荷（评审 S-3①）。"""
    node = mk_node(
        "ingress",
        "IO_INGRESS",
        writes=("request",),
        impl=IngressImpl(
            channel="channel://t",
            input_schema="schema://in",
            mapping={"msg\\.body": "request.text"},
        ),
    )
    flow = mk_flow(node, mk_egress("egress", reads=("request",)))
    executor = _SnapshotRecorder()
    await _start_with_recorder(flow, executor, {"msg.body": "hi"})
    assert executor.ingress_snapshots["ingress"] == {"msg\\.body": "hi"}


async def test_multi_endpoint_ingress_no_cross_contamination() -> None:
    """多端点互不掺杂：触发其一，另一端点不执行（评审 S-3③）。"""
    first = mk_node(
        "in_a",
        "IO_INGRESS",
        writes=("request",),
        impl=IngressImpl(
            channel="channel://t", input_schema="schema://in", mapping={"msg.body": "request.text"}
        ),
    )
    second = mk_node(
        "in_b",
        "IO_INGRESS",
        writes=("other",),
        impl=IngressImpl(
            channel="event://t",
            input_schema="schema://in",
            mapping={"msg.body": "other.text"},
        ),
    )
    flow = mk_flow(
        first,
        second,
        mk_egress("egress", reads=("request",)),
        mk_egress("egress_b", reads=("other",)),
    )
    executor = _SnapshotRecorder()
    await _start_with_recorder(flow, executor, {"msg": {"body": "hi"}}, endpoint="in_a")
    assert executor.ingress_snapshots["in_a"] == {"msg.body": "hi"}
    assert "in_b" not in executor.ingress_snapshots


async def test_refresh_redispatch_delivers_generation_2() -> None:
    """同 key 刷新后重派：ctx.generation 与签发凭证代际同源（评审 S-3②/S-2 回归）。"""
    flow = mk_flow(
        mk_ingress(),
        mk_wait(
            "w",
            reads=("request",),
            writes=("reply",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
            sla_seconds=100,
        ),
        mk_egress("egress", reads=("reply",)),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )
    store = MemoryStore()
    clock = FixedClock()
    await store.save_flow(flow)
    await store.create_instance(
        InstanceRecord(instance_id="iid-gen", flow_version=flow.version())
    )
    await store.write_blackboard("iid-gen", (produced({"request": "v"})).writes)
    await store.append_log(
        "iid-gen", LogEntry(LogKind.WRITE_EVENT, "ingress", {"path": "request"}, 0)
    )
    await store.append_log(
        "iid-gen", LogEntry(LogKind.NODE_SUSPENDED, "w", {"credential_id": "iid-gen:w:1"}, 0)
    )
    await store.append_log(
        "iid-gen",
        LogEntry(
            LogKind.CREDENTIAL_ISSUED, "w", {"credential_id": "iid-gen:w:1", "generation": 1}, 0
        ),
    )
    await store.save_credential(
        CredentialRecord(
            credential_id="iid-gen:w:1", instance_id="iid-gen", node_id="w", generation=1
        )
    )
    await store.append_log(
        "iid-gen", LogEntry(LogKind.CONTROL_JUMP, "f", {"to": "w", "error": None}, 1)
    )
    await store.append_log(
        "iid-gen",
        LogEntry(
            LogKind.CREDENTIAL_INVALIDATED,
            "w",
            {"credential_id": "iid-gen:w:1", "reason": "refreshed"},
            1,
        ),
    )
    await store.append_log(
        "iid-gen",
        LogEntry(
            LogKind.CREDENTIAL_REFRESHED,
            "w",
            {"credential_id": "iid-gen:w:2", "generation": 2},
            1,
        )
    )

    captured: dict[str, str] = {}

    class Capturer(ScriptedExecutor):
        def __init__(self) -> None:
            super().__init__(scripts={"w": [Suspended(request={})], "egress": [Produced()]})

        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            if ctx.node.type == "IO_WAIT":
                captured["generation"] = str(ctx.generation)
                captured["instance_id"] = ctx.instance_id
            return await super().execute(ctx)

    engine = Engine(store=store, registry=registry_of(Capturer()), clock=clock)
    await engine.recover()
    assert captured == {"generation": "2", "instance_id": "iid-gen"}
    assert engine.state("iid-gen").status == "running"
