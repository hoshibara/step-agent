"""崩溃恢复测试（M3b 任务 8.1/8.2；REQ-ENG-018/019、REQ-PST-002）。

日志重放重建激活集与隔离标记、写入表、凭证状态；快照不回填不覆盖
挂起期间并行分支的写入（REQ-PST-002 高危点——黑板是唯一事实源）；
幂等节点安全重放、非幂等凭 node_started 跳过；已终态实例跳过；
恢复后 submit 继续流程（SLA 自恢复时刻重算）。
"""

from __future__ import annotations

import pytest
from tests.support.builders import (
    mk_api,
    mk_egress,
    mk_flow,
    mk_ingress,
    mk_node,
    mk_wait,
)
from tests.support.fake_executors import ScriptedExecutor, produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.engine.api import Accepted, Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import Produced, Suspended
from stepagent.persistence.records import (
    CredentialRecord,
    InstanceRecord,
    LogEntry,
    LogKind,
)


def _engine_with(
    executor: ScriptedExecutor, store: MemoryStore, clock: FixedClock
) -> Engine:
    return Engine(store=store, registry=registry_of(executor), clock=clock)


def _detail(value: object) -> dict[str, JsonValue]:
    assert isinstance(value, dict)
    detail: dict[str, JsonValue] = value
    return detail


async def test_recover_rebuilds_state_and_submit_continues() -> None:
    """挂起中崩溃 → 新 Engine 恢复 → 凭证对账 → submit 继续到终态。"""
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
    first = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "w": [Suspended(request={})],
        }
    )
    store = MemoryStore()
    clock = FixedClock()
    engine = _engine_with(first, store, clock)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "running"

    second = ScriptedExecutor(scripts={"egress": [Produced()]})
    recovered_engine = _engine_with(second, store, clock)
    recovered = await recovered_engine.recover()
    assert recovered == (iid,)
    assert recovered_engine.state(iid).status == "running"
    outcome = await recovered_engine.submit(f"{iid}:w:1", {"reply": "恢复后回填"})
    assert outcome == Accepted()
    assert recovered_engine.state(iid).status == "success"
    assert store.board(iid)["reply"] == "恢复后回填"


async def test_recover_preserves_parallel_writes_during_suspension() -> None:
    """REQ-PST-002：挂起期间并行分支写入，恢复后不被覆盖（黑板唯一事实源）。"""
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
        mk_api("side", reads=("request",), writes=("side_out",), on_failure="egress_error"),
        mk_egress("egress", reads=("reply",)),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )
    first = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "w": [Suspended(request={})],
            "side": [produced({"side_out": "并行结果"})],
        }
    )
    store = MemoryStore()
    clock = FixedClock()
    engine = _engine_with(first, store, clock)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert store.board(iid)["side_out"] == "并行结果"

    second = ScriptedExecutor(scripts={"egress": [Produced()]})
    recovered_engine = _engine_with(second, store, clock)
    await recovered_engine.recover()
    outcome = await recovered_engine.submit(f"{iid}:w:1", {"reply": "r"})
    assert outcome == Accepted()
    board = store.board(iid)
    assert board["side_out"] == "并行结果"
    assert board["reply"] == "r"
    assert recovered_engine.state(iid).status == "success"


async def test_recover_skips_terminal_instances() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_egress("egress", reads=("request",)),
    )
    executor = ScriptedExecutor(
        scripts={"ingress": [produced({"request": "v"})], "egress": [Produced()]}
    )
    store = MemoryStore()
    clock = FixedClock()
    engine = _engine_with(executor, store, clock)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    recovered_engine = _engine_with(ScriptedExecutor(), store, clock)
    assert await recovered_engine.recover() == ()


async def test_idempotent_node_replayed_after_crash_window() -> None:
    """幂等节点崩溃窗口（started 无 completed）→ 恢复后安全重放。"""
    flow = mk_flow(
        mk_ingress(),
        mk_node(
            "a",
            "SCRIPT",
            reads=("request",),
            writes=("a_out",),
            idempotent=True,
        ),
        mk_egress("egress", reads=("a_out",)),
    )
    store = MemoryStore()
    clock = FixedClock()
    await store.save_flow(flow)
    await store.create_instance(
        InstanceRecord(instance_id="iid-x", flow_version=flow.version())
    )
    await store.write_blackboard("iid-x", (produced({"request": "v"})).writes)
    await store.append_log(
        "iid-x", LogEntry(LogKind.WRITE_EVENT, "ingress", {"path": "request"}, 0)
    )
    await store.append_log("iid-x", LogEntry(LogKind.NODE_STARTED, "a", None, 0))

    executor = ScriptedExecutor(
        scripts={"a": [produced({"a_out": 1})], "egress": [Produced()]}
    )
    engine = _engine_with(executor, store, clock)
    recovered = await engine.recover()
    assert recovered == ("iid-x",)
    assert engine.state("iid-x").status == "success"
    assert executor.calls_of("a") == 1
    assert store.board("iid-x")["a_out"] == 1


async def test_non_idempotent_node_skipped_after_crash_window() -> None:
    """非幂等节点崩溃窗口 → 凭 node_started 跳过不重放（人工介入兜底）。"""
    flow = mk_flow(
        mk_ingress(),
        mk_node(
            "a",
            "API",
            reads=("request",),
            writes=("a_out",),
            idempotent=False,
        ),
        mk_egress("egress", reads=("a_out",)),
    )
    store = MemoryStore()
    clock = FixedClock()
    await store.save_flow(flow)
    await store.create_instance(
        InstanceRecord(instance_id="iid-y", flow_version=flow.version())
    )
    await store.write_blackboard("iid-y", (produced({"request": "v"})).writes)
    await store.append_log(
        "iid-y", LogEntry(LogKind.WRITE_EVENT, "ingress", {"path": "request"}, 0)
    )
    await store.append_log("iid-y", LogEntry(LogKind.NODE_STARTED, "a", None, 0))

    executor = ScriptedExecutor(scripts={"a": [produced({"a_out": 1})]})
    engine = _engine_with(executor, store, clock)
    recovered = await engine.recover()
    assert recovered == ("iid-y",)
    assert executor.calls_of("a") == 0
    inst = engine._instances["iid-y"]
    assert any("非幂等节点 a" in w for w in inst.warnings)
    assert engine.state("iid-y").status == "running"


async def test_recover_rebuilds_isolation_from_control_jump() -> None:
    """control_jump 重放：隔离撤销与目标激活重建（与原执行同构）。"""
    flow = mk_flow(
        mk_ingress(),
        mk_api("s", reads=("request",), writes=("s_out",), on_failure="egress_error"),
        mk_api("x", reads=("request", "s_out"), writes=("x_out",)),
        mk_egress("egress_error", reads=("error",)),
    )
    store = MemoryStore()
    clock = FixedClock()
    await store.save_flow(flow)
    await store.create_instance(
        InstanceRecord(instance_id="iid-z", flow_version=flow.version())
    )
    await store.write_blackboard("iid-z", (produced({"request": "v"})).writes)
    await store.append_log(
        "iid-z", LogEntry(LogKind.WRITE_EVENT, "ingress", {"path": "request"}, 0)
    )
    await store.append_log(
        "iid-z",
        LogEntry(
            LogKind.NODE_FAILED, "s", {"code": "infra_failure", "message": "boom"}, 1
        ),
    )
    await store.append_log(
        "iid-z",
        LogEntry(
            LogKind.CONTROL_JUMP,
            "s",
            {
                "to": "egress_error",
                "error": {
                    "failed_node_id": "s",
                    "code": "infra_failure",
                    "message": "boom",
                    "occurred_at": 1,
                },
            },
            1,
        ),
    )

    executor = ScriptedExecutor(scripts={"egress_error": [Produced()]})
    engine = _engine_with(executor, store, clock)
    recovered = await engine.recover()
    assert recovered == ("iid-z",)
    inst = engine._instances["iid-z"]
    assert "x" not in inst.activation
    assert "s" in inst.terminated
    assert inst.activation["egress_error"].kind == "control"
    assert engine.state("iid-z").status == "success"


async def test_recover_refresh_window_redispatches() -> None:
    """刷新窗口崩溃（refreshed 无新 issued）→ 恢复后重派执行。"""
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
        InstanceRecord(instance_id="iid-r", flow_version=flow.version())
    )
    await store.write_blackboard("iid-r", (produced({"request": "v"})).writes)
    await store.append_log(
        "iid-r", LogEntry(LogKind.WRITE_EVENT, "ingress", {"path": "request"}, 0)
    )
    await store.append_log(
        "iid-r", LogEntry(LogKind.NODE_SUSPENDED, "w", {"credential_id": "iid-r:w:1"}, 0)
    )
    await store.append_log(
        "iid-r",
        LogEntry(
            LogKind.CREDENTIAL_ISSUED,
            "w",
            {"credential_id": "iid-r:w:1", "generation": 1},
            0,
        ),
    )
    await store.save_credential(
        CredentialRecord(
            credential_id="iid-r:w:1", instance_id="iid-r", node_id="w", generation=1
        )
    )
    await store.append_log(
        "iid-r",
        LogEntry(
            LogKind.CONTROL_JUMP,
            "f",
            {"to": "w", "error": None},
            1,
        ),
    )
    await store.append_log(
        "iid-r",
        LogEntry(
            LogKind.CREDENTIAL_INVALIDATED,
            "w",
            {"credential_id": "iid-r:w:1", "reason": "refreshed"},
            1,
        ),
    )
    await store.append_log(
        "iid-r",
        LogEntry(
            LogKind.CREDENTIAL_REFRESHED,
            "w",
            {"credential_id": "iid-r:w:2", "generation": 2},
            1,
        ),
    )

    executor = ScriptedExecutor(
        scripts={"w": [Suspended(request={})], "egress": [Produced()]}
    )
    engine = _engine_with(executor, store, clock)
    recovered = await engine.recover()
    assert recovered == ("iid-r",)
    inst = engine._instances["iid-r"]
    assert executor.calls_of("w") == 1
    assert inst.credentials["iid-r:w:2"].status == "issued"
    outcome = await engine.submit("iid-r:w:2", {"reply": "新代"})
    assert outcome == Accepted()
    assert engine.state("iid-r").status == "success"


async def test_recovered_sla_restarts_from_recovery_time() -> None:
    """恢复后 SLA 自恢复时刻重算：推进时钟 → pump → 超时出口。"""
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
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )
    first = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "w": [Suspended(request={})],
        }
    )
    store = MemoryStore()
    clock = FixedClock()
    engine = _engine_with(first, store, clock)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    clock.advance(10**7)

    second = ScriptedExecutor(scripts={"egress_timeout": [Produced()]})
    recovered_engine = _engine_with(second, store, clock)
    await recovered_engine.recover()
    assert recovered_engine.state(iid).status == "running"
    clock.advance(100 * 1000 + 1)
    await recovered_engine.pump()
    assert recovered_engine.state(iid).status == "success"
    assert second.calls_of("egress_timeout") == 1


async def test_ingress_crash_window_fails_terminal() -> None:
    """ingress 崩溃窗口（载荷不可重取）→ 恢复不重放，实例失败终态（评审 S-1）。"""
    flow = mk_flow(mk_ingress(), mk_egress("egress", reads=("request",)))
    store = MemoryStore()
    clock = FixedClock()
    await store.save_flow(flow)
    await store.create_instance(
        InstanceRecord(instance_id="iid-g", flow_version=flow.version())
    )
    await store.append_log("iid-g", LogEntry(LogKind.NODE_STARTED, "ingress", None, 0))

    executor = ScriptedExecutor(scripts={"ingress": [produced({"request": "v"})]})
    engine = _engine_with(executor, store, clock)
    recovered = await engine.recover()
    assert recovered == ()
    assert executor.calls_of("ingress") == 0
    # 终态落盘但已终态实例不进引擎内存（与"已终态跳过恢复"同构）
    with pytest.raises(KeyError):
        engine.state("iid-g")
    terminal = store.terminal("iid-g")
    assert terminal is not None
    assert terminal.outcome == "failure"
    # ingress 记为 fail（已收束），下游 egress 保持未执行
    assert terminal.unexecuted == ("egress",)
