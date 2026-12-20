"""跳转即隔离与复活测试（M2b 任务 6.3；REQ-ENG-005/006、设计 §7/§9）。

隔离解除的是"等待"不是"许可"：跳转撤销仅因等待跳转源产出而数据激活
的记录（按字段依赖精确判定）；控制激活记录保留；复活无特殊分支——
修复节点补写等待字段后，写入事件传播自然触发下游重新激活执行。
"""

from __future__ import annotations

from tests.support.builders import (
    mk_api,
    mk_egress,
    mk_flow,
    mk_ingress,
)
from tests.support.fake_executors import ScriptedExecutor, produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent.dsl.flow import Node
from stepagent.engine import scheduler
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.instance import Instance
from stepagent.engine.protocol import Failed, Produced
from stepagent.persistence.records import InstanceRecord


def _mk_instance(*nodes: Node) -> Instance:
    flow = mk_flow(*nodes)
    return Instance(InstanceRecord(instance_id="iid-1", flow_version="v1"), flow)


def test_quarantine_drops_data_activation_waiting_on_source() -> None:
    inst = _mk_instance(
        mk_ingress(),
        mk_api("s", reads=("request",), writes=("s_out",)),
        mk_api("x", reads=("request", "s_out"), writes=("x_out",)),
    )
    scheduler.activate_data(inst, "s", "ingress")
    scheduler.activate_data(inst, "x", "ingress")
    inst.written.add("request")
    assert "x" in inst.activation
    dropped = scheduler.quarantine(inst, inst.nodes["s"])
    assert dropped == ("x",)
    assert "x" not in inst.activation
    assert inst.node_state["x"] == "inact"
    assert "s" in inst.activation


def test_quarantine_keeps_satisfied_fields() -> None:
    inst = _mk_instance(
        mk_ingress(),
        mk_api("s", reads=("request",), writes=("s_out",)),
        mk_api("x", reads=("s_out",), writes=("x_out",)),
    )
    scheduler.activate_data(inst, "x", "s")
    inst.written.add("s_out")
    dropped = scheduler.quarantine(inst, inst.nodes["s"])
    assert dropped == ()
    assert "x" in inst.activation


def test_quarantine_keeps_control_activation() -> None:
    inst = _mk_instance(
        mk_ingress(),
        mk_api("s", reads=("request",), writes=("s_out",)),
        mk_api("x", reads=("error", "s_out"), writes=("x_out",)),
    )
    from stepagent.engine.activation import ErrorContext

    scheduler.activate_control(
        inst, "x", ErrorContext("s", "infra_failure", "boom", 1)
    )
    inst.written.add("request")
    dropped = scheduler.quarantine(inst, inst.nodes["s"])
    assert dropped == ()
    assert inst.activation["x"].kind == "control"


async def test_jump_isolates_waiting_downstream() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("s", reads=("request",), writes=("s_out",), on_failure="egress_error"),
        mk_api("x", reads=("s_out",), writes=("x_out",), on_failure="egress_error"),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "s": [Failed(code="infra_failure", message="下游不可用")],
            "egress_error": [Produced()],
        }
    )
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=FixedClock())
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    assert executor.calls_of("x") == 0
    assert "s_out" not in store.board(iid)
    inst = engine._instances[iid]
    assert "x" not in inst.activation
    assert "s" in inst.terminated


async def test_quarantine_precise_other_writer_unaffected() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("s", reads=("request",), writes=("s_out",), on_failure="fallback"),
        mk_api("c", reads=("request",), writes=("c_out",), on_failure="egress_error"),
        mk_api("y", reads=("c_out",), writes=("y_out",), on_failure="egress_error"),
        mk_api("fallback", reads=("error",), writes=("fallback_out",), on_failure="egress_error"),
        mk_egress("egress", reads=("y_out",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "s": [Failed(code="infra_failure", message="boom")],
            "c": [produced({"c_out": 1})],
            "y": [produced({"y_out": 2})],
            "fallback": [produced({"fallback_out": "f"})],
            "egress": [Produced()],
        }
    )
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=FixedClock())
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    assert executor.calls_of("y") == 1
    assert store.board(iid)["y_out"] == 2
    assert "y" in engine._instances[iid].activation


async def test_revival_via_repair_write() -> None:
    """A 失败 → 修复节点补写前置事实 → 下游 B 继续执行（复活无特殊分支）。"""
    flow = mk_flow(
        mk_ingress(),
        mk_api("a", reads=("request",), writes=("session_ready",), on_failure="fix"),
        mk_api("fix", reads=("error",), writes=("session_ready",), on_failure="egress_error"),
        mk_api("b", reads=("session_ready",), writes=("b_out",), on_failure="egress_error"),
        mk_egress("egress", reads=("b_out",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "a": [Failed(code="infra_failure", message="会话建立失败")],
            "fix": [produced({"session_ready": True})],
            "b": [produced({"b_out": "done"})],
            "egress": [Produced()],
        }
    )
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=FixedClock())
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    assert executor.calls_of("fix") == 1
    assert executor.calls_of("b") == 1
    assert executor.calls_of("egress") == 1
    board = store.board(iid)
    assert board["session_ready"] is True
    assert board["b_out"] == "done"
    fix_snapshot = executor.snapshots[executor.calls.index("fix")]
    fix_error = fix_snapshot["error"]
    assert isinstance(fix_error, dict)
    assert fix_error["failed_node_id"] == "a"
