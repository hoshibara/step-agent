"""至多一次执行/同 key 刷新/原子裁决/强取消测试（M2b 任务 6.4；REQ-ENG-007–013/104）。

激活记录仅未开始/挂起可更新；执行中/完成后新激活静默失效+告警携带被
丢弃的 error 上下文；挂起中收到新跳转激活 = 同 key 刷新（代际 +1、
SLA 重算、重派执行）；回填与重派/超时由引擎原子裁决——先落地者胜出；
实例级强取消为 CANCELLED 第三终态（凭证全作废）。
"""

from __future__ import annotations

from tests.support.builders import (
    mk_api,
    mk_egress,
    mk_flow,
    mk_ingress,
    mk_wait,
)
from tests.support.fake_executors import ScriptedExecutor, produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent.dsl.flow import Flow, Node
from stepagent.engine import scheduler
from stepagent.engine.activation import ErrorContext
from stepagent.engine.api import Accepted, Engine, Rejected, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.instance import Instance
from stepagent.engine.protocol import Failed, Produced, Suspended
from stepagent.persistence.records import InstanceRecord


def _engine_with(executor: ScriptedExecutor) -> tuple[Engine, MemoryStore]:
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=FixedClock())
    return engine, store


def _mk_instance(*nodes: Node) -> Instance:
    flow = mk_flow(*nodes)
    return Instance(InstanceRecord(instance_id="iid-1", flow_version="v1"), flow)


# ---- 至多一次执行（REQ-ENG-007/009）----


def test_activate_control_drops_for_exec_node() -> None:
    inst = _mk_instance(mk_ingress())
    scheduler.activate_control(inst, "ingress", None)
    inst.node_state["ingress"] = "exec"
    error = ErrorContext("src", "infra_failure", "boom", 1)
    result = scheduler.activate_control(inst, "ingress", error)
    assert result == "dropped"
    assert inst.dropped[0].node_id == "ingress"
    assert inst.dropped[0].error is error


def test_activate_control_drops_for_done_node() -> None:
    inst = _mk_instance(mk_ingress())
    scheduler.activate_control(inst, "ingress", None)
    inst.node_state["ingress"] = "done"
    result = scheduler.activate_control(inst, "ingress", None)
    assert result == "dropped"


async def test_jump_to_completed_node_is_silently_dropped() -> None:
    """跳转目标先于跳转源完成（并行分支）→ 新激活静默失效。

    on_failure 目标不得是跳转源的数据上游（推导图纯 DAG，规则 3），
    故用并行分支 p 先行完成、t2 失败跳 p 表达"跳到已完成节点"。"""
    flow = mk_flow(
        mk_ingress(),
        mk_api("p", reads=("request",), writes=("p_out",), on_failure="egress_error"),
        mk_api("t2", reads=("request",), writes=("t2_out",), on_failure="p"),
        mk_egress("egress", reads=("t2_out",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "p": [produced({"p_out": 1})],
            "t2": [Failed(code="model_error", message="t2 挂了")],
        }
    )
    engine, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    inst = engine._instances[iid]
    assert executor.calls_of("p") == 1
    assert len(inst.dropped) == 1
    assert inst.dropped[0].node_id == "p"
    assert inst.dropped[0].error is not None
    assert inst.dropped[0].error.failed_node_id == "t2"
    assert engine.state(iid).status == "running"


# ---- 同 key 刷新（REQ-ENG-008/104）----


def _refresh_flow() -> Flow:
    return mk_flow(
        mk_ingress(),
        mk_wait(
            "w",
            reads=("request",),
            writes=("reply",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
            sla_seconds=100,
        ),
        mk_api("prep", reads=("request",), writes=("prep_out",), on_failure="egress_error"),
        mk_api("f", reads=("prep_out",), writes=("f_out",), on_failure="w"),
        mk_egress("egress", reads=("reply",)),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )


async def test_suspended_receives_jump_refreshes_credential() -> None:
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "w": [Suspended(request={}), Suspended(request={"gen": 2})],
            "prep": [produced({"prep_out": 1})],
            "f": [Failed(code="infra_failure", message="f 挂了")],
        }
    )
    engine, store = _engine_with(executor)
    iid = await engine.start(_refresh_flow(), TriggerEvent(endpoint="ingress"))
    inst = engine._instances[iid]
    assert engine.state(iid).status == "running"
    old_cid = f"{iid}:w:1"
    new_cid = f"{iid}:w:2"
    assert inst.credentials[old_cid].status == "invalidated"
    assert inst.credentials[old_cid].reason == "refreshed"
    assert inst.credentials[new_cid].status == "issued"
    assert store.is_credential_invalidated(old_cid)
    kinds = [e.kind.value for e in store.log(iid)]
    assert "credential_refreshed" in kinds
    assert executor.calls_of("w") == 2
    refreshed = inst.activation["w"]
    assert refreshed.error is not None
    assert refreshed.error.failed_node_id == "f"
    assert inst.deadlines[new_cid] == 100 * 1000


async def test_stale_submission_rejected_after_refresh() -> None:
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "w": [Suspended(request={}), Suspended(request={})],
            "prep": [produced({"prep_out": 1})],
            "f": [Failed(code="infra_failure", message="f 挂了")],
            "egress": [Produced()],
        }
    )
    engine, store = _engine_with(executor)
    iid = await engine.start(_refresh_flow(), TriggerEvent(endpoint="ingress"))
    outcome = await engine.submit(f"{iid}:w:1", {"reply": "旧代提交"})
    assert outcome == Rejected(reason="generation_stale")
    outcome = await engine.submit(f"{iid}:w:2", {"reply": "新代提交"})
    assert outcome == Accepted()
    assert engine.state(iid).status == "success"
    assert store.board(iid)["reply"] == "新代提交"


# ---- 回填 vs 重派/超时的原子裁决（REQ-ENG-010、§2.4.3(f)）----


async def test_submission_lands_before_jump_wins() -> None:
    """重派前到达的提交有效落地；落地后的跳转激活静默失效。

    f 的跳转目标 w 不得是 f 的数据上游（推导图纯 DAG，规则 3），
    故用双挂起节点：w 先回填落地，f 由 w2 的回填驱动、失败跳已
    完成的 w——激活被丢弃。"""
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
        mk_wait(
            "w2",
            reads=("request",),
            writes=("reply2",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
            sla_seconds=100,
        ),
        mk_api("f", reads=("reply2",), writes=("f_out",), on_failure="w"),
        mk_egress("egress", reads=("f_out",)),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "w": [Suspended(request={})],
            "w2": [Suspended(request={})],
            "f": [Failed(code="infra_failure", message="f 挂了")],
        }
    )
    engine, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "running"
    outcome = await engine.submit(f"{iid}:w:1", {"reply": "先落地"})
    assert outcome == Accepted()
    inst = engine._instances[iid]
    assert inst.node_state["w"] == "done"
    outcome = await engine.submit(f"{iid}:w2:1", {"reply2": "驱动 f"})
    assert outcome == Accepted()
    assert inst.dropped[0].node_id == "w"
    assert engine.state(iid).status == "running"


async def test_timeout_wins_when_pump_runs_first() -> None:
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
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "w": [Suspended(request={})],
            "egress_timeout": [Produced()],
        }
    )
    engine, store = _engine_with(executor)
    clock = FixedClock()
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=clock)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    clock.advance(100 * 1000 + 1)
    await engine.pump()
    assert engine.state(iid).status == "success"
    assert executor.calls_of("egress_timeout") == 1
    outcome = await engine.submit(f"{iid}:w:1", {"reply": "迟到"})
    assert outcome == Rejected(reason="instance_terminated")


async def test_submission_before_pump_beats_timeout() -> None:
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
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "w": [Suspended(request={})],
            "egress": [Produced()],
        }
    )
    clock = FixedClock()
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=clock)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    clock.advance(100 * 1000 + 1)
    outcome = await engine.submit(f"{iid}:w:1", {"reply": "先到"})
    assert outcome == Accepted()
    await engine.pump()
    assert engine.state(iid).status == "success"
    assert executor.calls_of("egress") == 1
    assert executor.calls_of("egress_timeout") == 0


# ---- 实例级强取消（REQ-ENG-013）----


async def test_cancel_while_suspended_revokes_credentials() -> None:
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
    executor = ScriptedExecutor(
        scripts={"ingress": [produced({"request": "v"})], "w": [Suspended(request={})]}
    )
    engine, store = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    await engine.cancel(iid)
    assert engine.state(iid).status == "cancelled"
    terminal = store.terminal(iid)
    assert terminal is not None
    assert terminal.outcome == "cancelled"
    assert terminal.unexecuted == ("egress", "egress_error", "egress_timeout", "w")
    assert store.is_credential_invalidated(f"{iid}:w:1")
    outcome = await engine.submit(f"{iid}:w:1", {"reply": "x"})
    assert outcome == Rejected(reason="instance_terminated")
