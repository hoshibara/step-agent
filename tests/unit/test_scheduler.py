"""调度内核测试（M2b 任务 6.2；REQ-ENG-001–004/020、设计 §7）。

单元级直测调度函数（激活不预传播/就绪判定/快照交付/字典序），Engine
级验证执行闭环（直线流程/失败跳转/挂起回填/契约把守/选边）。
"""

from __future__ import annotations

from tests.support.builders import (
    mk_api,
    mk_egress,
    mk_flow,
    mk_ingress,
    mk_judge_human,
    mk_router,
    mk_wait,
)
from tests.support.fake_executors import ScriptedExecutor, produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import Node
from stepagent.engine import scheduler
from stepagent.engine.activation import ErrorContext, FailureCode
from stepagent.engine.api import Accepted, Engine, Rejected, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.instance import Instance
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
    Routed,
    Suspended,
)
from stepagent.persistence.records import InstanceRecord


def _mk_instance(*nodes: Node) -> Instance:
    flow = mk_flow(*nodes)
    record = InstanceRecord(instance_id="iid-1", flow_version="v1")
    return Instance(record, flow)


def _detail(entry: object) -> dict[str, JsonValue]:
    assert isinstance(entry, dict)
    detail: dict[str, JsonValue] = entry
    return detail


def _error(code: FailureCode = "model_error") -> ErrorContext:
    return ErrorContext(failed_node_id="src", code=code, message="boom", occurred_at=5)


# ---- 激活集：事件驱动、不预传播（REQ-ENG-001/002）----


def test_no_preactivation_before_write_event() -> None:
    inst = _mk_instance(
        mk_ingress(),
        mk_api("worker", reads=("request",), writes=("out",)),
        mk_egress("egress", reads=("out",)),
    )
    scheduler.activate_control(inst, "ingress", None)
    assert "worker" not in inst.activation
    assert "egress" not in inst.activation
    scheduler.propagate_write(inst, "ingress", "request")
    assert inst.activation["worker"].kind == "data"
    assert inst.activation["worker"].writer == "ingress"
    assert "egress" not in inst.activation


def test_propagate_ancestor_write_satisfies_descendant_read() -> None:
    inst = _mk_instance(
        mk_api("writer", reads=("request",), writes=("verdict",)),
        mk_egress("reader", reads=("verdict.confidence",)),
    )
    scheduler.propagate_write(inst, "writer", "verdict")
    assert inst.activation["reader"].kind == "data"


def test_propagate_descendant_write_does_not_activate_ancestor_reader() -> None:
    inst = _mk_instance(
        mk_api("writer", reads=("request",), writes=("verdict.confidence",)),
        mk_egress("reader", reads=("verdict",)),
    )
    scheduler.propagate_write(inst, "writer", "verdict.confidence")
    assert "reader" not in inst.activation


# ---- 就绪判定（REQ-ENG-003/004）----


def test_ready_requires_all_reads_written() -> None:
    inst = _mk_instance(
        mk_ingress(),
        mk_api("join_node", reads=("x", "y"), writes=("z",)),
    )
    scheduler.activate_data(inst, "join_node", "writer_x")
    inst.written.add("x")
    assert scheduler.ready_nodes(inst) == []
    inst.written.add("y")
    assert scheduler.ready_nodes(inst) == ["join_node"]


def test_ready_ancestor_write_satisfies_field() -> None:
    inst = _mk_instance(
        mk_egress("reader", reads=("verdict.confidence",)),
    )
    scheduler.activate_data(inst, "reader", "writer")
    inst.written.add("verdict")
    assert scheduler.ready_nodes(inst) == ["reader"]


def test_ready_partial_write_does_not_satisfy_ancestor_read() -> None:
    inst = _mk_instance(
        mk_egress("reader", reads=("verdict",)),
    )
    scheduler.activate_data(inst, "reader", "writer")
    inst.written.add("verdict.confidence")
    assert scheduler.ready_nodes(inst) == []


def test_ready_error_field_only_by_control_activation() -> None:
    inst = _mk_instance(
        mk_egress("err_reader", reads=("error", "request")),
    )
    scheduler.activate_data(inst, "err_reader", "writer")
    inst.written.add("request")
    assert scheduler.ready_nodes(inst) == []
    scheduler.activate_control(inst, "err_reader", _error())
    assert scheduler.ready_nodes(inst) == ["err_reader"]


def test_ready_control_record_with_data_fields_needs_writes() -> None:
    inst = _mk_instance(
        mk_egress("err_reader", reads=("error", "request")),
    )
    scheduler.activate_control(inst, "err_reader", _error())
    assert scheduler.ready_nodes(inst) == []
    inst.written.add("request")
    assert scheduler.ready_nodes(inst) == ["err_reader"]


# ---- 快照交付（REQ-ENG-020）----


def test_snapshot_contains_only_declared_fields() -> None:
    inst = _mk_instance(
        mk_egress("reader", reads=("request",)),
    )
    scheduler.activate_data(inst, "reader", "writer")
    inst.blackboard["request"] = {"text": "hi"}
    inst.blackboard["other"] = {"secret": 1}
    snap = scheduler.build_snapshot(inst, inst.nodes["reader"], inst.activation["reader"])
    assert dict(snap) == {"request": {"text": "hi"}}


def test_snapshot_injects_error_from_activation_record() -> None:
    inst = _mk_instance(
        mk_egress("err_reader", reads=("error", "request")),
    )
    scheduler.activate_control(inst, "err_reader", _error())
    inst.blackboard["request"] = {"text": "hi"}
    snap = scheduler.build_snapshot(inst, inst.nodes["err_reader"], inst.activation["err_reader"])
    injected = _detail(snap["error"])
    assert injected == {
        "failed_node_id": "src",
        "code": "model_error",
        "message": "boom",
        "occurred_at": 5,
    }
    assert "error" not in inst.blackboard


def test_snapshot_no_error_without_control_activation() -> None:
    inst = _mk_instance(
        mk_egress("err_reader", reads=("error", "request")),
    )
    scheduler.activate_data(inst, "err_reader", "writer")
    inst.blackboard["request"] = "v"
    snap = scheduler.build_snapshot(inst, inst.nodes["err_reader"], inst.activation["err_reader"])
    assert "error" not in snap


# ---- 字典序与分区（REQ-DFX-003 实现基础、§2.4.3(d)）----


def test_ready_nodes_sorted_by_node_id() -> None:
    inst = _mk_instance(
        mk_api("z_node", reads=("request",), writes=("z",)),
        mk_api("a_node", reads=("request",), writes=("a",)),
        mk_api("m_node", reads=("request",), writes=("m",)),
    )
    for nid in ("z_node", "a_node", "m_node"):
        scheduler.activate_data(inst, nid, "ingress")
    inst.written.add("request")
    assert scheduler.ready_nodes(inst) == ["a_node", "m_node", "z_node"]


async def test_execution_dispatched_in_lexicographic_order() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("z_node", reads=("request",), writes=("z",), on_failure="egress_error"),
        mk_api("a_node", reads=("request",), writes=("a",), on_failure="egress_error"),
        mk_egress("egress", reads=("a",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": {"text": "hi"}})],
            "z_node": [produced({"z": 1})],
            "a_node": [produced({"a": 2})],
            "egress": [Produced()],
        }
    )
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=FixedClock())
    await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert executor.calls == ["ingress", "a_node", "z_node", "egress"]


async def test_mixed_batch_outcomes_processed_in_lexicographic_order() -> None:
    """混合批（普通节点+出口节点）结果处理按字典序：先落地产出、后建立终态。"""
    flow = mk_flow(
        mk_ingress(),
        mk_api("a", reads=("request",), writes=("a_out",), on_failure="z_egress"),
        mk_egress("z_egress", reads=("request",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "a": [produced({"a_out": 1})],
            "z_egress": [Produced()],
        }
    )
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=FixedClock())
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    board = store.board(iid)
    assert board["a_out"] == 1
    terminal = store.terminal(iid)
    assert terminal is not None
    assert terminal.unexecuted == ()


async def test_instances_are_partitioned() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_egress("egress", reads=("request",)),
    )
    executor = ScriptedExecutor(
        scripts={"ingress": [produced({"request": "v"}), produced({"request": "v"})]}
    )
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=FixedClock())
    iid_a = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    iid_b = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    inst_a = engine._instances[iid_a]
    inst_b = engine._instances[iid_b]
    assert inst_a is not inst_b
    assert inst_a.blackboard == inst_b.blackboard
    assert store.board(iid_a) == store.board(iid_b)


# ---- Engine 级执行闭环 ----


def _engine_with(executor: ScriptedExecutor) -> tuple[Engine, MemoryStore, ScriptedExecutor]:
    store = MemoryStore()
    engine = Engine(store=store, registry=registry_of(executor), clock=FixedClock())
    return engine, store, executor


async def test_straight_line_flow_reaches_success_terminal() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("dedup", reads=("request",), writes=("duplicates",), on_failure="egress_error"),
        mk_egress("egress", reads=("duplicates",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": {"text": "hi"}})],
            "dedup": [produced({"duplicates": [1, 2]})],
            "egress": [Produced()],
        }
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    terminal = store.terminal(iid)
    assert terminal is not None
    assert terminal.outcome == "success"
    assert terminal.unexecuted == ("egress_error",)
    assert store.board(iid) == {"request": {"text": "hi"}, "duplicates": [1, 2]}
    kinds = [e.kind.value for e in store.log(iid)]
    assert kinds[0] == "node_started"
    assert "write_event" in kinds
    assert kinds[-1] == "instance_terminal"


async def test_failure_jump_carries_error_context() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("dedup", reads=("request",), writes=("duplicates",), on_failure="egress_error"),
        mk_egress("egress_error", reads=("error", "request")),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "dedup": [Failed(code="infra_failure", message="下游不可用")],
            "egress_error": [Produced()],
        }
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    jump = next(e for e in store.log(iid) if e.kind.value == "control_jump")
    assert jump.node_id == "dedup"
    jump_detail = _detail(jump.detail)
    assert jump_detail["to"] == "egress_error"
    assert _detail(jump_detail["error"])["code"] == "infra_failure"
    assert _detail(executor.snapshots[-1]["error"])["failed_node_id"] == "dedup"
    assert "error" not in store.board(iid)


async def test_router_selects_branch_only() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_router(
            "pick",
            reads=("request",),
            branches=(),
            default_to="egress",
        ),
        mk_egress("egress", reads=()),
        mk_egress("egress_alt", reads=()),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "pick": [Routed(to="egress_alt")],
            "egress_alt": [Produced()],
        }
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    assert executor.calls_of("egress_alt") == 1
    assert executor.calls_of("egress") == 0
    terminal = store.terminal(iid)
    assert terminal is not None
    assert "egress" in terminal.unexecuted


async def test_suspend_then_submit_lands_and_completes() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_judge_human(
            "review",
            reads=("request",),
            writes=("verdict_final",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
        ),
        mk_egress("egress", reads=("verdict_final",)),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "review": [Suspended(request={"task": "check"})],
            "egress": [Produced()],
        }
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "running"
    cred = store.credential(f"{iid}:review:1")
    assert cred is not None
    assert cred.generation == 1
    outcome = await engine.submit(f"{iid}:review:1", {"verdict_final": {"ok": True}})
    assert outcome == Accepted()
    assert engine.state(iid).status == "success"
    assert store.board(iid)["verdict_final"] == {"ok": True}
    assert store.is_credential_invalidated(f"{iid}:review:1")
    kinds = [e.kind.value for e in store.log(iid)]
    assert "credential_landed" in kinds
    assert "credential_invalidated" in kinds


async def test_submit_rejects_stale_generation() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_judge_human(
            "review",
            reads=("request",),
            writes=("verdict_final",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
        ),
        mk_egress("egress", reads=("verdict_final",)),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "review": [Suspended(request={})],
        }
    )
    engine, _, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    inst = engine._instances[iid]
    scheduler._refresh(inst, "review", None)
    outcome = await engine.submit(f"{iid}:review:1", {"verdict_final": "old"})
    assert outcome == Rejected(reason="generation_stale")


async def test_produced_path_outside_writes_is_schema_mismatch() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("dedup", reads=("request",), writes=("duplicates",), on_failure="egress_error"),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "dedup": [produced({"unrelated": 1})],
            "egress_error": [Produced()],
        }
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    failed = next(e for e in store.log(iid) if e.kind.value == "node_failed")
    assert _detail(failed.detail)["code"] == "schema_mismatch"
    assert "unrelated" not in store.board(iid)


async def test_executor_exception_maps_to_infra_failure() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("dedup", reads=("request",), writes=("duplicates",), on_failure="egress_error"),
        mk_egress("egress_error", reads=("error",)),
    )

    class ExplodingExecutor(ScriptedExecutor):
        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            if ctx.node.id == "dedup":
                raise RuntimeError("内部故障")
            return await super().execute(ctx)

    executor = ExplodingExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "egress_error": [Produced()],
        }
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    failed = next(e for e in store.log(iid) if e.kind.value == "node_failed")
    assert _detail(failed.detail)["code"] == "infra_failure"


async def test_unregistered_executor_is_infra_failure() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_egress("egress", reads=("request",)),
    )
    executor = ScriptedExecutor(scripts={"ingress": [produced({"request": "v"})]})
    store = MemoryStore()
    engine = Engine(
        store=store, registry=registry_of(executor, skip=("IO_EGRESS",)), clock=FixedClock()
    )
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "failure"
    failed = next(e for e in store.log(iid) if e.kind.value == "node_failed")
    assert failed.node_id == "egress"
    assert _detail(failed.detail)["code"] == "infra_failure"


def test_activate_control_act_state_inherits_generation() -> None:
    """act 态重激活继承旧代际（评审 S-2）：refresh 后再跳转不重置为 1。

    前置：susp → refresh（gen2, act 态）→ 第三次跳转命中 act 分支——
    代际若重置为 1，后续凭证 id 与已作废的历史 gen1 凭证冲突，
    generation_stale 防御失效（旧凭证 id 复活为 issued）。
    """
    inst = _mk_instance(
        mk_ingress(),
        mk_wait(
            "w",
            reads=("request",),
            writes=("reply",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
        ),
        mk_egress("egress", reads=("reply",)),
    )
    scheduler.activate_control(inst, "w", None)
    assert inst.activation["w"].generation == 1
    # 模拟挂起 + 同 key 刷新（jump 对 susp 态的 refresh 语义）
    inst.node_state["w"] = "susp"
    assert scheduler.activate_control(inst, "w", None) == "refreshed"
    assert inst.activation["w"].generation == 2
    # 第三次跳转命中 act 分支：继承 gen2，不重置为 1
    assert scheduler.activate_control(inst, "w", None) == "activated"
    assert inst.activation["w"].generation == 2
