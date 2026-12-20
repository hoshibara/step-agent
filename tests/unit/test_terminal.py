"""临界区/终态/on_failure 优先/error 上下文测试（M2b 任务 6.5/6.6）。

出口发送为临界区（终态检查→发送→终态；并行竞态恰一条）；
终态记录先行落盘；on_failure 优先 on_timeout（故障优先于超时）；
error 上下文随激活记录交付、不进黑板、链式注入直接跳转源、多失败源
取最新（REQ-ENG-011/012/014/015–017/101/102）。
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

from stepagent import JsonValue
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import Failed, Produced, Suspended


def _engine_with(executor: ScriptedExecutor) -> tuple[Engine, MemoryStore, FixedClock]:
    store = MemoryStore()
    clock = FixedClock()
    engine = Engine(store=store, registry=registry_of(executor), clock=clock)
    return engine, store, clock


def _detail(value: object) -> dict[str, JsonValue]:
    assert isinstance(value, dict)
    detail: dict[str, JsonValue] = value
    return detail


# ---- 临界区（REQ-ENG-011/012/102）----


async def test_egress_send_failure_without_on_failure_is_failure_terminal() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_egress("egress", reads=("request",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "egress": [Failed(code="infra_failure", message="发送重试耗尽")],
        }
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "failure"
    terminal = store.terminal(iid)
    assert terminal is not None
    assert terminal.outcome == "failure"


async def test_egress_send_failure_with_on_failure_exits_critical_section() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_egress("egress", reads=("request",), on_failure="egress_error"),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "egress": [Failed(code="infra_failure", message="发送重试耗尽")],
            "egress_error": [Produced()],
        }
    )
    engine, _store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    assert executor.calls_of("egress_error") == 1
    err_snapshot = executor.snapshots[executor.calls.index("egress_error")]
    err = _detail(err_snapshot["error"])
    assert err["failed_node_id"] == "egress"


async def test_parallel_egress_race_exactly_one_sent() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("a", reads=("request",), writes=("x",), on_failure="egress_error"),
        mk_api("b", reads=("request",), writes=("y",), on_failure="egress_error"),
        mk_egress("egress_x", reads=("x",)),
        mk_egress("egress_y", reads=("y",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "a": [produced({"x": 1})],
            "b": [produced({"y": 2})],
            "egress_x": [Produced()],
        }
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    assert executor.calls_of("egress_x") == 1
    assert executor.calls_of("egress_y") == 0
    terminal = store.terminal(iid)
    assert terminal is not None
    assert "egress_y" in terminal.unexecuted
    kinds = [e.kind.value for e in store.log(iid)]
    assert kinds.count("instance_terminal") == 1


# ---- 终态先行落盘（REQ-ENG-014）----


async def test_terminal_record_finalized_before_terminal_log() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_egress("egress", reads=("request",)),
    )
    executor = ScriptedExecutor(
        scripts={"ingress": [produced({"request": "v"})], "egress": [Produced()]}
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    kinds = [e.kind.value for e in store.log(iid)]
    assert kinds[-1] == "instance_terminal"
    fin_index = store.calls.index("finalize")
    assert "append_log" in store.calls[fin_index + 1 :]


# ---- on_failure 优先 on_timeout（REQ-ENG-015/016）----


async def test_on_failure_preferred_over_on_timeout() -> None:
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
        mk_api("prep", reads=("request",), writes=("prep_out",), on_failure="egress_error"),
        mk_api("f", reads=("prep_out",), writes=("f_out",), on_failure="w"),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "w": [Suspended(request={}), Failed(code="infra_failure", message="重派失败")],
            "prep": [produced({"prep_out": 1})],
            "f": [Failed(code="infra_failure", message="f 挂了")],
            "egress_error": [Produced()],
        }
    )
    engine, _store, clock = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    clock.advance(10**9)
    await engine.pump()
    assert engine.state(iid).status == "success"
    assert executor.calls_of("egress_error") == 1
    assert executor.calls_of("egress_timeout") == 0


# ---- error 上下文（REQ-ENG-017/101）----


async def test_chained_jump_injects_direct_source_error() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("a", reads=("request",), writes=("a_out",), on_failure="b"),
        mk_api("b", reads=("error", "request"), writes=("b_out",), on_failure="c"),
        mk_api("c", reads=("error", "request"), writes=("c_out",), on_failure="egress_error"),
        mk_egress("egress", reads=("c_out",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "a": [Failed(code="infra_failure", message="a 挂了")],
            "b": [Failed(code="model_error", message="b 挂了")],
            "c": [produced({"c_out": 1})],
            "egress": [Produced()],
        }
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    c_snapshot = executor.snapshots[executor.calls.index("c")]
    err = _detail(c_snapshot["error"])
    assert err["failed_node_id"] == "b"
    assert err["code"] == "model_error"
    assert "error" not in store.board(iid)


async def test_multiple_failure_sources_latest_error_wins() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("a", reads=("request",), writes=("a_out",), on_failure="t"),
        mk_api("d", reads=("request",), writes=("d_out",), on_failure="t"),
        mk_api("t", reads=("error", "request"), writes=("t_out",), on_failure="egress_error"),
        mk_egress("egress", reads=("t_out",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "a": [Failed(code="infra_failure", message="a 挂了")],
            "d": [Failed(code="model_error", message="d 挂了")],
            "t": [produced({"t_out": 1})],
            "egress": [Produced()],
        }
    )
    engine, _store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    t_snapshot = executor.snapshots[executor.calls.index("t")]
    err = _detail(t_snapshot["error"])
    assert err["failed_node_id"] == "d"
    assert err["code"] == "model_error"


async def test_error_never_written_to_blackboard() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_api("a", reads=("request",), writes=("a_out",), on_failure="egress_error"),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": "v"})],
            "a": [Failed(code="infra_failure", message="a 挂了")],
            "egress_error": [Produced()],
        }
    )
    engine, store, _ = _engine_with(executor)
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    board = store.board(iid)
    assert "error" not in board
    assert set(board.keys()) == {"request"}
