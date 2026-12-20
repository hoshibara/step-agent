"""官方示例五路径场景集（M2b 任务 6.7；REQ-COL-041、规范 §6.2）。

自建最小流程（八类型节点齐备）驱动五条执行路径：正常 / 查重分支 /
判断节点失败 / 人工超时 / 渲染失败——逐路径断言终态、黑板内容与
执行轨迹。异常与超时出口 reads error（仅跳转激活满足就绪）。
"""

from __future__ import annotations

from stepagent import JsonValue
from stepagent.dsl.flow import Branch, Flow
from stepagent.engine.api import Accepted, Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import Failed, Produced, Routed, Suspended
from tests.support.builders import (
    mk_api,
    mk_egress,
    mk_flow,
    mk_ingress,
    mk_judge_human,
    mk_judge_model,
    mk_router,
    mk_template,
)
from tests.support.fake_executors import ScriptedExecutor, produced, registry_of
from tests.support.memory_store import MemoryStore


def _flow() -> Flow:
    return mk_flow(
        mk_ingress(),
        mk_api("dedup", reads=("request",), writes=("duplicates",), on_failure="egress_error"),
        mk_router(
            "dup_router",
            reads=("duplicates",),
            branches=(Branch(when="duplicates.size > 0", to="egress_dup"),),
            default_to="fetch",
        ),
        mk_api("fetch", reads=("request",), writes=("history",), on_failure="egress_error"),
        mk_judge_model(
            "judge",
            reads=("request", "history"),
            writes=("verdict",),
            on_failure="egress_error",
            retry=2,
        ),
        mk_judge_human(
            "human_review",
            reads=("request", "history", "verdict"),
            writes=("verdict_final",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
            sla_seconds=3600,
        ),
        mk_template(
            "render",
            reads=("request", "verdict_final"),
            writes=("ticket_text",),
            on_failure="egress_error",
        ),
        mk_egress("egress", reads=("ticket_text",)),
        mk_egress("egress_dup", reads=()),
        mk_egress("egress_error", reads=("error", "request")),
        mk_egress("egress_timeout", reads=("error", "request")),
    )


def _engine(
    scripts: dict[str, list[object]],
) -> tuple[Engine, MemoryStore, FixedClock, ScriptedExecutor]:
    executor = ScriptedExecutor(scripts=scripts)  # type: ignore[arg-type]
    store = MemoryStore()
    clock = FixedClock()
    engine = Engine(store=store, registry=registry_of(executor), clock=clock)
    return engine, store, clock, executor


def _detail(value: object) -> dict[str, JsonValue]:
    assert isinstance(value, dict)
    detail: dict[str, JsonValue] = value
    return detail


async def test_path_normal() -> None:
    engine, store, _, executor = _engine(
        {
            "ingress": [produced({"request": {"text": "设备异响"}})],
            "dedup": [produced({"duplicates": []})],
            "fetch": [produced({"history": "上次维修记录"})],
            "judge": [produced({"verdict": {"level": "high", "cause": "轴承磨损"}})],
            "human_review": [Suspended(request={"task": "复核"})],
            "render": [produced({"ticket_text": "工单：轴承磨损"})],
            "egress": [Produced()],
        }
    )
    iid = await engine.start(_flow(), TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "running"
    outcome = await engine.submit(f"{iid}:human_review:1", {"verdict_final": {"ok": True}})
    assert outcome == Accepted()
    assert engine.state(iid).status == "success"
    board = store.board(iid)
    assert board["verdict"] == {"level": "high", "cause": "轴承磨损"}
    assert board["verdict_final"] == {"ok": True}
    assert board["ticket_text"] == "工单：轴承磨损"
    assert executor.calls_of("egress_error") == 0
    terminal = store.terminal(iid)
    assert terminal is not None
    assert terminal.outcome == "success"
    assert terminal.unexecuted == ("egress_dup", "egress_error", "egress_timeout")


async def test_path_dedup_branch() -> None:
    engine, store, _, executor = _engine(
        {
            "ingress": [produced({"request": {"text": "重复提交"}})],
            "dedup": [produced({"duplicates": [{"id": "d1"}]})],
            "dup_router": [Routed(to="egress_dup")],
            "egress_dup": [Produced()],
        }
    )
    iid = await engine.start(_flow(), TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    assert executor.calls_of("egress_dup") == 1
    board = store.board(iid)
    assert "verdict" not in board
    assert "ticket_text" not in board
    assert "verdict_final" not in board


async def test_path_judge_failure() -> None:
    engine, store, _, executor = _engine(
        {
            "ingress": [produced({"request": {"text": "复杂现场"}})],
            "dedup": [produced({"duplicates": []})],
            "fetch": [produced({"history": "h"})],
            "judge": [Failed(code="model_error", message="采样耗尽")],
            "egress_error": [Produced()],
        }
    )
    iid = await engine.start(_flow(), TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "success"
    assert executor.calls_of("egress_error") == 1
    assert executor.calls_of("render") == 0
    assert executor.calls_of("human_review") == 0
    err_snapshot = executor.snapshots[executor.calls.index("egress_error")]
    err = _detail(err_snapshot["error"])
    assert err["failed_node_id"] == "judge"
    assert err["code"] == "model_error"
    assert "error" not in store.board(iid)


async def test_path_human_timeout() -> None:
    engine, store, clock, executor = _engine(
        {
            "ingress": [produced({"request": {"text": "材料不足"}})],
            "dedup": [produced({"duplicates": []})],
            "fetch": [produced({"history": "h"})],
            "judge": [produced({"verdict": {"level": "low"}})],
            "human_review": [Suspended(request={"task": "复核"})],
            "egress_timeout": [Produced()],
        }
    )
    iid = await engine.start(_flow(), TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "running"
    assert executor.calls_of("human_review") == 1
    assert executor.calls_of("render") == 0
    clock.advance(3600 * 1000 + 1)
    await engine.pump()
    assert engine.state(iid).status == "success"
    assert executor.calls_of("egress_timeout") == 1
    timeout_snapshot = executor.snapshots[executor.calls.index("egress_timeout")]
    err = _detail(timeout_snapshot["error"])
    assert err["code"] == "timeout"
    assert err["failed_node_id"] == "human_review"
    assert "verdict_final" not in store.board(iid)
    assert store.board(iid)["verdict"] == {"level": "low"}


async def test_path_render_failure() -> None:
    engine, store, _, executor = _engine(
        {
            "ingress": [produced({"request": {"text": "正常判断"}})],
            "dedup": [produced({"duplicates": []})],
            "fetch": [produced({"history": "h"})],
            "judge": [produced({"verdict": {"level": "high"}})],
            "human_review": [Suspended(request={"task": "复核"})],
            "render": [Failed(code="schema_mismatch", message="模板变量缺失")],
            "egress_error": [Produced()],
        }
    )
    iid = await engine.start(_flow(), TriggerEvent(endpoint="ingress"))
    assert engine.state(iid).status == "running"
    outcome = await engine.submit(f"{iid}:human_review:1", {"verdict_final": {"ok": True}})
    assert outcome == Accepted()
    assert engine.state(iid).status == "success"
    assert executor.calls_of("egress_error") == 1
    assert "ticket_text" not in store.board(iid)
    err_snapshot = executor.snapshots[executor.calls.index("egress_error")]
    err = _detail(err_snapshot["error"])
    assert err["failed_node_id"] == "render"


async def test_all_five_paths_reachable() -> None:
    """五条路径在同一流程定义上全部可达（图先于执行）。"""
    paths = (
        test_path_normal,
        test_path_dedup_branch,
        test_path_judge_failure,
        test_path_human_timeout,
        test_path_render_failure,
    )
    for path in paths:
        await path()
