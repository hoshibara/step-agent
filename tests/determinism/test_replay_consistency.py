"""确定性重放测试（M2b 任务 6.9；REQ-DFX-003/004、REQ-COL-042）。

同一 Flow + 同一输入序列执行 N=3 次：黑板终态与执行日志做规范化序列化
（json.dumps sort_keys + 紧凑分隔符）后逐字节比对——调度遍历按
node_id 字典序是其实现基础。全部时间经 FixedClock 编排、禁随机
（conftest 毒化）。
"""

from __future__ import annotations

import json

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


def _normalize(data: object) -> str:
    """规范化序列化（§2.9 约定 3）：键排序消除 dict 插入序差异。"""
    return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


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
            reads=("history",),
            writes=("verdict",),
            on_failure="egress_error",
            retry=2,
        ),
        mk_judge_human(
            "human_review",
            reads=("verdict",),
            writes=("verdict_final",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
            sla_seconds=3600,
        ),
        mk_template(
            "render",
            reads=("verdict_final",),
            writes=("ticket_text",),
            on_failure="egress_error",
        ),
        mk_egress("egress", reads=("ticket_text",)),
        mk_egress("egress_dup", reads=()),
        mk_egress("egress_error", reads=("error", "request")),
        mk_egress("egress_timeout", reads=("error", "request")),
    )


def _scripts() -> dict[str, list[object]]:
    return {
        "ingress": [produced({"request": {"text": "设备异响"}})],
        "dedup": [produced({"duplicates": []})],
        "dup_router": [Routed(to="fetch")],
        "fetch": [produced({"history": "上次维修记录"})],
        "judge": [produced({"verdict": {"level": "high"}})],
        "human_review": [Suspended(request={"task": "复核"})],
        "render": [produced({"ticket_text": "工单内容"})],
        "egress": [Produced()],
    }


async def _run_once() -> tuple[str, str]:
    executor = ScriptedExecutor(scripts=_scripts())  # type: ignore[arg-type]
    store = MemoryStore()
    clock = FixedClock()
    engine = Engine(store=store, registry=registry_of(executor), clock=clock)
    iid = await engine.start(_flow(), TriggerEvent(endpoint="ingress"))
    outcome = await engine.submit(f"{iid}:human_review:1", {"verdict_final": {"ok": True}})
    assert outcome == Accepted()
    board: dict[str, JsonValue] = store.board(iid)
    log: list[dict[str, object]] = [
        {
            "seq": e.seq,
            "kind": e.kind.value,
            "node": e.node_id,
            "detail": e.detail,
            "at": e.at,
        }
        for e in store.log(iid)
    ]
    return _normalize(board), _normalize(log)


async def test_replay_three_times_byte_identical() -> None:
    first_board, first_log = await _run_once()
    for _ in range(2):
        board, log = await _run_once()
        assert board == first_board
        assert log == first_log


async def test_timeout_path_replay_identical() -> None:
    """超时路径（pump 驱动）同样逐字节一致。"""

    async def run_once() -> tuple[str, str]:
        executor = ScriptedExecutor(
            scripts={
                "ingress": [produced({"request": "v"})],
                "dedup": [produced({"duplicates": []})],
                "dup_router": [Routed(to="fetch")],
                "fetch": [produced({"history": "h"})],
                "judge": [produced({"verdict": {"level": "low"}})],
                "human_review": [Suspended(request={})],
                "egress_timeout": [Produced()],
            }
        )
        store = MemoryStore()
        clock = FixedClock()
        engine = Engine(store=store, registry=registry_of(executor), clock=clock)
        iid = await engine.start(_flow(), TriggerEvent(endpoint="ingress"))
        clock.advance(3600 * 1000 + 1)
        await engine.pump()
        assert engine.state(iid).status == "success"
        board: dict[str, JsonValue] = store.board(iid)
        log: list[dict[str, object]] = [
            {
                "seq": e.seq,
                "kind": e.kind.value,
                "node": e.node_id,
                "detail": e.detail,
                "at": e.at,
            }
            for e in store.log(iid)
        ]
        return _normalize(board), _normalize(log)

    first_board, first_log = await run_once()
    for _ in range(2):
        board, log = await run_once()
        assert board == first_board
        assert log == first_log


async def test_failure_path_replay_identical() -> None:
    """失败链路径（含隔离撤销）同样逐字节一致。"""

    async def run_once() -> tuple[str, str]:
        executor = ScriptedExecutor(
            scripts={
                "ingress": [produced({"request": "v"})],
                "dedup": [produced({"duplicates": []})],
                "dup_router": [Routed(to="fetch")],
                "fetch": [Failed(code="infra_failure", message="取数失败")],
                "egress_error": [Produced()],
            }
        )
        store = MemoryStore()
        engine = Engine(store=store, registry=registry_of(executor), clock=FixedClock())
        iid = await engine.start(_flow(), TriggerEvent(endpoint="ingress"))
        assert engine.state(iid).status == "success"
        board: dict[str, JsonValue] = store.board(iid)
        log: list[dict[str, object]] = [
            {
                "seq": e.seq,
                "kind": e.kind.value,
                "node": e.node_id,
                "detail": e.detail,
                "at": e.at,
            }
            for e in store.log(iid)
        ]
        return _normalize(board), _normalize(log)

    first_board, first_log = await run_once()
    for _ in range(2):
        board, log = await run_once()
        assert board == first_board
        assert log == first_log
