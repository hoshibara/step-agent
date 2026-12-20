"""崩溃恢复逐字节一致测试（M3 任务 8.3；REQ-COL-063、REQ-DFX-005）。

挂起期间并行写入 + 崩溃（中途新建 Engine）+ 恢复 → 断言并行写入未被
快照覆盖（REQ-PST-002）且黑板终态与执行日志和单机连续执行逐字节一致
（规范化序列化比对）。
"""

from __future__ import annotations

import json

from stepagent import JsonValue
from stepagent.dsl.flow import Flow
from stepagent.engine.api import Accepted, Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import Produced, Suspended
from tests.support.builders import (
    mk_api,
    mk_egress,
    mk_flow,
    mk_ingress,
    mk_judge_human,
)
from tests.support.fake_executors import ScriptedExecutor, produced, registry_of
from tests.support.memory_store import MemoryStore


def _normalize(data: object) -> str:
    return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _flow() -> Flow:
    return mk_flow(
        mk_ingress(),
        mk_judge_human(
            "review",
            reads=("request",),
            writes=("verdict_final",),
            on_timeout="egress_timeout",
            on_failure="egress_error",
            sla_seconds=3600,
        ),
        mk_api("side", reads=("request",), writes=("side_out",), on_failure="egress_error"),
        mk_egress("egress", reads=("verdict_final",)),
        mk_egress("egress_timeout", reads=("error",)),
        mk_egress("egress_error", reads=("error",)),
    )


def _snapshot(store: MemoryStore, iid: str) -> tuple[str, str]:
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


async def test_crash_recovery_byte_identical_with_continuous_run() -> None:
    """连续执行 vs 中途新建 Engine 恢复：黑板终态与日志逐字节一致。"""
    flow = _flow()

    # 连续执行基准
    store_a = MemoryStore()
    executor_a = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": {"text": "现场材料"}})],
            "review": [Suspended(request={"task": "复核"})],
            "side": [produced({"side_out": "并行取证"})],
            "egress": [Produced()],
        }
    )
    engine_a = Engine(store=store_a, registry=registry_of(executor_a), clock=FixedClock())
    iid = await engine_a.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine_a.state(iid).status == "running"
    outcome = await engine_a.submit(f"{iid}:review:1", {"verdict_final": {"ok": True}})
    assert outcome == Accepted()
    assert engine_a.state(iid).status == "success"
    board_a, log_a = _snapshot(store_a, iid)

    # 崩溃恢复：跑到挂起（并行写入已落盘）→ 新建 Engine 恢复 → 回填
    store_b = MemoryStore()
    executor_b = ScriptedExecutor(
        scripts={
            "ingress": [produced({"request": {"text": "现场材料"}})],
            "review": [Suspended(request={"task": "复核"})],
            "side": [produced({"side_out": "并行取证"})],
        }
    )
    engine_b = Engine(store=store_b, registry=registry_of(executor_b), clock=FixedClock())
    iid_b = await engine_b.start(flow, TriggerEvent(endpoint="ingress"))
    assert engine_b.state(iid_b).status == "running"
    assert store_b.board(iid_b)["side_out"] == "并行取证"

    # 崩溃：丢弃 engine_b（内存调度状态丢失），仅保留 store_b
    del engine_b

    executor_c = ScriptedExecutor(scripts={"egress": [Produced()]})
    engine_c = Engine(store=store_b, registry=registry_of(executor_c), clock=FixedClock())
    recovered = await engine_c.recover()
    assert recovered == (iid_b,)
    assert engine_c.state(iid_b).status == "running"
    outcome = await engine_c.submit(f"{iid_b}:review:1", {"verdict_final": {"ok": True}})
    assert outcome == Accepted()
    assert engine_c.state(iid_b).status == "success"
    board_b, log_b = _snapshot(store_b, iid_b)

    # 逐字节一致：黑板终态（含挂起期间并行写入，未被覆盖）与执行日志
    assert board_b == board_a
    assert log_b == log_a
    assert '"side_out"' in board_b
