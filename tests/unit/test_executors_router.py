"""ROUTER 求值选边测试（M4b 任务 10.3；REQ-EXE-080–083）。"""

from __future__ import annotations

import pytest
from tests.support.builders import (
    mk_egress,
    mk_flow,
    mk_ingress,
    mk_judge_model,
    mk_node,
)
from tests.support.fake_executors import produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import Branch
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
    Routed,
)
from stepagent.executors.router import RouterExecutor


def _mk_ctx(
    snapshot: dict[str, JsonValue] | None = None,
    reads: tuple[str, ...] = (),
    branches: tuple[Branch, ...] = (),
    default_to: str | None = "default_node",
    ntype: str = "ROUTER",
    with_impl: bool = False,
    with_writes: bool = False,
    with_timeout: bool = False,
    with_on_failure: bool = False,
) -> ExecutionContext:
    from stepagent.dsl.flow import ScriptImpl

    node = mk_node(
        "r",
        ntype,  # type: ignore[arg-type]
        reads=reads,
        branches=branches,
        default_to=default_to,
        impl=ScriptImpl(runtime="python", entry="scripts/x.py") if with_impl else None,
        writes=("x",) if with_writes else (),
        timeout=5 if with_timeout else None,
        on_failure="egress_error" if with_on_failure else None,
    )
    return ExecutionContext(node=node, snapshot=snapshot or {}, clock=FixedClock())


# ---- 选边语义（REQ-EXE-080/081）----


async def test_first_matching_branch_wins_in_order() -> None:
    ctx = _mk_ctx(
        {"n": 2},
        reads=("n",),
        branches=(Branch(when="n > 1", to="a"), Branch(when="n > 0", to="b")),
    )
    outcome = await RouterExecutor().execute(ctx)
    assert outcome == Routed(to="a")


async def test_no_match_falls_to_default() -> None:
    ctx = _mk_ctx(
        {"n": 1},
        reads=("n",),
        branches=(Branch(when="n > 10", to="a"),),
        default_to="fallback",
    )
    outcome = await RouterExecutor().execute(ctx)
    assert outcome == Routed(to="fallback")


async def test_router_expression_semantics() -> None:
    branches = (
        Branch(when="items.size > 2", to="many"),
        Branch(when="verdict.confidence < 0.7", to="low"),
        Branch(when="exists opt.flag", to="flagged"),
    )
    reads = ("items", "verdict", "opt")

    ctx = _mk_ctx(
        {"items": [1, 2, 3], "verdict": {"confidence": 0.5}}, reads=reads, branches=branches
    )
    assert await RouterExecutor().execute(ctx) == Routed(to="many")

    ctx2 = _mk_ctx(
        {"items": [1], "verdict": {"confidence": 0.5}}, reads=reads, branches=branches
    )
    assert await RouterExecutor().execute(ctx2) == Routed(to="low")

    ctx3 = _mk_ctx(
        {"items": [1], "verdict": {"confidence": 0.9}, "opt": {"flag": True}},
        reads=reads,
        branches=branches,
    )
    assert await RouterExecutor().execute(ctx3) == Routed(to="flagged")

    ctx4 = _mk_ctx(
        {"items": [1], "verdict": {"confidence": 0.9}},
        reads=reads,
        branches=branches,
        default_to="fallback",
    )
    assert await RouterExecutor().execute(ctx4) == Routed(to="fallback")


# ---- 结构防御（加载期规则 4/14 已拒；运行期断言，REQ-EXE-080）----


async def test_rejects_non_router_node() -> None:
    ctx = _mk_ctx(ntype="SCRIPT")
    outcome = await RouterExecutor().execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"with_impl": True},
        {"with_writes": True},
        {"with_timeout": True},
        {"with_on_failure": True},
    ],
)
async def test_rejects_illegal_structure(kwargs: dict[str, bool]) -> None:
    ctx = _mk_ctx(
        with_impl=kwargs.get("with_impl", False),
        with_writes=kwargs.get("with_writes", False),
        with_timeout=kwargs.get("with_timeout", False),
        with_on_failure=kwargs.get("with_on_failure", False),
    )
    outcome = await RouterExecutor().execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


async def test_missing_default_to_is_defensive_failure() -> None:
    ctx = _mk_ctx(reads=("n",), branches=(Branch(when="n > 0", to="a"),), default_to=None)
    outcome = await RouterExecutor().execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


async def test_eval_violation_maps_infra_failure() -> None:
    """快照缺字段触发 ExprEvalError（check 一致性缺陷）→ 统一映射。"""
    ctx = _mk_ctx({}, reads=("n",), branches=(Branch(when="n > 0", to="a"),))
    outcome = await RouterExecutor().execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


# ---- engine 调度闭环（REQ-EXE-083：AI 写入字段驱动业务分支）----


class _AiWritingExecutor:
    """ingress 写触发、JUDGE 位写 AI 结论、其余放行——ROUTER 真实执行。"""

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
        self.calls.append(ctx.node.id)
        if ctx.node.type == "IO_INGRESS":
            return produced({"request": "v"})
        if ctx.node.type == "JUDGE":
            return produced({"verdict": {"low": 0.4}})
        return Produced()


async def test_router_drives_branch_from_written_field() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_judge_model(
            "j", reads=("request",), writes=("verdict",), on_failure="egress_error"
        ),
        mk_node(
            "r",
            "ROUTER",
            reads=("verdict",),
            branches=(Branch(when="exists verdict.low and verdict.low < 0.7", to="human"),),
            default_to="auto",
        ),
        mk_egress("human", reads=("verdict",)),
        mk_egress("auto", reads=("verdict",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = _AiWritingExecutor()
    registry = registry_of(executor)
    registry.bind("ROUTER", RouterExecutor())
    engine = Engine(store=MemoryStore(), registry=registry, clock=FixedClock())
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress", payload={}))
    assert engine.state(iid).status == "success"
    # r 由 RouterExecutor 执行（不记录 calls）；门控语义下 auto 未执行
    # （未选分支不激活——设计 §7"仅沿选中分支传播"）
    assert executor.calls == ["ingress", "j", "human"]
