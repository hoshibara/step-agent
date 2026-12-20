"""SCRIPT 执行器测试（M4b；REQ-EXE-050–053）。

沙箱原语之上执行器组装的语义测试：FakeRunner 脚本化子进程结果（无
真实子进程）、探测结果注入（fail-closed 决策）、args 求值与超时映射、
stdout JSON 挂载落点（顶层字段与 writes 一致）、env 白名单与 argv 组装、
调度闭环。真实沙箱链路见 test_executors_script.py（skipif 无权限环境）。
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path

from tests.support.builders import mk_egress, mk_flow, mk_ingress, mk_node
from tests.support.fake_executors import produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import Node, ScriptImpl
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.script import SandboxProbe
from stepagent.executors.script_executor import (
    RunResult,
    ScriptExecutor,
)

_OK_PROBE = SandboxProbe(available=True, reason="")
_BAD_PROBE = SandboxProbe(available=False, reason="unshare 不存在——无法建立隔离命名空间")


class FakeRunner:
    """脚本化 runner：预置 RunResult/TimeoutError 序列，记录调用供断言。"""

    def __init__(self, outcomes: Sequence[RunResult | Exception]) -> None:
        self._outcomes: list[RunResult | Exception] = list(outcomes)
        self.calls: list[tuple[tuple[str, ...], str, float]] = []

    async def run(
        self, argv: tuple[str, ...], *, stdin: str, timeout_seconds: float
    ) -> RunResult:
        self.calls.append((argv, stdin, timeout_seconds))
        if not self._outcomes:
            raise AssertionError("runner 序列耗尽——测试编排与调用数不符")
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome




def _node(timeout: int | None = 30, entry: str = "scripts/validate.py") -> Node:
    return mk_node(
        "validate",
        "SCRIPT",
        reads=("request",),
        writes=("validation",),
        timeout=timeout,
        idempotent=True,
        on_failure="egress_error",
        impl=ScriptImpl(
            runtime="python",
            entry=entry,
            args={"text": "request.text"},
            env_whitelist=(),
        ),
    )


async def _exec(
    snapshot: dict[str, JsonValue],
    runner: FakeRunner,
    node: Node,
    *,
    probe: SandboxProbe = _OK_PROBE,
) -> ExecutorOutcome:
    ctx = ExecutionContext(node=node, snapshot=snapshot, clock=FixedClock())
    executor = ScriptExecutor(
        Path("/tmp/sandbox-root"),
        probe=probe,
        runner=runner,
        environ={"SECRET": "leak", "LANG": "C"},
    )
    return await executor.execute(ctx)


# ---- 正常执行与挂载落点（REQ-EXE-050/052）----


async def test_stdout_fields_match_writes_produces() -> None:
    runner = FakeRunner([RunResult(returncode=0, stdout='{"validation": {"ok": true}}', stderr="")])
    outcome = await _exec({"request": {"text": "hi"}}, runner, _node())
    assert isinstance(outcome, Produced)
    assert outcome.writes[0].path == "validation"
    assert outcome.writes[0].value == {"ok": True}
    argv, stdin, timeout = runner.calls[0]
    assert argv[:7] == (
        "unshare",
        "--net",
        "--mount",
        "--pid",
        "--fork",
        "--propagation",
        "private",
    )
    config = json.loads(argv[-1])
    assert config["runtime_argv"][0].endswith("python3")
    assert config["env"] == {"PATH": "/usr/local/bin:/usr/bin:/bin"}  # 白名单默认空
    assert json.loads(stdin) == {"text": "hi"}
    assert timeout == 30.0


async def test_timeout_defaults_and_declaration() -> None:
    runner = FakeRunner([RunResult(returncode=0, stdout='{"validation": null}', stderr="")])
    await _exec({"request": {"text": "hi"}}, runner, _node(timeout=None))
    assert runner.calls[0][2] == 60.0  # 未声明 timeout → 硬编码上限


# ---- fail-closed 与输入侧失败（不触达 runner）----


async def test_probe_unavailable_rejects_execution() -> None:
    runner = FakeRunner([])
    outcome = await _exec({"request": {"text": "hi"}}, runner, _node(), probe=_BAD_PROBE)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "fail-closed" in outcome.message
    assert "unshare" in outcome.message
    assert runner.calls == []


async def test_args_missing_maps_schema_mismatch() -> None:
    runner = FakeRunner([])
    outcome = await _exec({}, runner, _node())
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert runner.calls == []


async def test_entry_escape_maps_infra_failure() -> None:
    runner = FakeRunner([])
    outcome = await _exec({"request": {"text": "hi"}}, runner, _node(entry="../outside.py"))
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert runner.calls == []


# ---- 输出侧失败（REQ-EXE-052/053 与超时）----


async def test_nonzero_exit_maps_infra_failure() -> None:
    runner = FakeRunner([RunResult(returncode=1, stdout="", stderr="boom")])
    outcome = await _exec({"request": {"text": "hi"}}, runner, _node())
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "boom" in outcome.message


async def test_non_json_stdout_maps_schema_mismatch() -> None:
    runner = FakeRunner([RunResult(returncode=0, stdout="not-json", stderr="")])
    outcome = await _exec({"request": {"text": "hi"}}, runner, _node())
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"


async def test_fields_mismatch_writes_maps_schema_mismatch() -> None:
    runner = FakeRunner([RunResult(returncode=0, stdout='{"other": 1}', stderr="")])
    outcome = await _exec({"request": {"text": "hi"}}, runner, _node())
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert "与 writes 声明不一致" in outcome.message


async def test_runner_timeout_maps_timeout_code() -> None:
    runner = FakeRunner([TimeoutError()])
    outcome = await _exec({"request": {"text": "hi"}}, runner, _node())
    assert isinstance(outcome, Failed)
    assert outcome.code == "timeout"
    assert "已杀进程树" in outcome.message


# ---- 结构防御 ----


async def test_wrong_node_type_maps_infra_failure() -> None:
    ctx = ExecutionContext(node=mk_ingress(), snapshot={}, clock=FixedClock())
    executor = ScriptExecutor(
        Path("/tmp/sandbox-root"), probe=_OK_PROBE, runner=FakeRunner([])
    )
    outcome = await executor.execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


# ---- 调度闭环：SCRIPT 产出落黑板 + 实例 success----


async def test_engine_pipeline_script_produced_lands() -> None:
    class _Pipeline:
        def __init__(self, script: ScriptExecutor) -> None:
            self._script = script
            self.calls: list[str] = []

        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            self.calls.append(ctx.node.id)
            if ctx.node.type == "IO_INGRESS":
                return produced({"request": {"text": "hi"}})
            if ctx.node.type == "SCRIPT":
                return await self._script.execute(ctx)
            return Produced()

    node = mk_node(
        "validate",
        "SCRIPT",
        reads=("request",),
        writes=("validation",),
        timeout=30,
        idempotent=True,
        on_failure="egress_error",
        impl=ScriptImpl(
            runtime="python",
            entry="scripts/validate.py",
            args={"text": "request.text"},
        ),
    )
    flow = mk_flow(
        mk_ingress(),
        node,
        mk_egress("egress_main", reads=("validation",), target="channel://static"),
        mk_egress("egress_error", reads=("error",)),
    )
    pipeline = _Pipeline(
        ScriptExecutor(
            Path("/tmp/sandbox-root"),
            probe=_OK_PROBE,
            runner=FakeRunner(
                [RunResult(returncode=0, stdout='{"validation": {"ok": true}}', stderr="")]
            ),
        )
    )
    engine = Engine(
        store=MemoryStore(), registry=registry_of(pipeline), clock=FixedClock()
    )
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress", payload={}))
    assert engine.state(iid).status == "success"
    board = engine._store.board(iid)  # type: ignore[attr-defined]
    assert board["validation"] == {"ok": True}
    assert pipeline.calls == ["ingress", "validate", "egress_main"]
