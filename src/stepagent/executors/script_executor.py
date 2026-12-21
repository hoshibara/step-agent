"""SCRIPT 执行器（REQ-EXE-050–053；设计 §6.6）。

沙箱原语（script.py/_wrapper.py：unshare+seccomp、fail-closed 探测）
之上的执行器组装：构造注入探测结果、子进程 runner 与宿主环境（全部
可替换——测试脚本化，无真实子进程）。执行语义：

- fail-closed（Tech-Design §2.4.3(i)）：探测不可用即拒绝执行——沙箱
  约束不可静默放松，探测原因进入失败消息；
- args 求值（黑板字段路径导航）：任一未命中 → schema_mismatch（reads
  承诺与实际快照不符，与 API params 同语义）；
- 脚本路径逃逸 scripts_root / runtime 无解释器 → infra_failure；
- 输入经 stdin 传 JSON（args 求值产物），结果从 stdout 读 JSON：
  非零退出码 → infra_failure（REQ-EXE-053）；stdout 非合法 JSON →
  schema_mismatch（REQ-EXE-053）；顶层字段与 writes 不一致 →
  schema_mismatch（REQ-EXE-052 字面语义：stdout JSON 字段名 = writes
  路径名，单/多 writes 同一规则）；
- 超时（NodeBase.timeout，缺省 _DEFAULT_SCRIPT_TIMEOUT 硬上限）杀
  进程树 → Failed(timeout)；超时等待为真实事件循环时限（非
  ctx.clock 时间戳取值——时钟注入约定针对时间戳来源，不约束 IO 超时）。

时间与环境确定性（REQ-EXE-051）豁免（2026-12-20 用户决策，与
REQ-DFX-006 默认信任策略同源）：沙箱放行时钟/随机源系统调用，脚本可
读时钟与随机源——确定性交脚本作者自律；env 白名单默认空为唯一框架级
环境隔离（细节见 script.py 模块 docstring）。
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from stepagent import JsonValue
from stepagent.dsl.flow import Node, ScriptImpl
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.base import BaseExecutor
from stepagent.executors.script import (
    _DEFAULT_SCRIPT_TIMEOUT,
    SandboxProbe,
    build_sandbox_argv,
    evaluate_args,
    probe_sandbox,
    resolve_script_path,
    runtime_argv_for,
    sandbox_env,
)
from stepagent.persistence.records import WriteOp


@dataclass(frozen=True)
class RunResult:
    """子进程运行结果（returncode/stdout/stderr）。"""

    returncode: int
    stdout: str
    stderr: str


class SubprocessRunner(Protocol):
    """子进程运行协议（组合根默认 asyncio 实现，测试注入假实现）。"""

    async def run(
        self, argv: tuple[str, ...], *, stdin: str, timeout_seconds: float
    ) -> RunResult: ...


class AsyncioSubprocessRunner:
    """默认 runner：asyncio 子进程 + 超时杀进程（命名空间随 init 终止）。"""

    async def run(
        self, argv: tuple[str, ...], *, stdin: str, timeout_seconds: float
    ) -> RunResult:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(stdin.encode("utf-8")), timeout=timeout_seconds
            )
        except TimeoutError:
            proc.kill()
            await proc.wait()
            raise
        assert proc.returncode is not None
        return RunResult(
            returncode=proc.returncode,
            stdout=stdout.decode("utf-8", errors="replace"),
            stderr=stderr.decode("utf-8", errors="replace"),
        )


class ScriptExecutor(BaseExecutor):
    """SCRIPT 执行器：args 求值 → 沙箱子进程 → stdout JSON 挂载落点。"""

    def __init__(
        self,
        scripts_root: Path,
        *,
        probe: SandboxProbe | None = None,
        runner: SubprocessRunner | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        self._scripts_root = scripts_root
        # fail-closed 决策依据在构造时探测一次并缓存（结果不随执行漂移）
        self._probe = probe if probe is not None else probe_sandbox()
        self._runner = runner if runner is not None else AsyncioSubprocessRunner()
        self._environ: Mapping[str, str] = (
            dict(os.environ) if environ is None else dict(environ)
        )

    async def run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        node = ctx.node
        if node.type != "SCRIPT":
            return Failed("infra_failure", f"节点 {node.id} 类型 {node.type} 非 SCRIPT")
        impl = node.impl
        if not isinstance(impl, ScriptImpl):
            return Failed("infra_failure", f"节点 {node.id} impl 非 ScriptImpl")
        if not self._probe.available:
            return Failed(
                "infra_failure",
                f"节点 {node.id} 沙箱不可用，拒绝执行（fail-closed）: {self._probe.reason}",
            )
        args = evaluate_args(impl, ctx.snapshot)
        if args is None:
            return Failed(
                "schema_mismatch", f"节点 {node.id} args 表达式未命中快照"
            )
        script_path = resolve_script_path(self._scripts_root, impl.entry)
        if script_path is None:
            return Failed(
                "infra_failure",
                f"节点 {node.id} 脚本路径缺失或逃逸 scripts_root: {impl.entry}",
            )
        runtime_argv = runtime_argv_for(impl, str(script_path))
        if runtime_argv is None:
            return Failed(
                "infra_failure",
                f"节点 {node.id} runtime 解释器不可得: {impl.runtime}",
            )
        argv = build_sandbox_argv(runtime_argv, sandbox_env(impl.env_whitelist, self._environ))
        timeout_seconds = float(
            node.timeout if node.timeout is not None else _DEFAULT_SCRIPT_TIMEOUT
        )
        try:
            result = await self._runner.run(
                argv, stdin=json.dumps(args, ensure_ascii=False), timeout_seconds=timeout_seconds
            )
        except TimeoutError:
            return Failed("timeout", f"节点 {node.id} 脚本执行超时（已杀进程树）")
        if result.returncode != 0:
            detail = result.stderr.strip() or f"rc={result.returncode}"
            return Failed("infra_failure", f"节点 {node.id} 脚本非零退出: {detail}")
        try:
            parsed: JsonValue = json.loads(result.stdout)
        except ValueError as exc:
            return Failed(
                "schema_mismatch", f"节点 {node.id} stdout 非合法 JSON: {exc}"
            )
        return self._writes(node, parsed)

    def _writes(self, node: Node, parsed: JsonValue) -> ExecutorOutcome:
        """stdout JSON 顶层字段与 writes 一一对应（REQ-EXE-052 字面语义）。"""
        if not isinstance(parsed, dict) or set(parsed.keys()) != set(node.writes):
            return Failed(
                "schema_mismatch",
                f"节点 {node.id} stdout JSON 顶层字段与 writes 声明不一致",
            )
        return Produced(
            writes=tuple(WriteOp(path=p, value=parsed[p]) for p in node.writes)
        )
