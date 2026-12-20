"""假执行器基座（M2b 测试；tasks.md 6.7）。

按 node_id 脚本化 outcome 序列驱动调度内核；序列耗尽后回落默认
outcome。调用记录（顺序与快照）供断言：执行序、快照只含声明字段、
error 注入等。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from stepagent import JsonValue
from stepagent.engine.protocol import (
    ExecutionContext,
    Executor,
    ExecutorOutcome,
    ExecutorRegistry,
    Produced,
)
from stepagent.persistence.records import WriteOp

_ALL_TYPES = (
    "IO_INGRESS",
    "IO_EGRESS",
    "IO_WAIT",
    "API",
    "SCRIPT",
    "TEMPLATE",
    "JUDGE",
    "ROUTER",
)


class ScriptedExecutor:
    """脚本化执行器：node_id → outcome 序列；耗尽回落默认。"""

    def __init__(
        self,
        scripts: Mapping[str, Sequence[ExecutorOutcome]] | None = None,
        default: ExecutorOutcome | None = None,
    ) -> None:
        self._scripts = {k: list(v) for k, v in (scripts or {}).items()}
        self._default = default if default is not None else Produced()
        self._counts: dict[str, int] = {}
        self.calls: list[str] = []
        self.snapshots: list[Mapping[str, JsonValue]] = []

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
        self.calls.append(ctx.node.id)
        self.snapshots.append(ctx.snapshot)
        seq = self._scripts.get(ctx.node.id)
        if not seq:
            return self._default
        idx = self._counts.get(ctx.node.id, 0)
        self._counts[ctx.node.id] = idx + 1
        if idx < len(seq):
            return seq[idx]
        return self._default

    def calls_of(self, nid: str) -> int:
        return self.calls.count(nid)


def produced(paths: Mapping[str, JsonValue]) -> Produced:
    """构造 Produced：路径 → 值（按路径字典序确定写入序）。"""
    return Produced(
        writes=tuple(WriteOp(path=p, value=v) for p, v in sorted(paths.items()))
    )


def registry_of(
    executor: Executor, skip: tuple[str, ...] = ()
) -> ExecutorRegistry:
    """全部八类型绑定同一执行器的注册表（脚本按 node_id 区分）。"""
    registry = ExecutorRegistry()
    for node_type in _ALL_TYPES:
        if node_type not in skip:
            registry.bind(node_type, executor)
    return registry
