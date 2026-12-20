"""IO_INGRESS 执行器（REQ-EXE-010；设计 §6.2）。

mapping 投影：快照键 = impl.mapping 左值（engine build_snapshot 已按
左值从触发载荷导航交付——Tech-Design §2.5.2(4b)），执行器按左值字面
取值 → 右值黑板路径落 WriteOp。语义要点：

- 左值缺失（触发载荷不含声明的消息字段）→ schema_mismatch：
  input_schema 承诺与实际载荷不符（合规载荷已在渠道 Guard 层过
  input_schema，运行期到达即承诺被破坏，保守映射失败码）；
- 右值未被 writes 覆盖属装配缺陷 → schema_mismatch（与 engine 契约
  把守同码，前缀匹配语义 is_ancestor）；
- dedup_key 由渠道层求值去重（REQ-EXE-011——执行器不感知重复触发，
  引擎凭证与实例天然幂等隔离）；
- 收不到 = 流程不启动，不存在执行失败（设计 §6.2）——本执行器无
  channel 依赖（触发事件已由渠道经 engine.start 转交）。
"""

from __future__ import annotations

from stepagent import JsonValue
from stepagent.dsl.flow import IngressImpl
from stepagent.dsl.path import is_ancestor
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.base import BaseExecutor
from stepagent.persistence.records import WriteOp


class IngressExecutor(BaseExecutor):
    """IO_INGRESS 执行器：mapping 左值取值 → 右值黑板路径投影。"""

    async def run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        node = ctx.node
        if node.type != "IO_INGRESS":
            return Failed("infra_failure", f"节点 {node.id} 类型 {node.type} 非 IO_INGRESS")
        impl = node.impl
        if not isinstance(impl, IngressImpl):
            return Failed("infra_failure", f"节点 {node.id} impl 非 IngressImpl")
        for board_path in impl.mapping.values():
            if not any(is_ancestor(declared, board_path) for declared in node.writes):
                return Failed(
                    "schema_mismatch",
                    f"节点 {node.id} 映射目标 {board_path!r} 未被 writes 声明覆盖",
                )
        writes: list[WriteOp] = []
        for msg_field, board_path in impl.mapping.items():
            # 快照键 = mapping 左值原文（engine 交付语义），字面访问不做路径导航
            if msg_field not in ctx.snapshot:
                return Failed(
                    "schema_mismatch",
                    f"节点 {node.id} 触发载荷不含声明的消息字段 {msg_field!r}",
                )
            value: JsonValue = ctx.snapshot[msg_field]
            writes.append(WriteOp(path=board_path, value=value))
        return Produced(writes=tuple(writes))
