"""ROUTER 求值选边（REQ-EXE-080–083；设计 §6.9）。

纯计算节点：按 branches[].when 顺序求值选边，无匹配走 default_to →
``Routed(to)``。表达式复用 dsl/expr（parse_expr → eval_expr）——加载期
已静态校验（引用 ⊆ reads、optional 守卫），运行期不存在分支失败
（REQ-EXE-081）；eval 的 ``ExprEvalError`` 是编程错误信号（check 与
schema 一致性缺陷），经基座统一映射 infra_failure 防御，非业务失败
通道。

无 impl、无 writes、无 timeout、无失败语义——结构上加载期已拒
（dsl/loader），运行期断言防御（违反即 infra_failure，不静默继续）。
分支必须是图上预先声明的有限边：AI 写入的字段可被 ROUTER 读取用于
业务分支（REQ-EXE-083），但选边目标来自 branches/default_to 的声明值，
运行期不做动态路由。
"""

from __future__ import annotations

from stepagent.dsl.expr.eval import eval_expr
from stepagent.dsl.expr.parse import parse_expr
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Routed,
)
from stepagent.executors.base import BaseExecutor


class RouterExecutor(BaseExecutor):
    """ROUTER 执行器：branches 顺序求值 → default_to 兜底 → Routed(to)。"""

    async def run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        node = ctx.node
        # 结构防御（加载期规则 4/14 已拒；运行期违反即装配缺陷）
        if node.type != "ROUTER":
            return Failed("infra_failure", f"节点 {node.id} 类型 {node.type} 非 ROUTER")
        if node.impl is not None:
            return Failed("infra_failure", f"节点 {node.id} 不应携带 impl")
        if node.writes:
            return Failed("infra_failure", f"节点 {node.id} 不应声明 writes")
        if node.timeout is not None:
            return Failed("infra_failure", f"节点 {node.id} 不应声明 timeout")
        if node.on_failure is not None:
            return Failed("infra_failure", f"节点 {node.id} 无失败语义，不应声明 on_failure")
        if node.default_to is None:
            return Failed("infra_failure", f"节点 {node.id} 缺少 default_to")
        for branch in node.branches:
            if eval_expr(parse_expr(branch.when), ctx.snapshot):
                return Routed(to=branch.to)
        return Routed(to=node.default_to)
