"""IO_EGRESS 执行器（REQ-EXE-020/021；设计 §6.3）。

reads 快照 → template 渲染（render_mustache strict=True——出站变量
缺失 = 模板与数据不匹配，映射 schema_mismatch，与 TEMPLATE 同码）→
target 解析 → 注入渠道 send → 三态处理：

- delivered → Produced()（engine 终态检查 + 发出的临界区语义由调度
  层保障：出口节点串行执行，实例级"仅一条出口消息"由引擎裁决）；
- exhausted / unsupported_dedup（渠道层内部重试耗尽/不支持去重）→
  Failed(infra_failure)——由 engine 决策 on_failure 或失败终态
  （REQ-EXE-021：IO_EGRESS 不声明 on_failure 时发送耗尽即失败终态）；
- send 异常（渠道实现崩溃）→ Failed(infra_failure)，同上交 engine 决策。

target 解析（接收方表达式）：外部引用（含 ``://`` 的 scheme 形式）
原样透传由渠道解析；否则黑板字段路径导航（接收方 = 流程运行时的
动态事实）——缺失或非字符串 → schema_mismatch。
"""

from __future__ import annotations

from collections.abc import Mapping

from stepagent.dsl.errors import ValidationError
from stepagent.dsl.flow import EgressImpl
from stepagent.dsl.refs import parse_ref
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.base import MissingField, snapshot_lookup
from stepagent.executors.io_port import Channel, OutboundMessage
from stepagent.executors.template import TemplateRenderError, render_mustache


class EgressExecutor:
    """IO_EGRESS 执行器：渲染 → target 解析 → 渠道发送 → 三态处理。"""

    def __init__(self, channel: Channel, templates: Mapping[str, str]) -> None:
        self._channel = channel
        self._templates: Mapping[str, str] = dict(templates)

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
        node = ctx.node
        if node.type != "IO_EGRESS":
            return Failed("infra_failure", f"节点 {node.id} 类型 {node.type} 非 IO_EGRESS")
        impl = node.impl
        if not isinstance(impl, EgressImpl):
            return Failed("infra_failure", f"节点 {node.id} impl 非 EgressImpl")
        body = self._render(ctx, impl.template)
        if isinstance(body, Failed):
            return body
        target = self._resolve_target(ctx, impl.target)
        if isinstance(target, Failed):
            return target
        try:
            result = await self._channel.send(OutboundMessage(target=target, body=body))
        except Exception as exc:
            return Failed(
                "infra_failure",
                f"节点 {node.id} 消息发送失败: {type(exc).__name__}: {exc}",
            )
        if result == "delivered":
            return Produced()
        return Failed(
            "infra_failure",
            f"节点 {node.id} 消息发送未投递: {result}（渠道层重试耗尽或不支持去重）",
        )

    def _render(self, ctx: ExecutionContext, template_ref: str) -> str | Failed:
        try:
            ref = parse_ref(template_ref)
        except ValidationError as exc:
            return Failed("infra_failure", f"节点 {ctx.node.id} 模板引用非法: {exc}")
        text = self._templates.get(ref.name)
        if text is None:
            return Failed(
                "infra_failure", f"节点 {ctx.node.id} 模板资产缺失: {template_ref}"
            )
        try:
            return render_mustache(text, ctx.snapshot, strict=True)
        except TemplateRenderError as exc:
            return Failed(
                "schema_mismatch", f"节点 {ctx.node.id} 出站模板变量缺失: {exc}"
            )

    def _resolve_target(self, ctx: ExecutionContext, target_expr: str) -> str | Failed:
        if "://" in target_expr:
            return target_expr
        value = snapshot_lookup(ctx.snapshot, target_expr)
        if isinstance(value, MissingField) or not isinstance(value, str):
            return Failed(
                "schema_mismatch",
                f"节点 {ctx.node.id} 接收方表达式 {target_expr!r} 未命中快照或非字符串",
            )
        return value
