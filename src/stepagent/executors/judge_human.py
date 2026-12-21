"""JUDGE(backend=human) 执行器（REQ-EXE-074/075；设计 §6.8）。

人就是 AI 的一个特殊 backend（引擎眼里同构）：读 reads 声明的字段 →
按 task_schema 组装材料 → 经注入渠道（io_port.Channel 协议）派发挂起
任务 → Suspended(request=materials)；外部回复经渠道 Guard 过
decision_schema 后由 ``Engine.submit`` 落黑板——执行器不感知回填。

派发材料与凭证地址同源（协议已扩展 ctx.instance_id/generation）：
credential_id = ``{instance_id}:{node_id}:{generation}``，与
handle_suspended 签发的凭证 id 逐字节一致（渠道回复经凭证路由）。

assignee 解析（REQ-EXE-074）：外部引用（含 ``://`` 的 scheme 形式，
如 role://support-lead）原样透传由渠道解析；否则按黑板字段路径导航
（处理人 = 流程运行时的动态事实）——缺失或非字符串 → schema_mismatch
（reads 承诺与实际快照不符）。

基础设施错误（channel.dispatch 异常）→ Failed(infra_failure)（
REQ-EXE-075 派发失败走 on_failure）；SLA 未声明透传 None（策略
human_sla_default 由引擎裁决，执行器不持有策略）。
"""

from __future__ import annotations

from stepagent import JsonValue
from stepagent.dsl.flow import JudgeHumanImpl
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Suspended,
)
from stepagent.executors.base import MissingField, snapshot_lookup
from stepagent.executors.io_port import Channel, TaskPayload


class JudgeHumanExecutor:
    """JUDGE(human) 执行器：组装材料 → 渠道派发 → 挂起请求。"""

    def __init__(self, channel: Channel) -> None:
        self._channel = channel

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
        node = ctx.node
        if node.type != "JUDGE":
            return Failed("infra_failure", f"节点 {node.id} 类型 {node.type} 非 JUDGE")
        impl = node.impl
        if not isinstance(impl, JudgeHumanImpl):
            return Failed(
                "infra_failure", f"节点 {node.id} impl 非 JudgeHumanImpl（backend=human）"
            )
        assignee = self._resolve_assignee(ctx, impl.assignee)
        if isinstance(assignee, Failed):
            return assignee
        credential_id = f"{ctx.instance_id}:{node.id}:{ctx.generation}"
        # decision_schema 随材料交付（设计 §6.8：decision 界面按
        # decision_schema 渲染，表单层据此拦截不合规提交）——与 IO_WAIT
        # 的 question_schema 同构，渠道层无须旁路读取流程声明。
        materials: dict[str, JsonValue] = {
            "instance_id": ctx.instance_id,
            "node_id": node.id,
            "generation": ctx.generation,
            "credential_id": credential_id,
            "assignee": assignee,
            "task_schema": impl.task_schema,
            "decision_schema": impl.decision_schema,
            "inputs": dict(ctx.snapshot),
        }
        task = TaskPayload(
            credential_id=credential_id,
            node_id=node.id,
            title=node.title,
            materials=materials,
            sla_seconds=impl.sla_seconds,
        )
        try:
            await self._channel.dispatch(task)
        except Exception as exc:
            return Failed(
                "infra_failure",
                f"节点 {node.id} 任务派发失败: {type(exc).__name__}: {exc}",
            )
        return Suspended(request=materials)

    def _resolve_assignee(self, ctx: ExecutionContext, assignee: str) -> str | Failed:
        """外部引用原样透传；黑板路径导航求值（缺失/非字符串 → schema_mismatch）。"""
        if "://" in assignee:
            return assignee
        value = snapshot_lookup(ctx.snapshot, assignee)
        if isinstance(value, MissingField) or not isinstance(value, str):
            return Failed(
                "schema_mismatch",
                f"节点 {ctx.node.id} 处理人表达式 {assignee!r} 未命中快照或非字符串",
            )
        return value
