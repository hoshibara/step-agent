"""IO_WAIT 执行器（REQ-EXE-030–032；设计 §6.4）。

一次完成的前半程：按 question_schema 组装问题（reads 快照 + 实例
上下文）→ 经注入渠道（io_port.Channel 协议）派发 → Suspended(request=
materials)；外部回复经渠道 Guard 过 reply_schema 后由 ``Engine.submit``
写黑板——执行器不感知回填（回复校验在渠道层，引擎只接受合规数据）。

派发材料与凭证地址同源：credential_id =
``{instance_id}:{node_id}:{generation}``，与 handle_suspended 签发的
凭证 id 逐字节一致。挂起状态持久化复用 JUDGE(human) 的机制
（REQ-EXE-032——引擎侧同一路径，执行器侧仅材料结构差异）。

基础设施错误（channel.dispatch 异常）→ Failed(infra_failure)（
REQ-EXE-031）；SLA 由 impl.sla_seconds 承担（挂起类型不适用
NodeBase.timeout，加载期已拒）。
"""

from __future__ import annotations

from stepagent import JsonValue
from stepagent.dsl.flow import WaitImpl
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Suspended,
)
from stepagent.executors.io_port import Channel, TaskPayload


class IoWaitExecutor:
    """IO_WAIT 执行器：question 组装 → 渠道派发 → 挂起请求。"""

    def __init__(self, channel: Channel) -> None:
        self._channel = channel

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
        node = ctx.node
        if node.type != "IO_WAIT":
            return Failed("infra_failure", f"节点 {node.id} 类型 {node.type} 非 IO_WAIT")
        impl = node.impl
        if not isinstance(impl, WaitImpl):
            return Failed("infra_failure", f"节点 {node.id} impl 非 WaitImpl")
        credential_id = f"{ctx.instance_id}:{node.id}:{ctx.generation}"
        materials: dict[str, JsonValue] = {
            "instance_id": ctx.instance_id,
            "node_id": node.id,
            "generation": ctx.generation,
            "credential_id": credential_id,
            "question_schema": impl.question_schema,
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
                f"节点 {node.id} 问题派发失败: {type(exc).__name__}: {exc}",
            )
        return Suspended(request=materials)
