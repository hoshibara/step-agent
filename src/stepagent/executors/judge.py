"""JUDGE 门面执行器（REQ-EXE-070；设计 §6.8）。

按 impl.backend 在执行器内分派 model/human——model 与 human 在引擎眼
里同构（差异收敛在 impl 配置），引擎只绑定一个 JUDGE 执行器（
registry 组合根装配点）。结构防御：非 JUDGE 类型/impl 变体不可辨 →
infra_failure（装配缺陷，不静默）。
"""

from __future__ import annotations

from stepagent.dsl.flow import JudgeHumanImpl, JudgeModelImpl
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
)
from stepagent.executors.base import BaseExecutor
from stepagent.executors.judge_human import JudgeHumanExecutor
from stepagent.executors.judge_model import JudgeModelExecutor


class JudgeExecutor(BaseExecutor):
    """JUDGE 门面：impl.backend 分派至 model/human 具体执行器。"""

    def __init__(self, model: JudgeModelExecutor, human: JudgeHumanExecutor) -> None:
        self._model = model
        self._human = human

    async def run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        node = ctx.node
        if node.type != "JUDGE":
            return Failed("infra_failure", f"节点 {node.id} 类型 {node.type} 非 JUDGE")
        impl = node.impl
        if isinstance(impl, JudgeModelImpl):
            return await self._model.execute(ctx)
        if isinstance(impl, JudgeHumanImpl):
            return await self._human.execute(ctx)
        return Failed(
            "infra_failure", f"节点 {node.id} impl 非 Judge 变体（model/human）"
        )
