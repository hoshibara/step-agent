"""规则 13：error 保留路径 reads 约束（REQ-VAL-018；设计 §12 规则 13）。

reads 引用 error 上下文的节点必须是某控制引用（on_failure /
impl.on_timeout）的目标节点——error 随激活记录交付、仅控制跳转的目标
执行时注入（设计 §8）；数据激活不携带 error，非跳转目标 reads error
恒不满足。writes 命中 error 的结构检查已由 dsl 层承担（REQ-DSL-104），
本规则只补 reads 侧。branches[].to / default_to 是选边引用、非 error
通道，不构成本规则的目标资格。
"""

from __future__ import annotations

from stepagent.dsl.flow import Flow, JudgeHumanImpl, WaitImpl
from stepagent.dsl.path import is_ancestor
from stepagent.validator.api import ValidationError, register_rule


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 13 检查：非跳转目标不得 reads error 上下文。"""
    targets: set[str] = set()
    for node in flow.nodes:
        if node.on_failure is not None:
            targets.add(node.on_failure)
        if isinstance(node.impl, (WaitImpl, JudgeHumanImpl)):
            targets.add(node.impl.on_timeout)
    errors: list[ValidationError] = []
    for node in flow.nodes:
        for read in node.reads:
            if is_ancestor("error", read) and node.id not in targets:
                errors.append(
                    ValidationError(
                        rule=13,
                        message=(
                            f"reads 字段 {read!r} 引用 error 上下文，但节点不是任何"
                            " on_failure / on_timeout 跳转的目标（error 仅随激活记录交付）"
                        ),
                        node_id=node.id,
                    )
                )
    return tuple(errors)


register_rule(check)
