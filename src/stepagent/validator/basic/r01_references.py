"""规则 1：id 唯一与引用完整性（REQ-VAL-002；设计 §12 规则 1）。

id 唯一；所有节点引用（on_failure / branches[].to / default_to /
impl.on_timeout）的目标节点存在。悬空引用在加载期拒绝——引用目标是
流程作者改图的第一线索，不留给运行时（REQ-DFX-011）。
"""

from __future__ import annotations

from stepagent.dsl.flow import Flow, JudgeHumanImpl, Node, WaitImpl
from stepagent.validator.api import ValidationError, register_rule


def _control_targets(node: Node) -> tuple[tuple[str, str], ...]:
    """收集节点全部控制引用 (目标 id, 字段名)——on_timeout 仅挂起类型有。"""
    refs: list[tuple[str, str]] = []
    if node.on_failure is not None:
        refs.append((node.on_failure, "on_failure"))
    for branch in node.branches:
        refs.append((branch.to, "branches[].to"))
    if node.default_to is not None:
        refs.append((node.default_to, "default_to"))
    if isinstance(node.impl, (WaitImpl, JudgeHumanImpl)):
        refs.append((node.impl.on_timeout, "impl.on_timeout"))
    return tuple(refs)


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 1 检查：重复 id 与悬空控制引用。"""
    errors: list[ValidationError] = []
    seen: set[str] = set()
    for node in flow.nodes:
        if node.id in seen:
            errors.append(
                ValidationError(rule=1, message=f"节点 id 重复: {node.id!r}", node_id=node.id)
            )
        seen.add(node.id)
    for node in flow.nodes:
        for target, field in _control_targets(node):
            if target not in seen:
                errors.append(
                    ValidationError(
                        rule=1,
                        message=f"{field} 引用的目标节点 {target!r} 不存在",
                        node_id=node.id,
                    )
                )
    return tuple(errors)


register_rule(check)
