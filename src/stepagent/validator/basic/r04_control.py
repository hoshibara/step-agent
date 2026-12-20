"""规则 4：控制约束与豁免表（REQ-VAL-010；设计 §12 规则 4）。

on_failure / on_timeout 目标存在（规则 1 已查存在性）、不为 IO_INGRESS
（触发端点不可被跳转进入）、不为自身；on_failure 必填性豁免表——ROUTER
（无失败语义）与 IO_INGRESS（拒收即丢弃）豁免，IO_EGRESS 可选（缺省即
失败终态），其余类型必须声明；IO_INGRESS 的 reads 必须为空；retry 仅
JUDGE(backend=model) 允许声明（重新采样语义，设计 §8）。
"""

from __future__ import annotations

from collections.abc import Mapping

from stepagent.dsl.flow import Flow, JudgeHumanImpl, JudgeModelImpl, Node, WaitImpl
from stepagent.validator.api import ValidationError, register_rule

_ON_FAILURE_EXEMPT: frozenset[str] = frozenset({"ROUTER", "IO_INGRESS", "IO_EGRESS"})


def _jump_target_errors(
    node: Node, target_id: str, field: str, nodes_by_id: Mapping[str, Node]
) -> ValidationError | None:
    """跳转目标约束：存在时不得为 IO_INGRESS、不得为自身（规则 4 通道）。"""
    target = nodes_by_id.get(target_id)
    if target is None:
        return None
    if target.type == "IO_INGRESS":
        return ValidationError(
            rule=4,
            message=f"{field} 目标 {target_id!r} 为 IO_INGRESS（触发端点不可被跳转进入）",
            node_id=node.id,
        )
    if target_id == node.id:
        return ValidationError(
            rule=4,
            message=f"{field} 目标不得为节点自身",
            node_id=node.id,
        )
    return None


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 4 检查：跳转目标类型/自身约束、on_failure 必填、INGRESS reads、retry 归属。"""
    errors: list[ValidationError] = []
    nodes_by_id: dict[str, Node] = {node.id: node for node in flow.nodes}
    for node in flow.nodes:
        if node.on_failure is not None:
            error = _jump_target_errors(node, node.on_failure, "on_failure", nodes_by_id)
            if error is not None:
                errors.append(error)
        if isinstance(node.impl, (WaitImpl, JudgeHumanImpl)):
            error = _jump_target_errors(node, node.impl.on_timeout, "impl.on_timeout", nodes_by_id)
            if error is not None:
                errors.append(error)
        if node.type not in _ON_FAILURE_EXEMPT and node.on_failure is None:
            errors.append(
                ValidationError(
                    rule=4,
                    message=f"类型 {node.type} 必须声明 on_failure（失败跳转是一等公民边）",
                    node_id=node.id,
                )
            )
        if node.type == "IO_INGRESS" and node.reads:
            errors.append(
                ValidationError(
                    rule=4,
                    message=f"IO_INGRESS 的 reads 必须为空（得到 {list(node.reads)}）",
                    node_id=node.id,
                )
            )
        if node.retry is not None and not (
            node.type == "JUDGE" and isinstance(node.impl, JudgeModelImpl)
        ):
            errors.append(
                ValidationError(
                    rule=4,
                    message="retry 仅 JUDGE(backend=model) 允许声明（重新采样语义）",
                    node_id=node.id,
                )
            )
    return tuple(errors)


register_rule(check)
