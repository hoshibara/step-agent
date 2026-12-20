"""规则 11：类型固定值（REQ-VAL-017；设计 §12 规则 11）。

TEMPLATE 的 on_failure 目标限 IO_EGRESS（模板失败是设计期错误在运行时
暴露，无业务降级意义，只表达终止）；idempotent 固定 true 的类型
（SCRIPT/TEMPLATE/JUDGE）显式声明 false 即拒；GET API 未声明视为
true、声明 false 即拒；挂起类型（JUDGE(human)/IO_WAIT）与 IO_INGRESS
声明 NodeBase.timeout 即拒（等待时限由 impl.sla_seconds 承担；结构
装载已查，防御性复检使规则独立可测）；ROUTER 的 writes/timeout/
idempotent 必须为空；IO_EGRESS 的 writes 必须为空（实例发出即终止，
无下游可消费）。
"""

from __future__ import annotations

from stepagent.dsl.flow import ApiImpl, Flow, JudgeHumanImpl, Node
from stepagent.validator.api import ValidationError, register_rule

_IDEMPOTENT_FIXED_TRUE: frozenset[str] = frozenset({"SCRIPT", "TEMPLATE", "JUDGE"})
_TIMEOUT_FORBIDDEN_IMPL = (JudgeHumanImpl,)
_TIMEOUT_FORBIDDEN_TYPES: frozenset[str] = frozenset({"IO_INGRESS", "IO_WAIT"})


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 11 检查：类型固定值显式校验。"""
    errors: list[ValidationError] = []
    nodes_by_id: dict[str, Node] = {node.id: node for node in flow.nodes}
    for node in flow.nodes:
        if node.type == "TEMPLATE" and node.on_failure is not None:
            target = nodes_by_id.get(node.on_failure)
            if target is not None and target.type != "IO_EGRESS":
                errors.append(
                    ValidationError(
                        rule=11,
                        message=(
                            f"TEMPLATE 的 on_failure 目标 {node.on_failure!r} 限 IO_EGRESS"
                            "（模板失败只表达终止，无业务降级意义）"
                        ),
                        node_id=node.id,
                    )
                )
        if node.type in _IDEMPOTENT_FIXED_TRUE and node.idempotent is False:
            errors.append(
                ValidationError(
                    rule=11,
                    message=f"类型 {node.type} 的 idempotent 固定为 true（显式声明 false 即拒）",
                    node_id=node.id,
                )
            )
        if (
            node.type == "API"
            and isinstance(node.impl, ApiImpl)
            and node.impl.method == "GET"
            and node.idempotent is False
        ):
            errors.append(
                ValidationError(
                    rule=11,
                    message="GET API 未声明 idempotent 视为 true（声明 false 即拒）",
                    node_id=node.id,
                )
            )
        if node.timeout is not None and (
            node.type in _TIMEOUT_FORBIDDEN_TYPES
            or isinstance(node.impl, _TIMEOUT_FORBIDDEN_IMPL)
        ):
            errors.append(
                ValidationError(
                    rule=11,
                    message=(
                        "挂起类型（JUDGE(human)/IO_WAIT）与 IO_INGRESS 不适用"
                        " NodeBase.timeout（等待时限由 impl.sla_seconds 承担）"
                    ),
                    node_id=node.id,
                )
            )
        if node.type == "ROUTER" and (
            node.writes or node.timeout is not None or node.idempotent is not None
        ):
            errors.append(
                ValidationError(
                    rule=11,
                    message=(
                        "ROUTER 的 writes/timeout/idempotent 必须为空"
                        f"（得到 writes={list(node.writes)}, timeout={node.timeout},"
                        f" idempotent={node.idempotent}）"
                    ),
                    node_id=node.id,
                )
            )
        if node.type == "IO_EGRESS" and node.writes:
            errors.append(
                ValidationError(
                    rule=11,
                    message="IO_EGRESS 的 writes 必须为空（实例在发出后即终止，无下游可消费）",
                    node_id=node.id,
                )
            )
    return tuple(errors)


register_rule(check)
