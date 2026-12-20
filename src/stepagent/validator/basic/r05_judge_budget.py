"""规则 5：JUDGE 策略预算与契约必填（REQ-VAL-011；设计 §12 规则 5）。

backend=model 的 JUDGE 数量 ≤ 策略 ai_nodes_max（severity 消费：hard →
硬校验拒绝，soft → lint 警告——策略是数据而非代码分支）；backend=model
必有 output_schema、backend=human 必有 decision_schema（契约先行——
非确定性输出必须先过 schema 再写黑板，设计 §3.4；结构装载已查，此处
防御性复检使规则独立可测）。
"""

from __future__ import annotations

from stepagent.dsl.flow import Flow, JudgeHumanImpl, JudgeModelImpl
from stepagent.validator.api import (
    LintWarning,
    ValidationError,
    register_lint,
    register_rule,
)


def _model_judges(flow: Flow) -> tuple[str, ...]:
    return tuple(
        node.id for node in flow.nodes if isinstance(node.impl, JudgeModelImpl)
    )


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 5 硬通道：schema 必填 + ai_nodes_max（severity=hard）。"""
    errors: list[ValidationError] = []
    model_count = len(_model_judges(flow))
    for node in flow.nodes:
        if isinstance(node.impl, JudgeModelImpl) and not node.impl.output_schema:
            errors.append(
                ValidationError(
                    rule=5,
                    message="JUDGE(backend=model) 必有 output_schema（契约先行）",
                    node_id=node.id,
                )
            )
        if isinstance(node.impl, JudgeHumanImpl) and not node.impl.decision_schema:
            errors.append(
                ValidationError(
                    rule=5,
                    message="JUDGE(backend=human) 必有 decision_schema（契约先行）",
                    node_id=node.id,
                )
            )
    if model_count > flow.policy.ai_nodes_max.value and (
        flow.policy.ai_nodes_max.severity == "hard"
    ):
        errors.append(
            ValidationError(
                rule=5,
                message=(
                    f"backend=model 的 JUDGE 数量 {model_count} 超过策略"
                    f" ai_nodes_max={flow.policy.ai_nodes_max.value}"
                ),
            )
        )
    return tuple(errors)


def lint_check(flow: Flow) -> tuple[LintWarning, ...]:
    """规则 5 软通道：ai_nodes_max（severity=soft 时的 lint 警告）。"""
    model_count = len(_model_judges(flow))
    if model_count > flow.policy.ai_nodes_max.value and (
        flow.policy.ai_nodes_max.severity == "soft"
    ):
        return (
            LintWarning(
                rule=5,
                message=(
                    f"backend=model 的 JUDGE 数量 {model_count} 超过策略"
                    f" ai_nodes_max={flow.policy.ai_nodes_max.value}（severity=soft）"
                ),
            ),
        )
    return ()


register_rule(check)
register_lint(lint_check)
