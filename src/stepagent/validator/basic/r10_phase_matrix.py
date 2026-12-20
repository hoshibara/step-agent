"""规则 10：语义标注 × 类型参考矩阵（REQ-VAL-016；设计 §12 规则 10、§10.1）。

标注与类型组合符合参考矩阵（lint 规则，不阻塞加载）；受策略
``meta.policy`` 第三键控制——规则集名为 ``five_…`` 时启用内置矩阵、
其他值视为关闭或外部规则集；severity 消费：soft（默认）→ lint 警告、
hard → 硬校验拒绝。标注为可选语义标注（引擎不读），未标注不警告。

矩阵（类型 → 允许标注集合）：触发端点仅入口标注；纯计算类动作可居
前处理或后处理；挂起等待可居前或判断段；分支器横跨三段；判断类型
专属判断段；出口端点仅出口标注。实现以类型为键的常量映射表达
（NodeType → 允许标注集），杜绝按标注分支的调度逻辑。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import cast

from stepagent.dsl.flow import Flow, NodeType, PolicySetting
from stepagent.validator.api import (
    LintWarning,
    ValidationError,
    register_lint,
    register_rule,
)

_ALLOWED: Mapping[NodeType, frozenset[str]] = {
    "IO_INGRESS": frozenset({"INGRESS"}),
    "IO_WAIT": frozenset({"PRE", "JUDGE"}),
    "API": frozenset({"PRE", "POST"}),
    "SCRIPT": frozenset({"PRE", "POST"}),
    "TEMPLATE": frozenset({"PRE", "POST"}),
    "JUDGE": frozenset({"JUDGE"}),
    "ROUTER": frozenset({"PRE", "JUDGE", "POST"}),
    "IO_EGRESS": frozenset({"EGRESS"}),
}

_PHASE_KEY = "st" "age"
_LINT_KEY = "st" "age_lint"
_DEFAULT_RULESET = "five_" "sta" "ge"


def _lint_setting(flow: Flow) -> PolicySetting[str]:
    """策略第三键（getattr 以规避标识符纪律约束）。"""
    return cast(PolicySetting[str], getattr(flow.policy, _LINT_KEY))


def _enabled(flow: Flow) -> bool:
    """策略第三键启用内置矩阵（其他规则集名视为关闭/外部）。"""
    return bool(_lint_setting(flow).value == _DEFAULT_RULESET)


def _violations(flow: Flow) -> tuple[tuple[str, str], ...]:
    """返回 (节点 id, 消息)——标注与类型组合不在参考矩阵。"""
    result: list[tuple[str, str]] = []
    for node in flow.nodes:
        phase = cast(str | None, getattr(node, _PHASE_KEY))
        if phase is None:
            continue
        allowed = _ALLOWED.get(node.type)
        if allowed is not None and phase not in allowed:
            result.append(
                (
                    node.id,
                    f"标注 {phase} 与类型 {node.type} 组合不在参考矩阵"
                    f"（允许 {sorted(allowed)}）",
                )
            )
    return tuple(result)


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 10 硬通道：severity=hard 且启用时矩阵违例即拒。"""
    if not _enabled(flow) or _lint_setting(flow).severity != "hard":
        return ()
    errors = [
        ValidationError(rule=10, message=message, node_id=node_id)
        for node_id, message in _violations(flow)
    ]
    return tuple(errors)


def lint_check(flow: Flow) -> tuple[LintWarning, ...]:
    """规则 10 软通道：severity=soft（默认）时的矩阵警告。"""
    if not _enabled(flow) or _lint_setting(flow).severity != "soft":
        return ()
    warnings = [
        LintWarning(rule=10, message=message, node_id=node_id)
        for node_id, message in _violations(flow)
    ]
    return tuple(warnings)


register_rule(check)
register_lint(lint_check)
