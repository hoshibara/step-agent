"""validator API 骨架与错误模型（M0b 任务 3.1；Tech-Design §2.5.2(2) 接口契约）。

validate = 硬校验（非空即图不可执行）；lint = 软警告（不阻塞加载）。
不抛异常，一切拒绝进返回值；拒绝信息引用规则编号与节点 id（REQ-DFX-011）。
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from stepagent.dsl.flow import Flow

Severity = Literal["hard", "soft"]

RULE_RANGE = range(1, 15)  # 规则编号 1–14（设计 §12）


@dataclass(frozen=True)
class ValidationError:
    """硬校验拒绝项：规则编号 + 节点 id 是流程作者改图的唯一线索。"""

    rule: int
    message: str
    node_id: str | None = None
    severity: Severity = "hard"


@dataclass(frozen=True)
class LintWarning:
    """软警告（策略 lint 通道等；不阻塞加载，REQ-VAL-016）。"""

    rule: int
    message: str
    node_id: str | None = None


# 规则检查器注册表：M0b/M1 逐规则注册（每规则一检查器，独立可测）
RuleChecker = Callable[[Flow], tuple[ValidationError, ...]]
LintChecker = Callable[[Flow], tuple[LintWarning, ...]]

_rule_checkers: list[RuleChecker] = []
_lint_checkers: list[LintChecker] = []


def register_rule(checker: RuleChecker) -> None:
    """注册硬校验规则检查器（validator 内部使用，按规则编号顺序注册）。"""
    _rule_checkers.append(checker)


def register_lint(checker: LintChecker) -> None:
    """注册 lint 检查器。"""
    _lint_checkers.append(checker)


def validate(flow: Flow) -> tuple[ValidationError, ...]:
    """14 条规则全量硬校验（M0b 基础 + M1 完整；空元组 = 图可执行）。"""
    errors: list[ValidationError] = []
    for checker in _rule_checkers:
        errors.extend(checker(flow))
    # 确定性：按 (rule, node_id) 排序，保证同输入同输出（REQ-DFX-003）
    return tuple(sorted(errors, key=lambda e: (e.rule, e.node_id or "", e.message)))


def lint(flow: Flow) -> tuple[LintWarning, ...]:
    """软警告（规则 10 参考矩阵等；受策略控制，不阻塞加载）。"""
    warnings: list[LintWarning] = []
    for checker in _lint_checkers:
        warnings.extend(checker(flow))
    return tuple(sorted(warnings, key=lambda w: (w.rule, w.node_id or "", w.message)))
