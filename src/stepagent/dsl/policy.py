"""策略装载与 severity（REQ-DSL-006、REQ-DFX-014；设计 §5；Tech-Design §2.2.2）。

框架默认：ai_nodes_max=1、stage_lint=five_stage、human_sla_default=3600s。
``meta.policy`` 按流程覆盖合并，未覆盖项用框架默认。severity 标量/对象
双形态：标量视为 hard（保守默认）；对象 ``{value, severity}`` 显式声明
（severity 缺省亦取 hard）；枚举仅 hard|soft。内置默认 severity：
ai_nodes_max=hard、stage_lint=soft、human_sla_default=hard。

策略是数据而非代码分支；meta 中未识别键（含 meta.policy 内未识别策略名）
透传不校验——开放字典语义，为配方层与策略集扩展预留（§2.2.3）。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import cast

from stepagent import JsonValue
from stepagent.dsl.errors import Severity, ValidationError
from stepagent.dsl.flow import Policy, PolicySetting

DEFAULT_POLICY = Policy(
    ai_nodes_max=PolicySetting(1, "hard"),
    stage_lint=PolicySetting("five_stage", "soft"),
    human_sla_default=PolicySetting(3600, "hard"),
)


def _split_setting(
    raw: JsonValue, name: str, errors: list[ValidationError]
) -> tuple[JsonValue, Severity] | None:
    """标量/对象双形态拆解；非法返回 None 并记录错误。"""
    if isinstance(raw, dict):
        if "value" not in raw:
            errors.append(
                ValidationError(rule=0, message=f"meta.policy.{name} 对象形态缺少 value 字段")
            )
            return None
        severity: Severity = "hard"
        declared = raw.get("severity")
        if declared is not None:
            if declared not in ("hard", "soft"):
                errors.append(
                    ValidationError(
                        rule=0,
                        message=f"meta.policy.{name}.severity 必须为 hard|soft，得到 {declared!r}",
                    )
                )
                return None
            severity = cast(Severity, declared)
        return raw["value"], severity
    return raw, "hard"


def _parse_ai_nodes_max(raw: JsonValue | None, errors: list[ValidationError]) -> PolicySetting[int]:
    if raw is None:
        return DEFAULT_POLICY.ai_nodes_max
    split = _split_setting(raw, "ai_nodes_max", errors)
    if split is None:
        return DEFAULT_POLICY.ai_nodes_max
    value, severity = split
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        errors.append(
            ValidationError(
                rule=0,
                message=f"meta.policy.ai_nodes_max 的值必须为非负整数，得到 {value!r}",
            )
        )
        return DEFAULT_POLICY.ai_nodes_max
    return PolicySetting(value, severity)


def _parse_stage_lint(raw: JsonValue | None, errors: list[ValidationError]) -> PolicySetting[str]:
    if raw is None:
        return DEFAULT_POLICY.stage_lint
    split = _split_setting(raw, "stage_lint", errors)
    if split is None:
        return DEFAULT_POLICY.stage_lint
    value, severity = split
    if not isinstance(value, str) or not value:
        errors.append(
            ValidationError(
                rule=0,
                message=f"meta.policy.stage_lint 的值必须为非空字符串，得到 {value!r}",
            )
        )
        return DEFAULT_POLICY.stage_lint
    return PolicySetting(value, severity)


def _parse_human_sla(
    raw: JsonValue | None, errors: list[ValidationError]
) -> PolicySetting[int]:
    if raw is None:
        return DEFAULT_POLICY.human_sla_default
    split = _split_setting(raw, "human_sla_default", errors)
    if split is None:
        return DEFAULT_POLICY.human_sla_default
    value, severity = split
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        errors.append(
            ValidationError(
                rule=0,
                message=f"meta.policy.human_sla_default 的值必须为正整数（秒），得到 {value!r}",
            )
        )
        return DEFAULT_POLICY.human_sla_default
    return PolicySetting(value, severity)


def parse_policy(
    meta: Mapping[str, JsonValue],
) -> tuple[Policy, tuple[ValidationError, ...]]:
    """解析 meta.policy 并与框架默认合并；非法项回退默认并记录错误。

    返回的 Policy 恒为完整对象（非法项以默认值兜底），错误由调用方
    （loader）并入 errors[] 决定装载拒绝。
    """
    raw_policy = meta.get("policy")
    if raw_policy is None:
        return DEFAULT_POLICY, ()
    if not isinstance(raw_policy, dict):
        error = ValidationError(rule=0, message="meta.policy 必须为对象")
        return DEFAULT_POLICY, (error,)
    errors: list[ValidationError] = []
    ai = _parse_ai_nodes_max(raw_policy.get("ai_nodes_max"), errors)
    stage_lint = _parse_stage_lint(raw_policy.get("stage_lint"), errors)
    human_sla = _parse_human_sla(raw_policy.get("human_sla_default"), errors)
    return (
        Policy(ai_nodes_max=ai, stage_lint=stage_lint, human_sla_default=human_sla),
        tuple(errors),
    )
