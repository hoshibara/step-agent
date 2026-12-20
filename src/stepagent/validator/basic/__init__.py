"""基础规则子包（M0b：规则 1/2/4–11/13/14）——导入即注册检查器。

每规则一文件、一检查器，独立可测（REQ-COL-040：每条规则 ≥1 正例 + ≥1 反例）。
"""

from stepagent.validator.basic import (  # noqa: F401
    r01_references,
    r02_reads_origin,
    r04_control,
    r05_judge_budget,
    r06_idempotency_key,
    r07_router_expr,
    r08_template_vars,
    r09_mount_semantics,
    r10_phase_matrix,
    r11_fixed_values,
    r13_error_context,
    r14_impl_exprs,
)
