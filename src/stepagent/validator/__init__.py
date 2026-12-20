"""validator——加载期全量校验（REQ-VAL-001；设计 §12 全部 14 条规则）。

validate = 硬校验（非空即图不可执行）；lint = 软警告（不阻塞加载）。
basic 子包在导入时完成规则注册（每规则一检查器，独立可测）。
"""

from stepagent.validator import (
    basic,  # noqa: F401  # 导入即注册基础规则检查器
    liveness,  # noqa: F401  # 导入即注册 M1 规则 3 活性/终止性检查器
    r03_structure,  # noqa: F401  # 导入即注册 M1 规则 3 前半检查器
    r12_single_writer,  # noqa: F401  # 导入即注册 M1 规则 12 检查器
)
from stepagent.validator.api import LintWarning, ValidationError, lint, validate

__all__ = ["LintWarning", "ValidationError", "lint", "validate"]
