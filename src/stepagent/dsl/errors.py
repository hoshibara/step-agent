"""dsl 错误模型（REQ-DFX-011；Tech-Design §2.2.2 severity 双形态）。

每条拒绝信息引用规则编号与节点 id——这是流程作者改图的唯一线索。
``rule`` 取设计 §12 规则编号（1–14）；dsl 结构错误无对应设计规则时取 0。
``severity`` 枚举仅两值：hard（违反即加载拒绝）| soft（违反即 lint 警告）。
"""

from dataclasses import dataclass
from typing import Literal

Severity = Literal["hard", "soft"]


@dataclass(frozen=True)
class ValidationError(Exception):
    """一条结构/校验拒绝信息（可作 errors[] 记录，也可作为异常抛出）。"""

    rule: int
    message: str
    node_id: str | None = None
    severity: Severity = "hard"

    def __str__(self) -> str:
        return self.message
