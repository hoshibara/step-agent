"""运行时状态只读视图（REQ-CVS-004；设计 §7）。

canvas 侧自定义的最小 frozen 只读结构——engine 合入后由主协调者侧
适配层把 engine 运行时状态投影为 RuntimeView（canvas 不 import engine，
是数据投影而非模块依赖）。node_states 为"约定只读"映射（同
Flow.annotations 的 Mapping 风格）；written_paths 是黑板事实确立的
已写字段路径集。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Literal, TypeAlias

NodeRuntimeState: TypeAlias = Literal[
    "pending",    # 未开始（未激活或等待数据就绪）
    "running",    # 执行中
    "suspended",  # 挂起等待（JUDGE(human)/IO_WAIT）
    "succeeded",  # 完成（writes 已落黑板）
    "failed",     # 失败（沿 on_failure 跳转）
    "skipped",    # 被跳转隔离——当前路径变体上等待已解除，非永久跳过（设计 §7"隔离解除的是等待"）
]


@dataclass(frozen=True)
class RuntimeView:
    """运行时最小只读视图：节点状态 + 黑板已写路径集。

    - node_states：节点 id → 运行态；未列出的节点渲染为 pending。
    - written_paths：黑板已写入的字段路径集，供只读叠加 reads 就绪
      判定（"字段已写入 = 黑板存在该路径或其祖先路径的写入"，§3.1）。
    """

    node_states: Mapping[str, NodeRuntimeState] = field(default_factory=dict)
    written_paths: frozenset[str] = frozenset()
