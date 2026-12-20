"""画布渲染（REQ-CVS-002/003/004；设计 §6/§8、Tech-Design §2.5.2(7)）。

render(flow, runtime=None) → CanvasData：类型颜色三档——灰（IO_INGRESS/
IO_EGRESS/IO_WAIT，设计 §6.2–6.4）、绿（SCRIPT/TEMPLATE/API/ROUTER，
设计 §6.5–6.7/6.9）、橙（JUDGE，设计 §6.8）；retry 角标（图标 + 次数），
**不画边**——设计 §8"retry 是节点的 control 属性，不画边，画布上以
节点角标表达"；runtime 非 None 时只读叠加运行时状态（节点状态 +
reads 就绪），零调度参与——不写任何状态（REQ-CVS-004）。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, TypeAlias, assert_never

from stepagent.canvas.derive import Edge, derive_edges
from stepagent.canvas.runtime import NodeRuntimeState, RuntimeView
from stepagent.dsl.flow import Flow, Node, NodeType
from stepagent.dsl.path import is_ancestor

Color: TypeAlias = Literal["gray", "green", "orange"]


@dataclass(frozen=True)
class RetryBadge:
    """retry 角标（REQ-CVS-002）：图标 + 次数，画在节点上、不画边。"""

    count: int
    icon: Literal["retry"] = "retry"


@dataclass(frozen=True)
class NodeView:
    """单个节点的画布渲染数据（静态字段 + 运行时叠加字段，均只读）。"""

    id: str
    title: str
    type: NodeType
    color: Color
    retry_badge: RetryBadge | None = None
    runtime_state: NodeRuntimeState | None = None
    reads_ready: bool | None = None


@dataclass(frozen=True)
class CanvasData:
    """画布渲染产物：节点视图 + 推导边（edges 为派生视图，非存储）。"""

    nodes: tuple[NodeView, ...]
    edges: tuple[Edge, ...]


def render(flow: Flow, runtime: RuntimeView | None = None) -> CanvasData:
    """渲染画布：静态视图 +（可选）运行时只读叠加。

    runtime 为 None 时渲染静态图（runtime_state / reads_ready 均为
    None）；非 None 时只读叠加——node_states 未列出的节点视为
    pending。纯函数：从 Flow 声明与 RuntimeView 只读推导，不写任何
    状态、不触发任何执行（REQ-CVS-004）。
    """
    nodes = tuple(_node_view(node, runtime) for node in flow.nodes)
    return CanvasData(nodes=nodes, edges=derive_edges(flow))


def _color(node_type: NodeType) -> Color:
    """类型 → 颜色三档（REQ-CVS-003；设计 §6 各类型规范的配色标注）。"""
    if node_type in ("IO_INGRESS", "IO_EGRESS", "IO_WAIT"):
        return "gray"
    if node_type == "JUDGE":
        return "orange"
    if node_type in ("SCRIPT", "TEMPLATE", "API", "ROUTER"):
        return "green"
    assert_never(node_type)


def _node_view(node: Node, runtime: RuntimeView | None) -> NodeView:
    retry = node.retry
    badge = RetryBadge(count=retry) if retry is not None and retry > 0 else None
    state = runtime.node_states.get(node.id, "pending") if runtime is not None else None
    ready = _reads_ready(node, runtime) if runtime is not None else None
    return NodeView(
        id=node.id,
        title=node.title,
        type=node.type,
        color=_color(node.type),
        retry_badge=badge,
        runtime_state=state,
        reads_ready=ready,
    )


def _reads_ready(node: Node, runtime: RuntimeView) -> bool:
    """reads 就绪判定（只读叠加）：每条 reads 路径在黑板存在其本身或
    祖先路径的写入（设计 §3.1"字段已写入"判据）；空 reads 恒就绪。
    """
    return all(
        any(is_ancestor(written, path) for written in runtime.written_paths)
        for path in node.reads
    )
