"""画布渲染（REQ-CVS-002/003；设计 §6/§8）。

render(flow) → CanvasData：类型颜色三档——灰（IO_INGRESS/IO_EGRESS/
IO_WAIT，设计 §6.2–6.4）、绿（SCRIPT/TEMPLATE/API/ROUTER，设计
§6.5–6.7/6.9）、橙（JUDGE，设计 §6.8）；retry 角标（图标 + 次数），
**不画边**——设计 §8"retry 是节点的 control 属性，不画边，画布上以
节点角标表达"。纯函数、零调度参与（REQ-CVS-004）。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, TypeAlias

from stepagent.canvas.derive import Edge, derive_edges
from stepagent.dsl.flow import Flow, Node, NodeType

Color: TypeAlias = Literal["gray", "green", "orange"]


@dataclass(frozen=True)
class RetryBadge:
    """retry 角标（REQ-CVS-002）：图标 + 次数，画在节点上、不画边。"""

    count: int
    icon: Literal["retry"] = "retry"


@dataclass(frozen=True)
class NodeView:
    """单个节点的画布渲染数据。"""

    id: str
    title: str
    type: NodeType
    color: Color
    retry_badge: RetryBadge | None = None


@dataclass(frozen=True)
class CanvasData:
    """画布渲染产物：节点视图 + 推导边（edges 为派生视图，非存储）。"""

    nodes: tuple[NodeView, ...]
    edges: tuple[Edge, ...]


def render(flow: Flow) -> CanvasData:
    """渲染静态画布：类型颜色、retry 角标 + 推导边。

    纯函数：从 Flow 声明只读推导，不写任何状态（REQ-CVS-004）。
    """
    nodes = tuple(_node_view(node) for node in flow.nodes)
    return CanvasData(nodes=nodes, edges=derive_edges(flow))


def _color(node_type: NodeType) -> Color:
    """类型 → 颜色三档（REQ-CVS-003；设计 §6 各类型规范的配色标注）。"""
    if node_type in ("IO_INGRESS", "IO_EGRESS", "IO_WAIT"):
        return "gray"
    if node_type == "JUDGE":
        return "orange"
    return "green"


def _node_view(node: Node) -> NodeView:
    retry = node.retry
    badge = RetryBadge(count=retry) if retry is not None and retry > 0 else None
    return NodeView(
        id=node.id,
        title=node.title,
        type=node.type,
        color=_color(node.type),
        retry_badge=badge,
    )
