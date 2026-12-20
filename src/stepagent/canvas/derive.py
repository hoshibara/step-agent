"""edges 推导（REQ-CVS-001；设计 §3.1）。

edges 是引用关系的画布渲染视图，**非存储结构**：数据依赖（reads 字段
的上游 writes 前缀匹配）与控制引用（on_failure / branches[].to /
default_to / impl.on_timeout）在每次调用时从 Flow 声明重新推导，不在
任何地方持久化。纯函数、零副作用、零调度参与（REQ-CVS-004）——引用
合法性（目标存在、推导图无环）是 validator 的职责，此处只提取不判定。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, TypeAlias

from stepagent.dsl.flow import Flow, JudgeHumanImpl, Node, WaitImpl
from stepagent.dsl.path import is_ancestor

EdgeKind: TypeAlias = Literal[
    "data", "control_failure", "control_branch", "control_default", "control_timeout"
]


@dataclass(frozen=True)
class Edge:
    """一条推导边：from_node → to_node，kind 区分五类引用来源。"""

    from_node: str
    to_node: str
    kind: EdgeKind


def derive_edges(flow: Flow) -> tuple[Edge, ...]:
    """推导全部边 = 数据依赖 ∪ 控制引用（REQ-CVS-001）。

    以源节点为遍历主序（节点声明序 → 节点内先数据后控制）：writes 派生
    数据依赖边、控制引用字段派生控制边；同一 (from, to, kind) 去重——
    多条 reads/writes 命中或重复引用在画布上是同一条边。
    前置条件：flow 已过 dsl 装载（字段路径合法）；非法路径沿
    ``is_ancestor`` 抛 ``ValueError``。
    """
    edges: list[Edge] = []
    seen: set[Edge] = set()
    for node in flow.nodes:
        for edge in (*_data_edges(node, flow.nodes), *_control_edges(node)):
            if edge not in seen:
                seen.add(edge)
                edges.append(edge)
    return tuple(edges)


def _data_edges(node: Node, nodes: tuple[Node, ...]) -> tuple[Edge, ...]:
    """数据依赖边：node 的每个 writes 为某下游 reads 的相同或祖先路径。"""
    out: list[Edge] = []
    for path in node.writes:
        for reader in nodes:
            if any(is_ancestor(path, r) for r in reader.reads):
                out.append(Edge(from_node=node.id, to_node=reader.id, kind="data"))
    return tuple(out)


def _control_edges(node: Node) -> tuple[Edge, ...]:
    """控制引用边：on_failure / branches[].to / default_to / impl.on_timeout。"""
    out: list[Edge] = []
    if node.on_failure is not None:
        out.append(Edge(from_node=node.id, to_node=node.on_failure, kind="control_failure"))
    out.extend(
        Edge(from_node=node.id, to_node=branch.to, kind="control_branch")
        for branch in node.branches
    )
    if node.default_to is not None:
        out.append(Edge(from_node=node.id, to_node=node.default_to, kind="control_default"))
    if isinstance(node.impl, (WaitImpl, JudgeHumanImpl)):
        out.append(
            Edge(from_node=node.id, to_node=node.impl.on_timeout, kind="control_timeout")
        )
    return tuple(out)
