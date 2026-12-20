"""符号化 may/must 传播与必经分析（REQ-DFX-001；Tech-Design §2.4.3(c)）。

三个分析共用一套符号化基础设施（多项式复杂度，无执行变体枚举）：

- ``may(n)``：存在变体执行 n（从任一触发端点可达）；
- 全局 ``must(n)``：所有变体执行 n——n 支配每个可达出口（从每个
  可达触发端点出发的每条 entry→exit 路径都经过 n）。供单写者判定
  （"必然写入者"概念）；
- ``dominators(n)``：必经节点集（多源迭代数据流）——供路径条件化
  分析。**路径条件化 must（"节点 N 执行"条件下成立）与全局 must
  严格正交**——前者由 liveness 通道按跳转/分支族计算，后者由本模块
  计算；混用即误拒 may-writer 图〔REQ-VAL-008〕。
"""

from __future__ import annotations

from dataclasses import dataclass

from stepagent.validator.graph import DerivedGraph, reachable


@dataclass(frozen=True)
class Analysis:
    """符号化分析结果（冻结快照，供互斥/复活/活性通道消费）。"""

    graph: DerivedGraph
    ingress: frozenset[str]
    egress: frozenset[str]
    may: frozenset[str]
    dominators: dict[str, frozenset[str]]
    must: frozenset[str]


def dominators(
    graph: DerivedGraph, entries: frozenset[str], live: frozenset[str] | None = None
) -> dict[str, frozenset[str]]:
    """多源必经节点集（迭代数据流，Cooper 算法族）。

    ``dom(n)`` = 从任一 entry 到 n 的每条路径都经过的节点集（含 n）。
    不可达节点取全集（保守——任何判定对其均失败）。
    """
    reach_set = live if live is not None else reachable(graph, entries)
    universe = frozenset(graph.nodes)
    dom: dict[str, frozenset[str]] = {n: universe for n in graph.nodes}
    for entry in reach_set & entries:
        dom[entry] = frozenset({entry})
    changed = True
    while changed:
        changed = False
        for node in sorted(reach_set - entries):
            preds = graph.predecessors(node) & reach_set
            if not preds:
                new: frozenset[str] = frozenset({node})
            else:
                inter: frozenset[str] | None = None
                for pred in sorted(preds):
                    inter = dom[pred] if inter is None else inter & dom[pred]
                new = frozenset({node}) | (inter if inter is not None else universe)
            if new != dom[node]:
                dom[node] = new
                changed = True
    return dom


def analyze(graph: DerivedGraph, ingress: frozenset[str], egress: frozenset[str]) -> Analysis:
    """全量符号化分析：may / dominators / 全局 must。"""
    may = reachable(graph, ingress)
    dom = dominators(graph, ingress, live=may)
    exits = egress & may
    if not exits:
        must: frozenset[str] = frozenset()
    else:
        inter: frozenset[str] | None = None
        for exit_node in sorted(exits):
            inter = dom[exit_node] if inter is None else inter & dom[exit_node]
        must = inter if inter is not None else frozenset()
    return Analysis(
        graph=graph,
        ingress=ingress,
        egress=egress,
        may=may,
        dominators=dom,
        must=must,
    )
