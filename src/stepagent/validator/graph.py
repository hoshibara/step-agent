"""推导图构建与图原语（REQ-VAL-004 前半；设计 §12 规则 3、Tech-Design §2.4.3(c)）。

数据边（写者 → 读者：reads 字段的上游 writes 前缀匹配，排除自身）
与控制边（on_failure / branches[].to / default_to / impl.on_timeout）
的并集图。控制边分两类语义（互斥与隔离分析需要区分）：
- route 边（ROUTER 选边）：分支选择传播，无隔离效应；
- jump 边（on_failure / on_timeout）：失败/超时跳转，发生即隔离
  跳转源的数据下游（复活除外）。

图原语：环检测（DAG）、可达性（正/反向）、诱导子图。全部符号化
集合运算，无执行变体枚举（REQ-DFX-001）。
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass

from stepagent.dsl.flow import Flow, JudgeHumanImpl, Node, WaitImpl
from stepagent.dsl.path import is_ancestor


@dataclass(frozen=True)
class DerivedGraph:
    """推导图：并集邻接表 + 边分类（数据 / route / jump）。"""

    nodes: tuple[str, ...]
    succ: dict[str, frozenset[str]]
    pred: dict[str, frozenset[str]]
    data_edges: frozenset[tuple[str, str]]
    route_edges: frozenset[tuple[str, str]]
    jump_edges: frozenset[tuple[str, str]]

    def successors(self, node_id: str) -> frozenset[str]:
        return self.succ.get(node_id, frozenset())

    def predecessors(self, node_id: str) -> frozenset[str]:
        return self.pred.get(node_id, frozenset())

    def without_edges(self, removed: frozenset[tuple[str, str]]) -> DerivedGraph:
        """删除边集后的诱导图（节点保持）。"""
        succ: dict[str, set[str]] = {n: set() for n in self.nodes}
        pred: dict[str, set[str]] = {n: set() for n in self.nodes}
        for src, dst in self._all_edges():
            if (src, dst) in removed:
                continue
            succ[src].add(dst)
            pred[dst].add(src)
        return DerivedGraph(
            nodes=self.nodes,
            succ={k: frozenset(v) for k, v in succ.items()},
            pred={k: frozenset(v) for k, v in pred.items()},
            data_edges=self.data_edges - removed,
            route_edges=self.route_edges - removed,
            jump_edges=self.jump_edges - removed,
        )

    def restricted_to(self, keep: frozenset[str]) -> DerivedGraph:
        """节点集诱导子图（边两端均在集合内）。

        边分类独立判定（非互斥）：同一对 (s,t) 可同时为数据边与
        控制边（如 on_failure 目标恰读跳转源字段）——各身份分别
        保留，供活性跳转族的"源不写入"类型敏感判定使用。"""
        kept = keep & frozenset(self.nodes)
        succ: dict[str, set[str]] = {n: set() for n in kept}
        pred: dict[str, set[str]] = {n: set() for n in kept}
        data: set[tuple[str, str]] = set()
        route: set[tuple[str, str]] = set()
        jump: set[tuple[str, str]] = set()
        for src, dst in self._all_edges():
            if src in kept and dst in kept:
                succ[src].add(dst)
                pred[dst].add(src)
                if (src, dst) in self.data_edges:
                    data.add((src, dst))
                if (src, dst) in self.route_edges:
                    route.add((src, dst))
                if (src, dst) in self.jump_edges:
                    jump.add((src, dst))
        return DerivedGraph(
            nodes=tuple(sorted(kept)),
            succ={k: frozenset(v) for k, v in succ.items()},
            pred={k: frozenset(v) for k, v in pred.items()},
            data_edges=frozenset(data),
            route_edges=frozenset(route),
            jump_edges=frozenset(jump),
        )

    def _all_edges(self) -> frozenset[tuple[str, str]]:
        return self.data_edges | self.route_edges | self.jump_edges


def _data_edges(nodes: tuple[Node, ...]) -> set[tuple[str, str]]:
    """写者 → 读者：reads 字段被写者 writes 前缀覆盖（排除自身）。"""
    edges: set[tuple[str, str]] = set()
    for reader in nodes:
        for read in reader.reads:
            if is_ancestor("error", read):
                continue
            for writer in nodes:
                if writer.id == reader.id:
                    continue
                if any(is_ancestor(written, read) for written in writer.writes):
                    edges.add((writer.id, reader.id))
    return edges


def _ctrl_edges(nodes: tuple[Node, ...]) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    """返回 (route 边, jump 边)：选边传播与失败/超时跳转。"""
    route: set[tuple[str, str]] = set()
    jump: set[tuple[str, str]] = set()
    ids = {node.id for node in nodes}
    for node in nodes:
        if node.on_failure is not None and node.on_failure in ids:
            jump.add((node.id, node.on_failure))
        if node.default_to is not None and node.default_to in ids:
            route.add((node.id, node.default_to))
        for branch in node.branches:
            if branch.to in ids:
                route.add((node.id, branch.to))
        impl = node.impl
        if isinstance(impl, (WaitImpl, JudgeHumanImpl)) and impl.on_timeout in ids:
            jump.add((node.id, impl.on_timeout))
    return route, jump


def build_graph(flow: Flow) -> DerivedGraph:
    """构建推导图（数据边 + 控制边并集）。"""
    data = _data_edges(flow.nodes)
    route, jump = _ctrl_edges(flow.nodes)
    node_ids = tuple(node.id for node in flow.nodes)
    succ: dict[str, set[str]] = {n: set() for n in node_ids}
    pred: dict[str, set[str]] = {n: set() for n in node_ids}
    for src, dst in data | route | jump:
        succ[src].add(dst)
        pred[dst].add(src)
    return DerivedGraph(
        nodes=node_ids,
        succ={k: frozenset(v) for k, v in succ.items()},
        pred={k: frozenset(v) for k, v in pred.items()},
        data_edges=frozenset(data),
        route_edges=frozenset(route),
        jump_edges=frozenset(jump),
    )


def find_cycle(graph: DerivedGraph) -> tuple[str, ...] | None:
    """环检测（Kahn 拓扑排序）；有环返回环上一个节点序列，无环 None。"""
    indegree: dict[str, int] = {n: 0 for n in graph.nodes}
    for src in graph.nodes:
        for dst in graph.successors(src):
            indegree[dst] += 1
    queue: deque[str] = deque(sorted(n for n, d in indegree.items() if d == 0))
    ordered: list[str] = []
    while queue:
        node = queue.popleft()
        ordered.append(node)
        for dst in sorted(graph.successors(node)):
            indegree[dst] -= 1
            if indegree[dst] == 0:
                queue.append(dst)
    if len(ordered) == len(graph.nodes):
        return None
    remaining = sorted(n for n in graph.nodes if n not in set(ordered))
    return tuple(remaining)


def reachable(graph: DerivedGraph, starts: frozenset[str]) -> frozenset[str]:
    """从起点集沿后继可达的节点集（含起点）。"""
    seen: set[str] = set(starts)
    queue: deque[str] = deque(sorted(starts))
    while queue:
        node = queue.popleft()
        for dst in graph.successors(node):
            if dst not in seen:
                seen.add(dst)
                queue.append(dst)
    return frozenset(seen)


def reachable_reverse(graph: DerivedGraph, targets: frozenset[str]) -> frozenset[str]:
    """沿前驱反向可达的节点集（含目标）。"""
    seen: set[str] = set(targets)
    queue: deque[str] = deque(sorted(targets))
    while queue:
        node = queue.popleft()
        for src in graph.predecessors(node):
            if src not in seen:
                seen.add(src)
                queue.append(src)
    return frozenset(seen)
