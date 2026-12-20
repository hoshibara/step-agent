"""复活闭包递归计算（REQ-VAL-007；设计 §12 规则 3 复活分析）。

对每条跳转边 (s→t)，计算跳转变体的执行集（工作列表不动点）：

- 前缀：s 的必经集（先于 s 执行，含 s）；
- t 侧：从 t 沿数据/控制并集边可达集（may 语义——保守取并）；
- 复活：s 的数据下游中，其每个 reads 字段在执行集（排除变体中不写
  的节点）中有写者者复活执行；复活节点的数据与控制下游继续展开
  （含二次复活）；等待字段无写者者进入隔离区，其数据下游继续判定。

跳转源 s 恒在执行集但**不写**（失败即不产出——silenced 集合），不
参与重叠检查（"跳转变体中恒不执行、已失败不可复活"——修复模式安全
的机制根据）。闭包 = 复活变体中实际执行节点的集合。
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass

from stepagent.dsl.flow import Flow, Node
from stepagent.dsl.path import is_ancestor
from stepagent.validator.graph import DerivedGraph, reachable
from stepagent.validator.symbolic import dominators


@dataclass(frozen=True)
class JumpVariant:
    """一条跳转边的变体执行集快照。"""

    source: str
    target: str
    executed: frozenset[str]
    isolated: frozenset[str]
    silenced: frozenset[str]


def _covers(node: Node, field: str) -> bool:
    """节点写入区域是否覆盖字段（writes 为字段或其祖先）。"""
    return any(is_ancestor(written, field) for written in node.writes)


def _has_writer(
    nodes_by_id: dict[str, Node],
    field: str,
    executed: frozenset[str],
    excluded: frozenset[str],
) -> bool:
    """字段在变体执行集（排除不写节点）中存在写者。"""
    for writer_id in sorted(executed - excluded):
        writer = nodes_by_id.get(writer_id)
        if writer is not None and _covers(writer, field):
            return True
    return False


def revival_closures(
    flow: Flow, graph: DerivedGraph, ingress: frozenset[str]
) -> tuple[JumpVariant, ...]:
    """对全部跳转边计算复活闭包（每边独立变体，多项式）。"""
    nodes_by_id: dict[str, Node] = {node.id: node for node in flow.nodes}
    dom = dominators(graph, ingress)
    variants: list[JumpVariant] = []
    for source, target in sorted(graph.jump_edges):
        executed: set[str] = set(dom[source]) | set(reachable(graph, frozenset({target})))
        silenced: frozenset[str] = frozenset({source})
        isolated: set[str] = set()
        pending: deque[str] = deque(
            sorted(
                dst
                for src, dst in graph.data_edges
                if src == source and dst not in executed
            )
        )
        seen: set[str] = set(pending)
        while pending:
            node_id = pending.popleft()
            if node_id in executed:
                continue
            node = nodes_by_id.get(node_id)
            if node is None:
                continue
            excluded = silenced | isolated
            alive = True
            for read in node.reads:
                if is_ancestor("error", read):
                    continue
                if not _has_writer(nodes_by_id, read, frozenset(executed), excluded):
                    alive = False
                    break
            if alive:
                executed.add(node_id)
                for succ in sorted(graph.successors(node_id)):
                    if succ not in executed and succ not in seen:
                        seen.add(succ)
                        pending.append(succ)
            else:
                isolated.add(node_id)
                for dst in sorted(
                    dst for src, dst in graph.data_edges if src == node_id
                ):
                    if dst not in executed and dst not in seen:
                        seen.add(dst)
                        pending.append(dst)
        variants.append(
            JumpVariant(
                source=source,
                target=target,
                executed=frozenset(executed),
                isolated=frozenset(isolated),
                silenced=silenced,
            )
        )
    return tuple(variants)
