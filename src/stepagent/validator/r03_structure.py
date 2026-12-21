"""规则 3 前半：图结构约束（REQ-VAL-004 前半；设计 §12 规则 3）。

推导图（数据依赖 + 控制引用）纯 DAG（无环）；流程至少一个 IO_INGRESS
（源点）；从每个触发端点出发，主路径与所有控制跳转路径均可达某个
IO_EGRESS 或挂起点（JUDGE(human) / IO_WAIT——挂起节点必经
on_timeout / on_failure 有出路）。图可达性是终止性子句的必要条件
（细化归 liveness 通道）。
"""

from __future__ import annotations

from stepagent.dsl.flow import Flow, JudgeHumanImpl
from stepagent.validator.api import ValidationError, register_rule
from stepagent.validator.graph import (
    build_graph,
    find_cycle,
    reachable,
    reachable_reverse,
)

_SUSPEND_TYPES: frozenset[str] = frozenset({"IO_WAIT"})


def _endpoints(flow: Flow) -> tuple[frozenset[str], frozenset[str]]:
    """返回 (触发端点 id 集, 出口与挂起点 id 集)。"""
    ingress: set[str] = set()
    sinks: set[str] = set()
    for node in flow.nodes:
        if node.type == "IO_INGRESS":
            ingress.add(node.id)
        elif node.type == "IO_EGRESS" or node.type in _SUSPEND_TYPES or isinstance(
            node.impl, JudgeHumanImpl
        ):
            sinks.add(node.id)
    return frozenset(ingress), frozenset(sinks)


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 3 前半检查：环、触发端点、可达出口。"""
    errors: list[ValidationError] = []
    graph = build_graph(flow)
    cycle = find_cycle(graph)
    if cycle is not None:
        errors.append(
            ValidationError(
                rule=3,
                message=f"推导图存在环（涉及节点 {list(cycle)}）——图先于执行要求纯 DAG",
            )
        )
        return tuple(errors)
    ingress, sinks = _endpoints(flow)
    if not ingress:
        errors.append(
            ValidationError(
                rule=3,
                message="流程至少需要一个 IO_INGRESS（源点）",
            )
        )
        return tuple(errors)
    if not any(node.type == "IO_EGRESS" for node in flow.nodes):
        errors.append(
            ValidationError(
                rule=3,
                message="流程至少需要一个 IO_EGRESS（汇点，设计 §3.1 图约束）",
            )
        )
        return tuple(errors)
    if not sinks:
        errors.append(
            ValidationError(
                rule=3,
                message="流程无可达终点（IO_EGRESS 或挂起点），全部路径无法终止",
            )
        )
        return tuple(errors)
    # 从触发端点出发的可达集内，每个节点须可达某个出口或挂起点
    from_starts = reachable(graph, ingress)
    to_sinks = reachable_reverse(graph, sinks)
    stuck = sorted(n for n in from_starts if n not in to_sinks)
    if stuck:
        node = stuck[0]
        errors.append(
            ValidationError(
                rule=3,
                message=(
                    f"节点 {node!r} 的全部路径均无法到达 IO_EGRESS 或挂起点"
                    f"（受影响节点 {stuck}）"
                ),
                node_id=node,
            )
        )
    return tuple(errors)


register_rule(check)
