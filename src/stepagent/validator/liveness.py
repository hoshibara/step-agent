"""活性检查与终止性（REQ-VAL-008/009；设计 §12 规则 3 活性检查）。

**活性（路径可满足性，符号化集合命中）**：对每个 (节点 N, reads 字段
f) 对，判定"f 在 N 被激活的每条路径上有写者"。写者命中为集合语义
（每条路径命中 W(f) 的某写者——互斥分支双写者合法，与单点必经严格
区分——REQ-VAL-008 路径条件化 must）。实现为反向遍历屏障判定：从
N 沿前驱遍历（写者集为屏障），逃逸到任一触发端点 ⟺ 存在不经写者的
激活路径 ⟺ 死锁变体存在。族覆盖（sound，无变体枚举）：

- 主族：删除全部跳转边的图（无跳转变体的路径集）；
- 跳转族：每条跳转边 (s→t) 的变体执行集诱导子图（复活闭包给出，
  隔离区排除、跳转源屏蔽写入），路径合法性由隔离区排除保证——
  任何含跳转边的合法路径属于其首条跳转边的族。

**终止性**：从每个触发端点可达的节点沿并集图可达某个 IO_EGRESS
（挂起不是终态——恢复后沿下游继续，超时走 on_timeout 变体；图可达
性判定，非路径枚举）。规则 3 前半（结构粗筛）允许挂起点作为合法
"到达"，本检查收紧为必须最终到达出口。
"""

from __future__ import annotations

from stepagent.dsl.flow import Flow, Node
from stepagent.dsl.path import is_ancestor
from stepagent.validator.api import ValidationError, register_rule
from stepagent.validator.graph import (
    DerivedGraph,
    build_graph,
    reachable,
    reachable_reverse,
)
from stepagent.validator.revival import revival_closures


def _covers(node: Node, field: str) -> bool:
    return any(is_ancestor(written, field) for written in node.writes)


def _escapes(
    graph: DerivedGraph,
    node_id: str,
    barrier: frozenset[str],
    ingress: frozenset[str],
    no_propagate: frozenset[str] = frozenset(),
) -> bool:
    """从 node 反向遍历（写者集为屏障），逃逸到触发端点 ⟺ 存在
    不经写者的激活路径（活性失败）。

    no_propagate 为变体中恒不写的节点集（跳转源，设计 §12 规则 3
    "复活变体中跳转源视为不写入"）：其**纯数据出边**（写传播边，
    无控制边身份）在变体中不发生，遍历跳过——否则会把源不会发生
    的写传播当作不经写者的激活路径，恒误拒设计 §9 修复模式（跳转
    目标补写字段使被隔离下游复活）。同名控制边（on_failure /
    on_timeout 跳转）保留——控制激活在变体中真实发生。"""
    if node_id in barrier:
        return False
    seen: set[str] = {node_id}
    stack: list[str] = [node_id]
    while stack:
        current = stack.pop()
        if current in ingress:
            return True
        for pred in sorted(graph.predecessors(current)):
            if pred in barrier or pred in seen:
                continue
            if (
                pred in no_propagate
                and (pred, current) in graph.data_edges
                and (pred, current) not in graph.route_edges
                and (pred, current) not in graph.jump_edges
            ):
                continue
            seen.add(pred)
            stack.append(pred)
    return False


def _writers_of(flow: Flow, field: str, limit: frozenset[str]) -> frozenset[str]:
    """字段在限定集内的写者（写入区域覆盖字段）。"""
    return frozenset(
        node.id
        for node in flow.nodes
        if node.id in limit and _covers(node, field)
    )


def _active_reads(node: Node) -> tuple[str, ...]:
    """需要黑板来源的 reads（error 上下文随激活记录交付，豁免）。"""
    return tuple(read for read in node.reads if not is_ancestor("error", read))


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 3 后半：活性（集合命中，主族 + 跳转族）与终止性。"""
    errors: list[ValidationError] = []
    graph = build_graph(flow)
    ingress = frozenset(node.id for node in flow.nodes if node.type == "IO_INGRESS")
    egress = frozenset(node.id for node in flow.nodes if node.type == "IO_EGRESS")
    if not ingress:
        return ()
    may = reachable(graph, ingress)
    # 终止性：每个可达节点可达 IO_EGRESS（挂起点须经下游继续）
    if egress:
        to_egress = reachable_reverse(graph, egress)
        for node_id in sorted(may - to_egress):
            errors.append(
                ValidationError(
                    rule=3,
                    message=(
                        f"节点 {node_id!r} 无法到达任何 IO_EGRESS"
                        "（挂起非终态——恢复后沿下游继续，超时走 on_timeout 变体）"
                    ),
                    node_id=node_id,
                )
            )
    # 活性——主族（删除全部跳转边：无跳转变体的路径集）
    main_graph = graph.without_edges(graph.jump_edges)
    main_may = reachable(main_graph, ingress)
    all_nodes = frozenset(node.id for node in flow.nodes)
    for node in flow.nodes:
        if node.id not in main_may:
            continue
        for field in _active_reads(node):
            writers = _writers_of(flow, field, all_nodes)
            if _escapes(main_graph, node.id, writers, ingress):
                errors.append(
                    ValidationError(
                        rule=3,
                        message=(
                            f"reads 字段 {field!r} 在节点 {node.id!r} 的激活路径上"
                            "无必然写入者（主路径死锁）"
                        ),
                        node_id=node.id,
                    )
                )
    # 活性——跳转族（变体执行集诱导子图，跳转源屏蔽写入、隔离区排除）
    variants = revival_closures(flow, graph, ingress)
    for variant in variants:
        sub = graph.restricted_to(variant.executed)
        effective = variant.executed - variant.isolated - variant.silenced
        sub_ingress = ingress & variant.executed
        for node in flow.nodes:
            if node.id not in effective:
                continue
            for field in _active_reads(node):
                writers = _writers_of(flow, field, effective)
                if _escapes(sub, node.id, writers, sub_ingress, variant.silenced):
                    errors.append(
                        ValidationError(
                            rule=3,
                            message=(
                                f"reads 字段 {field!r} 在节点 {node.id!r} 的激活路径上"
                                f"无必然写入者（跳转变体 {variant.source!r} →"
                                f" {variant.target!r}，跳转源已失败不写入）"
                            ),
                            node_id=node.id,
                        )
                    )
    return tuple(errors)


register_rule(check)
