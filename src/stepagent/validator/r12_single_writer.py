"""规则 12：单写者不变量（REQ-VAL-005；设计 §12 规则 12、§3.1）。

同一字段写入区域重叠（路径相同或互为祖先-后代）的多个来源必须两两
运行时互斥（按规则 3 的互斥等价类判定，含复活分析），否则加载期拒绝
（并行写序竞态）。跳转目标的多个激活来源无需互斥：节点至多执行一次，
重复激活取最新激活记录——激活来源不构成重复写者（写者对按节点计）。
判不出互斥即拒绝——保守方向，禁止放宽（规范 §5.2）。
"""

from __future__ import annotations

from stepagent.dsl.flow import Flow, Node
from stepagent.dsl.path import is_ancestor
from stepagent.validator.api import ValidationError, register_rule
from stepagent.validator.graph import build_graph
from stepagent.validator.mutex import build_oracle
from stepagent.validator.symbolic import analyze


def _writers(flow: Flow) -> list[Node]:
    """全部有写入声明的节点（写者候选）。"""
    return [node for node in flow.nodes if node.writes]


def _regions_overlap(node_a: Node, node_b: Node) -> str | None:
    """返回重叠区域路径（任一对 writes 前缀重叠），无重叠返回 None。"""
    for written_a in node_a.writes:
        for written_b in node_b.writes:
            if is_ancestor(written_a, written_b) or is_ancestor(written_b, written_a):
                return written_a if len(written_a) <= len(written_b) else written_b
    return None


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 12 检查：区域重叠写者对两两运行时互斥。"""
    graph = build_graph(flow)
    ingress = frozenset(node.id for node in flow.nodes if node.type == "IO_INGRESS")
    analysis = analyze(graph, ingress, frozenset())
    if not analysis.may:
        return ()
    oracle = build_oracle(flow, graph, ingress)
    errors: list[ValidationError] = []
    writers = _writers(flow)
    reported: set[tuple[str, str]] = set()
    for i, writer_a in enumerate(writers):
        for writer_b in writers[i + 1 :]:
            overlap = _regions_overlap(writer_a, writer_b)
            if overlap is None:
                continue
            pair: tuple[str, str] = (writer_a.id, writer_b.id)
            if pair in reported:
                continue
            if oracle.is_mutex(writer_a.id, writer_b.id):
                continue
            reported.add(pair)
            errors.append(
                ValidationError(
                    rule=12,
                    message=(
                        f"写入区域 {overlap!r} 的写者 {pair[0]!r} 与 {pair[1]!r}"
                        " 无法判定运行时互斥（单写者不变量——并行写序竞态，"
                        "判不出即拒绝）"
                    ),
                    node_id=pair[0],
                )
            )
    return tuple(errors)


register_rule(check)
