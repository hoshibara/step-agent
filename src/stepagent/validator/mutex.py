"""互斥等价类三锚点判定（REQ-VAL-005/006；设计 §12 规则 3/12）。

写者对 (w1, w2) 运行时互斥 = 所有执行变体中至多一个执行。三个充分
条件锚点（原子判定，sound 但不完备——判不出即拒绝，保守方向，
规范 §5.2）：

1. ROUTER 分叉：w1 的每条激活路径经过 R 的分支边 e_i、w2 的每条
   激活路径经过分支边 e_j（e_i≠e_j，分支含 default）——边支配判定
   （删除该边不可达 ⟺ 每条路径经过该边；数据激活独立于选边，故
   专属区必须是边支配而非分支子图可达）；
2. 跳转边 (s→t)：w1 位于 s 的隔离区（或即 s——跳转变体中恒不写）
   且 w2 仅经该跳转边可达（删除此单边不可达——其余变体不执行）；
3. 不同 IO_INGRESS 端点：w1 仅经端点 a 可达、w2 仅经端点 b 可达
   （每次执行恰好由一个触发）。

跳转目标的多个来源（多条跳转边指向同一目标）无需互斥：节点至多
执行一次，激活来源不构成重复写者。全部判定为预计算的集合查询
（节点数 × 控制边数级别），无执行变体枚举（REQ-DFX-001）。
"""

from __future__ import annotations

from dataclasses import dataclass

from stepagent.dsl.flow import Flow, Node
from stepagent.validator.graph import DerivedGraph, reachable
from stepagent.validator.revival import JumpVariant, revival_closures


@dataclass(frozen=True)
class MutexOracle:
    """互斥判定器（预计算锚点集合的查询面）。"""

    _router_zones: tuple[tuple[frozenset[str], ...], ...]
    _ingress_zones: tuple[frozenset[str], ...]
    _jump_silenced: tuple[frozenset[str], ...]
    _jump_only_via: tuple[frozenset[str], ...]

    def is_mutex(self, w1: str, w2: str) -> bool:
        """写者对是否运行时互斥（任一锚点命中即成立）。"""
        for zones in self._router_zones:
            hit1: int | None = None
            hit2: int | None = None
            for index, zone in enumerate(zones):
                if w1 in zone:
                    hit1 = index
                if w2 in zone:
                    hit2 = index
            if hit1 is not None and hit2 is not None and hit1 != hit2:
                return True
        zone_of_w1 = -1
        zone_of_w2 = -1
        for index, zone in enumerate(self._ingress_zones):
            if w1 in zone:
                zone_of_w1 = index
            if w2 in zone:
                zone_of_w2 = index
        if zone_of_w1 >= 0 and zone_of_w2 >= 0 and zone_of_w1 != zone_of_w2:
            return True
        for silenced, only_via in zip(self._jump_silenced, self._jump_only_via, strict=True):
            if (w1 in silenced and w2 in only_via) or (w2 in silenced and w1 in only_via):
                return True
        return False


def _router_choices(node: Node) -> tuple[str, ...]:
    """ROUTER 的全部分支目标（branches + default，去重保序）。"""
    targets: list[str] = []
    for branch in node.branches:
        if branch.to not in targets:
            targets.append(branch.to)
    if node.default_to is not None and node.default_to not in targets:
        targets.append(node.default_to)
    return tuple(targets)


def build_mutex_oracle(
    flow: Flow, graph: DerivedGraph, ingress: frozenset[str], variants: tuple[JumpVariant, ...]
) -> MutexOracle:
    """预计算三锚点集合（多项式），返回查询面。"""
    # 锚点 1：ROUTER 分支边专属区（边支配：zone(e) = reach(G) - reach(G-{e})
    # ——删除该分支边不可达 ⟺ 每条激活路径经过该边）
    full_reach = reachable(graph, ingress)
    router_zones: list[tuple[frozenset[str], ...]] = []
    for node in flow.nodes:
        if node.type != "ROUTER":
            continue
        choices = _router_choices(node)
        if len(choices) < 2:
            continue
        zones = tuple(
            full_reach
            - reachable(
                graph.without_edges(frozenset({(node.id, target)})), ingress
            )
            for target in choices
        )
        router_zones.append(zones)
    # 锚点 3：INGRESS 端点专属区
    ingress_list = sorted(ingress)
    ingress_reaches = tuple(reachable(graph, frozenset({ep})) for ep in ingress_list)
    ingress_zones = tuple(
        ingress_reaches[i]
        - frozenset().union(
            *(ingress_reaches[j] for j in range(len(ingress_reaches)) if j != i)
        )
        for i in range(len(ingress_reaches))
    )
    # 锚点 2：跳变 silenced（隔离区 ∪ {s}）与 only_via（删除该单边不可达）
    jump_silenced: list[frozenset[str]] = []
    jump_only_via: list[frozenset[str]] = []
    for variant in variants:
        edge = frozenset({(variant.source, variant.target)})
        full = reachable(graph, ingress)
        without_edge = reachable(graph.without_edges(edge), ingress)
        only_via = full - without_edge
        jump_silenced.append(variant.isolated | variant.silenced)
        jump_only_via.append(only_via)
    return MutexOracle(
        _router_zones=tuple(router_zones),
        _ingress_zones=tuple(ingress_zones),
        _jump_silenced=tuple(jump_silenced),
        _jump_only_via=tuple(jump_only_via),
    )


def build_oracle(flow: Flow, graph: DerivedGraph, ingress: frozenset[str]) -> MutexOracle:
    """组装入口：先算复活闭包再建锚点。"""
    variants = revival_closures(flow, graph, ingress)
    return build_mutex_oracle(flow, graph, ingress, variants)
