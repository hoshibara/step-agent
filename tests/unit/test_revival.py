"""revival 模块测试：复活闭包工作列表（REQ-VAL-007；设计 §12 规则 3）。

跳转隔离与无补写者滞留、t 侧补写者复活、二次复活链、跳转源不写。
"""

from _flowkit import build_flow, egress, ingress, script

from stepagent import JsonValue
from stepagent.validator.graph import build_graph
from stepagent.validator.revival import JumpVariant, revival_closures


def _variant(source: str, flow_nodes: list[dict[str, JsonValue]]) -> JumpVariant:
    flow = build_flow(flow_nodes)
    graph = build_graph(flow)
    variants = revival_closures(flow, graph, frozenset({"ingress"}))
    matches = tuple(v for v in variants if v.source == source)
    assert len(matches) == 1
    return matches[0]


class Test跳转变体:
    def test_无补写者数据下游隔离(self) -> None:
        variant = _variant(
            "s",
            [
                ingress(),
                script("s", reads=("request",), writes=("f1",), on_failure="egress"),
                script("d", reads=("f1",), writes=("f2",), on_failure="egress"),
                egress(reads=("request",)),
            ],
        )
        assert "d" in variant.isolated
        assert "d" not in variant.executed
        assert "s" in variant.silenced

    def test_前缀与t侧进入执行集(self) -> None:
        variant = _variant(
            "s",
            [
                ingress(),
                script("s", reads=("request",), writes=("f1",), on_failure="egress"),
                egress(reads=("request",)),
            ],
        )
        assert "ingress" in variant.executed
        assert "s" in variant.executed
        assert "egress" in variant.executed


class Test复活:
    def test_t侧补写者复活数据下游(self) -> None:
        variant = _variant(
            "s",
            [
                ingress(),
                script("s", reads=("request",), writes=("f1",), on_failure="r"),
                script("d", reads=("f1",), writes=("f2",), on_failure="egress"),
                script("r", reads=("request",), writes=("f1",), on_failure="egress"),
                egress(reads=("f2",)),
            ],
        )
        assert "r" in variant.executed
        assert "d" in variant.executed
        assert "d" not in variant.isolated

    def test_补写者不在t侧不复活(self) -> None:
        variant = _variant(
            "s",
            [
                ingress(),
                script("s", reads=("request",), writes=("f1",), on_failure="egress"),
                script("d", reads=("f1",), writes=("f2",), on_failure="egress"),
                script("r", reads=("request",), writes=("f1",), on_failure="egress"),
                egress(reads=("request",)),
            ],
        )
        # r 不在 egress 可达集（无控制边指向它）——d 的字段无变体写者
        assert "d" in variant.isolated

    def test_二次复活链(self) -> None:
        variant = _variant(
            "s",
            [
                ingress(),
                script("s", reads=("request",), writes=("f1",), on_failure="r"),
                script("d1", reads=("f1",), writes=("g1",), on_failure="egress"),
                script("d2", reads=("g1",), writes=("g2",), on_failure="egress"),
                script("r", reads=("request",), writes=("f1", "g1"), on_failure="egress"),
                egress(reads=("g2",)),
            ],
        )
        assert "d1" in variant.executed
        assert "d2" in variant.executed

    def test_跳转源恒不写(self) -> None:
        variant = _variant(
            "s",
            [
                ingress(),
                script("s", reads=("request",), writes=("f1",), on_failure="egress"),
                egress(reads=("request",)),
            ],
        )
        assert variant.silenced == frozenset({"s"})
