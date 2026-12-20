"""symbolic 模块测试：may / dominators / 全局 must（REQ-DFX-001；Tech-Design §2.4.3(c)）。

链式必经、菱形分叉（分支不支配汇点）、多端点、不可达保守、must 为
支配全部出口之交。
"""

from stepagent.validator.graph import DerivedGraph
from stepagent.validator.symbolic import analyze, dominators


def _graph(
    nodes: tuple[str, ...],
    data: tuple[tuple[str, str], ...] = (),
    route: tuple[tuple[str, str], ...] = (),
    jump: tuple[tuple[str, str], ...] = (),
) -> DerivedGraph:
    succ: dict[str, set[str]] = {n: set() for n in nodes}
    pred: dict[str, set[str]] = {n: set() for n in nodes}
    for src, dst in data + route + jump:
        succ[src].add(dst)
        pred[dst].add(src)
    return DerivedGraph(
        nodes=nodes,
        succ={k: frozenset(v) for k, v in succ.items()},
        pred={k: frozenset(v) for k, v in pred.items()},
        data_edges=frozenset(data),
        route_edges=frozenset(route),
        jump_edges=frozenset(jump),
    )


class Test必经分析:
    def test_链式必经传递(self) -> None:
        graph = _graph(("a", "b", "c"), data=(("a", "b"), ("b", "c")))
        dom = dominators(graph, frozenset({"a"}))
        assert dom["c"] == frozenset({"a", "b", "c"})
        assert dom["b"] == frozenset({"a", "b"})
        assert dom["a"] == frozenset({"a"})

    def test_菱形分支不支配汇点(self) -> None:
        graph = _graph(
            ("a", "r", "b1", "b2", "c"),
            data=(("a", "r"), ("b1", "c"), ("b2", "c")),
            route=(("r", "b1"), ("r", "b2")),
        )
        dom = dominators(graph, frozenset({"a"}))
        assert dom["c"] == frozenset({"a", "r", "c"})
        assert "b1" not in dom["c"]
        assert "b2" not in dom["c"]

    def test_不可达节点保守全集(self) -> None:
        graph = _graph(("a", "c", "ghost"), data=(("a", "c"),))
        dom = dominators(graph, frozenset({"a"}))
        assert dom["ghost"] == frozenset({"a", "c", "ghost"})

    def test_多源入口各自必经(self) -> None:
        graph = _graph(
            ("i1", "i2", "m", "c"), data=(("i1", "m"), ("i2", "m"), ("m", "c"))
        )
        dom = dominators(graph, frozenset({"i1", "i2"}))
        assert dom["m"] == frozenset({"m"})
        assert dom["c"] == frozenset({"m", "c"})


class Testmay与must:
    def test_may为可达集(self) -> None:
        graph = _graph(
            ("i", "a", "b", "ghost"),
            data=(("i", "a"), ("a", "b")),
        )
        result = analyze(graph, frozenset({"i"}), frozenset({"b"}))
        assert result.may == frozenset({"i", "a", "b"})
        assert "ghost" not in result.may

    def test_must为支配全部出口之交(self) -> None:
        graph = _graph(
            ("i", "a", "b1", "b2", "e1", "e2"),
            data=(("i", "a"), ("a", "b1"), ("a", "b2"), ("b1", "e1"), ("b2", "e2")),
        )
        result = analyze(graph, frozenset({"i"}), frozenset({"e1", "e2"}))
        assert result.must == frozenset({"i", "a"})

    def test_分支互斥节点非must(self) -> None:
        graph = _graph(
            ("i", "r", "b1", "b2", "e"),
            data=(("i", "r"), ("b1", "e"), ("b2", "e")),
            route=(("r", "b1"), ("r", "b2")),
        )
        result = analyze(graph, frozenset({"i"}), frozenset({"e"}))
        assert result.must == frozenset({"i", "r", "e"})
        assert "b1" not in result.must
        assert "b2" not in result.must

    def test_无出口时must为空(self) -> None:
        graph = _graph(("i", "a"), data=(("i", "a"),))
        result = analyze(graph, frozenset({"i"}), frozenset())
        assert result.must == frozenset()
