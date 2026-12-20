"""规则 12 测试：单写者不变量（REQ-VAL-005；设计 §12 规则 12）。

正例：唯一写者、不同字段不重叠、分叉互斥双写者（锚点 1）、跳转
互斥双写者（锚点 2）、多入口互斥（锚点 3）；反例：无分叉双写者
（REQ-VAL-105）、主路径下游覆盖写（REQ-VAL-104）、复活竞态
（REQ-VAL-103）、子树区域重叠。
"""

from _flowkit import (
    api_get,
    egress,
    errors_of,
    ingress,
    router,
    rule_errors,
    script,
)


class Test规则12正例:
    def test_唯一写者通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                egress(reads=("validation",)),
            ]
        )
        assert rule_errors(errors, 12) == ()

    def test_不同字段不重叠通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("a", reads=("request",), writes=("fa",), on_failure="egress"),
                script("b", reads=("request",), writes=("fb",), on_failure="egress"),
                egress(reads=("fa",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 12) == ()

    def test_分叉互斥双写者通过(self) -> None:
        """ROUTER 分叉：分支内前置写者的下游写同一字段——写者激活
        依赖选边（边支配），两两互斥（锚点 1）。"""
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                router(
                    "r",
                    reads=("duplicates",),
                    branches=[{"when": "exists duplicates", "to": "p1"}],
                    default_to="p2",
                ),
                script("p1", reads=(), writes=("fa",), on_failure="egress"),
                script("w1", reads=("fa",), writes=("result",), on_failure="egress"),
                script("p2", reads=(), writes=("fb",), on_failure="egress"),
                script("w2", reads=("fb",), writes=("result",), on_failure="egress"),
                egress(reads=("result",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 12) == ()

    def test_跳转互斥双写者通过(self) -> None:
        """失败跳转：跳转源写主变体、t 侧修复者（reads error——仅控制
        激活）写跳转变体（锚点 2）。"""
        errors = errors_of(
            [
                ingress(),
                script("s", reads=("request",), writes=("f",), on_failure="r"),
                script("r", reads=("error",), writes=("f",), on_failure="egress"),
                egress(reads=("f",)),
            ]
        )
        assert rule_errors(errors, 12) == ()


class Test规则12反例:
    def test_无分叉双写者被拒(self) -> None:
        """REQ-VAL-105：两并行节点共写一字段且无分叉互斥锚点。"""
        errors = errors_of(
            [
                ingress(),
                script("w1", reads=("request",), writes=("result",), on_failure="egress"),
                script("w2", reads=("request",), writes=("result",), on_failure="egress"),
                egress(reads=("result",)),
            ]
        )
        hits = rule_errors(errors, 12)
        assert len(hits) == 1
        assert "result" in hits[0].message
        assert hits[0].rule == 12
        assert hits[0].node_id is not None

    def test_主路径下游覆盖写被拒(self) -> None:
        """REQ-VAL-104：节点 d 写节点 a 已写的字段，同变体执行。"""
        errors = errors_of(
            [
                ingress(),
                script("a", reads=("request",), writes=("f",), on_failure="egress"),
                script("d", reads=("f",), writes=("f",), on_failure="egress"),
                egress(reads=("f",)),
            ]
        )
        hits = rule_errors(errors, 12)
        assert len(hits) == 1
        assert hits[0].node_id == "a"

    def test_复活竞态被拒(self) -> None:
        """REQ-VAL-103：修复节点（补写复活 d）与其复活下游共写字段。"""
        errors = errors_of(
            [
                ingress(),
                script("s", reads=("request",), writes=("f",), on_failure="r"),
                script("d", reads=("f",), writes=("h",), on_failure="egress"),
                script("r", reads=("error",), writes=("f", "h"), on_failure="egress"),
                egress(reads=("h",)),
            ]
        )
        hits = rule_errors(errors, 12)
        assert len(hits) == 1
        assert "h" in hits[0].message

    def test_子树区域重叠被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("w1", reads=("request",), writes=("f",), on_failure="egress"),
                script("w2", reads=("request",), writes=("f.sub",), on_failure="egress"),
                egress(reads=("f",)),
            ]
        )
        hits = rule_errors(errors, 12)
        assert len(hits) == 1
        assert "f" in hits[0].message

    def test_合流汇合处双写者非互斥被拒(self) -> None:
        """菱形分叉在汇合点之后共写（两分支都到达写者）。"""
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                router(
                    "r",
                    reads=("duplicates",),
                    branches=[{"when": "exists duplicates", "to": "mid"}],
                    default_to="mid",
                ),
                script("mid", reads=("request",), writes=("flag",), on_failure="egress"),
                script("w1", reads=("flag",), writes=("result",), on_failure="egress"),
                script("w2", reads=("flag",), writes=("result",), on_failure="egress"),
                egress(reads=("result",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 12)
        assert len(hits) == 1
