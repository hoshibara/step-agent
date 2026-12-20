"""规则 2 测试：reads 字段上游来源（REQ-VAL-003；设计 §12 规则 2）。

正例：直接来源、祖先前缀匹配、error 上下文豁免；反例：悬空 reads、
仅子路径写入不满足祖先方向、自读自写不算上游。
"""

from _flowkit import (
    egress,
    errors_of,
    ingress,
    judge_human,
    rule_errors,
    script,
)


class Test规则2正例:
    def test_直接来源通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                egress(reads=("validation",)),
            ]
        )
        assert rule_errors(errors, 2) == ()

    def test_祖先前缀匹配通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script(
                    "validate",
                    reads=("request.text",),
                    writes=("validation",),
                    on_failure="egress",
                ),
                egress(reads=("validation",)),
            ]
        )
        assert rule_errors(errors, 2) == ()

    def test_error上下文豁免(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                egress(reads=("validation",)),
                egress(node_id="egress_error", reads=("error.code",)),
            ]
        )
        assert rule_errors(errors, 2) == ()


class Test规则2反例:
    def test_悬空reads被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script(
                    "validate",
                    reads=("ghost_field",),
                    writes=("validation",),
                    on_failure="egress",
                ),
                egress(reads=("validation",)),
            ]
        )
        hits = rule_errors(errors, 2)
        assert len(hits) == 1
        assert "ghost_field" in hits[0].message
        assert hits[0].node_id == "validate"
        assert hits[0].rule == 2

    def test_上游仅写子路径不满足(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_human(
                    "review",
                    reads=("request",),
                    writes=("verdict.confidence",),
                    on_failure="egress",
                    on_timeout="egress_timeout",
                ),
                script(
                    "consume",
                    reads=("verdict",),
                    writes=("summary",),
                    on_failure="egress",
                ),
                egress(reads=("summary",)),
                egress(node_id="egress_error", reads=("request",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 2)
        assert len(hits) == 1
        assert "verdict" in hits[0].message
        assert hits[0].node_id == "consume"

    def test_自读自写不算上游(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script(
                    "self_loop",
                    reads=("validation",),
                    writes=("validation",),
                    on_failure="egress",
                ),
                egress(reads=("validation",)),
            ]
        )
        hits = rule_errors(errors, 2)
        assert len(hits) == 1
        assert hits[0].node_id == "self_loop"
