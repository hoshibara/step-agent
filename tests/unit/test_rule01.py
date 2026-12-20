"""规则 1 测试：id 唯一与引用完整性（REQ-VAL-002；设计 §12 规则 1）。

正例：合法小图无规则 1 错误；反例：重复 id、on_failure / branches[].to /
default_to / impl.on_timeout 悬空引用各自被拒（断言规则编号 1）。
"""

from _flowkit import (
    api_get,
    egress,
    errors_of,
    ingress,
    judge_human,
    router,
    rule_errors,
    script,
    wait,
)

from stepagent.validator.api import ValidationError


class Test规则1正例:
    def test_合法小图无规则1错误(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                egress(reads=("validation",)),
            ]
        )
        assert rule_errors(errors, 1) == ()

    def test_全部引用字段合法时不报(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                router(
                    "dup_router",
                    reads=("duplicates",),
                    branches=[{"when": "duplicates.size > 0", "to": "egress_dup"}],
                    default_to="egress",
                ),
                egress(reads=("request",)),
                egress(node_id="egress_dup", reads=("request",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 1) == ()


class Test规则1反例:
    def test_重复id被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                ingress(node_id="ingress"),
                egress(reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 1)
        assert len(hits) == 1
        assert "id 重复" in hits[0].message
        assert hits[0].node_id == "ingress"

    def test_on_failure悬空被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="ghost"),
                egress(reads=("validation",)),
            ]
        )
        hits = rule_errors(errors, 1)
        assert len(hits) == 1
        assert "on_failure" in hits[0].message
        assert "ghost" in hits[0].message
        assert hits[0].node_id == "validate"

    def test_branches_to悬空被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                router(
                    "dup_router",
                    reads=("duplicates",),
                    branches=[{"when": "duplicates.size > 0", "to": "ghost"}],
                    default_to="egress",
                ),
                egress(reads=("request",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 1)
        assert len(hits) == 1
        assert "branches[].to" in hits[0].message
        assert hits[0].node_id == "dup_router"

    def test_default_to悬空被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                router(
                    "dup_router",
                    reads=("duplicates",),
                    branches=[],
                    default_to="ghost",
                ),
                egress(reads=("request",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 1)
        assert len(hits) == 1
        assert "default_to" in hits[0].message
        assert hits[0].node_id == "dup_router"

    def test_io_wait的on_timeout悬空被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                wait(
                    "clarify",
                    reads=("request",),
                    writes=("clarify_reply",),
                    on_timeout="ghost",
                ),
                egress(reads=("clarify_reply",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 1)
        assert len(hits) == 1
        assert "impl.on_timeout" in hits[0].message
        assert hits[0].node_id == "clarify"

    def test_judge_human的on_timeout悬空被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_human(
                    "review",
                    reads=("request",),
                    writes=("verdict_final",),
                    on_timeout="ghost",
                ),
                egress(reads=("verdict_final",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 1)
        assert len(hits) == 1
        assert "impl.on_timeout" in hits[0].message
        assert hits[0].node_id == "review"


class Test规则1错误模型:
    def test_错误含规则编号与节点id(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="ghost"),
                egress(reads=("validation",)),
            ]
        )
        hits = rule_errors(errors, 1)
        assert all(isinstance(e, ValidationError) for e in hits)
        assert hits[0].rule == 1
        assert hits[0].node_id is not None
