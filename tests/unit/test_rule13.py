"""规则 13 测试：error 保留路径 reads 约束（REQ-VAL-018；设计 §12 规则 13）。

正例：on_failure / on_timeout 目标 reads error；反例：非跳转目标、仅
branches[].to / default_to 目标 reads error。子路径与转义路径判定。
"""

from _flowkit import (
    api_get,
    egress,
    errors_of,
    ingress,
    judge_human,
    rule_errors,
    script,
    wait,
)


class Test规则13正例:
    def test_on_failure目标reads_error通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                egress(reads=("error.code",)),
            ]
        )
        assert rule_errors(errors, 13) == ()

    def test_on_timeout目标reads_error通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                wait("clarify", reads=("request",), writes=("clarify_reply",)),
                egress(reads=("clarify_reply",)),
                egress(node_id="egress_error", reads=("error",)),
                egress(node_id="egress_timeout", reads=("error.occurred_at",)),
            ]
        )
        assert rule_errors(errors, 13) == ()

    def test_非error业务字段不受影响(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                egress(reads=("validation",)),
            ]
        )
        assert rule_errors(errors, 13) == ()


class Test规则13反例:
    def test_非跳转目标reads_error被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                egress(node_id="plain_out", reads=("error.code",)),
                egress(reads=("validation",)),
            ]
        )
        hits = rule_errors(errors, 13)
        assert len(hits) == 1
        assert hits[0].node_id == "plain_out"
        assert hits[0].rule == 13

    def test_数据激活节点reads_error被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                script(
                    "consume",
                    reads=("validation", "error"),
                    writes=("summary",),
                    on_failure="egress",
                ),
                egress(reads=("summary",)),
            ]
        )
        hits = rule_errors(errors, 13)
        assert len(hits) == 1
        assert hits[0].node_id == "consume"

    def test_仅branches目标不具资格被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                {
                    "id": "dup_router",
                    "type": "ROUTER",
                    "title": "分支",
                    "reads": ["duplicates"],
                    "branches": [{"when": "exists duplicates", "to": "egress_dup"}],
                    "default_to": "egress",
                },
                egress(reads=("request",)),
                egress(node_id="egress_dup", reads=("error.code",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 13)
        assert len(hits) == 1
        assert hits[0].node_id == "egress_dup"

    def test_子路径引用error同样检查(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_human(
                    "review",
                    reads=("request", "error.message"),
                    writes=("verdict_final",),
                ),
                egress(reads=("verdict_final",)),
                egress(node_id="egress_error", reads=("request",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 13)
        assert len(hits) == 1
        assert hits[0].node_id == "review"
