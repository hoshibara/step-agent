"""规则 4 测试：控制约束与豁免表（REQ-VAL-010；设计 §12 规则 4）。

正例：豁免表内类型、JUDGE(model) retry、EGRESS 可选 on_failure；
反例：跳转目标为 IO_INGRESS / 自身、必填缺失、INGRESS reads 非空、
retry 声明在非法位置。
"""

from _flowkit import (
    api_get,
    egress,
    errors_of,
    ingress,
    judge_human,
    judge_model,
    router,
    rule_errors,
    script,
    wait,
)


class Test规则4正例:
    def test_豁免类型不声明on_failure通过(self) -> None:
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
        assert rule_errors(errors, 4) == ()

    def test_judge_model声明retry通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=("verdict",), retry=2),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 4) == ()

    def test_egress声明on_failure合法通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                egress(reads=("request",), on_failure="egress_error"),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 4) == ()

    def test_挂起类型on_timeout合法通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                wait("clarify", reads=("request",), writes=("clarify_reply",)),
                egress(reads=("clarify_reply",)),
                egress(node_id="egress_error", reads=("request",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 4) == ()


class Test规则4反例:
    def test_on_failure指向INGRESS被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script(
                    "validate",
                    reads=("request",),
                    writes=("validation",),
                    on_failure="ingress",
                ),
                egress(reads=("validation",)),
            ]
        )
        hits = rule_errors(errors, 4)
        assert len(hits) == 1
        assert "IO_INGRESS" in hits[0].message
        assert hits[0].node_id == "validate"

    def test_on_failure指向自身被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script(
                    "validate",
                    reads=("request",),
                    writes=("validation",),
                    on_failure="validate",
                ),
                egress(reads=("validation",)),
            ]
        )
        hits = rule_errors(errors, 4)
        assert len(hits) == 1
        assert "自身" in hits[0].message
        assert hits[0].node_id == "validate"

    def test_on_timeout指向INGRESS被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                wait(
                    "clarify",
                    reads=("request",),
                    writes=("clarify_reply",),
                    on_timeout="ingress",
                ),
                egress(reads=("clarify_reply",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 4)
        assert len(hits) == 1
        assert "impl.on_timeout" in hits[0].message
        assert hits[0].node_id == "clarify"

    def test_on_timeout指向自身被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_human(
                    "review",
                    reads=("request",),
                    writes=("verdict_final",),
                    on_timeout="review",
                ),
                egress(reads=("verdict_final",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 4)
        assert len(hits) == 1
        assert hits[0].node_id == "review"

    def test_必填类型缺on_failure被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure=None),
                egress(reads=("validation",)),
            ]
        )
        hits = rule_errors(errors, 4)
        assert len(hits) == 1
        assert "on_failure" in hits[0].message
        assert hits[0].node_id == "validate"

    def test_INGRESS_reads非空被拒(self) -> None:
        errors = errors_of(
            [
                {
                    "id": "ingress",
                    "type": "IO_INGRESS",
                    "title": "触发",
                    "reads": ["request"],
                    "writes": ["request"],
                    "impl": {
                        "channel": "channel://wecom",
                        "input_schema": "schema://incoming-msg",
                        "mapping": {"msg.body": "request.text"},
                    },
                },
                egress(reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 4)
        assert len(hits) == 1
        assert hits[0].node_id == "ingress"

    def test_script声明retry被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                {
                    "id": "validate",
                    "type": "SCRIPT",
                    "title": "计算",
                    "reads": ["request"],
                    "writes": ["validation"],
                    "timeout": 30,
                    "retry": 2,
                    "idempotent": True,
                    "on_failure": "egress",
                    "impl": {
                        "runtime": "python",
                        "entry": "scripts/validate.py",
                        "args": {"text": "request.text"},
                    },
                },
                egress(reads=("validation",)),
            ]
        )
        hits = rule_errors(errors, 4)
        assert len(hits) == 1
        assert "retry" in hits[0].message
        assert hits[0].node_id == "validate"

    def test_io_wait缺on_failure被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                wait("clarify", reads=("request",), writes=("clarify_reply",), on_failure=None),
                egress(reads=("clarify_reply",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 4)
        assert len(hits) == 1
        assert hits[0].node_id == "clarify"

    def test_judge_human缺on_failure被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_human(
                    "review", reads=("request",), writes=("verdict_final",), on_failure=None
                ),
                egress(reads=("verdict_final",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 4)
        assert len(hits) == 1
        assert hits[0].node_id == "review"

    def test_judge_human声明retry被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                {
                    "id": "review",
                    "type": "JUDGE",
                    "title": "复核",
                    "reads": ["request"],
                    "writes": ["verdict_final"],
                    "retry": 1,
                    "idempotent": True,
                    "on_failure": "egress",
                    "impl": {
                        "backend": "human",
                        "assignee": "role://support-lead",
                        "task_schema": "schema://review-task",
                        "decision_schema": "schema://verdict",
                        "on_timeout": "egress",
                    },
                },
                egress(reads=("verdict_final",)),
            ]
        )
        hits = rule_errors(errors, 4)
        assert len(hits) == 1
        assert hits[0].node_id == "review"
