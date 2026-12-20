"""规则 9 测试：挂载语义（REQ-VAL-015；设计 §12 规则 9）。

正例：单 writes 任意 schema、多 writes 一一对应；反例：无 writes
挂载点、内容不可得、非 object、properties 缺路径/多余、properties
为空。三类挂载节点（model/human/wait）逐一覆盖。
"""

from _flowkit import (
    egress,
    errors_of,
    ingress,
    judge_human,
    judge_model,
    rule_errors,
    wait,
)

from stepagent import JsonValue
from stepagent.validator.content import ContentSource, set_content_source

_VERDICT: JsonValue = {
    "type": "object",
    "required": ["confidence"],
    "properties": {"confidence": {"type": "number"}},
}
_TWO_PATH: JsonValue = {
    "type": "object",
    "required": ["verdict", "comment"],
    "properties": {
        "verdict": {"type": "string"},
        "comment": {"type": "string"},
    },
}
_TWO_PATH_EXTRA: JsonValue = {
    "type": "object",
    "properties": {
        "verdict": {"type": "string"},
        "comment": {"type": "string"},
        "ghost": {"type": "string"},
    },
}
_SCALAR: JsonValue = {"type": "string"}


class Test规则9正例:
    def test_单writes任意schema通过(self) -> None:
        set_content_source(ContentSource({"verdict": _VERDICT}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=("verdict",)),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 9) == ()

    def test_单writes标量schema通过(self) -> None:
        set_content_source(ContentSource({"summary": _SCALAR}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                judge_model(
                    "judge",
                    reads=("request",),
                    writes=("summary",),
                    output_schema="schema://summary",
                ),
                egress(reads=("summary",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 9) == ()

    def test_多writes一一对应通过(self) -> None:
        set_content_source(ContentSource({"two": _TWO_PATH}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                judge_model(
                    "judge",
                    reads=("request",),
                    writes=("verdict", "comment"),
                    output_schema="schema://two",
                ),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 9) == ()

    def test_三类挂载节点均检查(self) -> None:
        set_content_source(
            ContentSource({"verdict": _VERDICT, "clarify-reply": _VERDICT}, {}, {})
        )
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=("verdict",)),
                wait("clarify", reads=("request",), writes=("clarify_reply",)),
                judge_human(
                    "review",
                    reads=("request",),
                    writes=("verdict_final",),
                ),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        # 挂载点均合法（rule9 无错误；其余规则错误与本规则无关）
        assert rule_errors(errors, 9) == ()


class Test规则9反例:
    def test_无writes挂载点被拒(self) -> None:
        set_content_source(ContentSource({"verdict": _VERDICT}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=()),
                egress(reads=("request",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 9)
        assert len(hits) == 1
        assert "挂载点" in hits[0].message
        assert hits[0].node_id == "judge"
        assert hits[0].rule == 9

    def test_内容不可得被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=("verdict",)),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 9)
        assert len(hits) == 1
        assert "内容不可得" in hits[0].message

    def test_多writes非object被拒(self) -> None:
        set_content_source(ContentSource({"two": _SCALAR}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                judge_model(
                    "judge",
                    reads=("request",),
                    writes=("verdict", "comment"),
                    output_schema="schema://two",
                ),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 9)
        assert len(hits) == 1
        assert "properties" in hits[0].message or "object" in hits[0].message

    def test_多writes缺挂载字段被拒(self) -> None:
        set_content_source(ContentSource({"two": _VERDICT}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                judge_model(
                    "judge",
                    reads=("request",),
                    writes=("verdict", "comment"),
                    output_schema="schema://two",
                ),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 9)
        assert len(hits) == 1
        assert "缺挂载字段" in hits[0].message
        assert "comment" in hits[0].message

    def test_顶层字段多余被拒(self) -> None:
        set_content_source(ContentSource({"two": _TWO_PATH_EXTRA}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                judge_model(
                    "judge",
                    reads=("request",),
                    writes=("verdict", "comment"),
                    output_schema="schema://two",
                ),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 9)
        assert len(hits) == 1
        assert "ghost" in hits[0].message

    def test_io_wait挂载违规被拒(self) -> None:
        set_content_source(ContentSource({}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                wait("clarify", reads=("request",), writes=("clarify_reply",)),
                egress(reads=("clarify_reply",)),
                egress(node_id="egress_error", reads=("request",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 9)
        assert len(hits) == 1
        assert hits[0].node_id == "clarify"

    def test_judge_human挂载违规被拒(self) -> None:
        set_content_source(ContentSource({}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                judge_human("review", reads=("request",), writes=("verdict_final",)),
                egress(reads=("verdict_final",)),
                egress(node_id="egress_error", reads=("request",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 9)
        assert len(hits) == 1
        assert hits[0].node_id == "review"
