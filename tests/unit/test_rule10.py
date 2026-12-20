"""规则 10 测试：语义标注 × 类型参考矩阵（REQ-VAL-016；设计 §12 规则 10）。

正例：合法组合、未标注、策略关闭；反例：各类型违例组合给 lint 警告
（soft 默认）、severity=hard 时走硬通道。标注是可选语义标注——引擎
不读，仅风格校验（不阻塞加载）。
"""

from _flowkit import (
    api_get,
    build_flow,
    egress,
    ingress,
    judge_model,
    router,
    rule_errors,
    script,
    template,
    wait,
)

from stepagent import JsonValue
from stepagent.dsl.flow import Flow
from stepagent.validator import lint, validate
from stepagent.validator.api import LintWarning, ValidationError


def _node_with_phase(node: dict[str, JsonValue], phase: str) -> dict[str, JsonValue]:
    patched = dict(node)
    patched["stage"] = phase
    return patched


def _warning_hits(flow: Flow) -> tuple[LintWarning, ...]:
    return tuple(w for w in lint(flow) if w.rule == 10)


class Test规则10正例:
    def test_合法组合无警告(self) -> None:
        flow = build_flow(
            [
                _node_with_phase(ingress(), "INGRESS"),
                _node_with_phase(
                    script(
                        "validate",
                        reads=("request",),
                        writes=("validation",),
                        on_failure="egress",
                    ),
                    "PRE",
                ),
                _node_with_phase(
                    api_get("dedup", reads=("request",), writes=("duplicates",)),
                    "PRE",
                ),
                _node_with_phase(
                    router(
                        "dup_router",
                        reads=("duplicates",),
                        branches=[],
                        default_to="egress",
                    ),
                    "PRE",
                ),
                _node_with_phase(
                    judge_model("judge", reads=("duplicates",), writes=("verdict",)),
                    "JUDGE",
                ),
                _node_with_phase(
                    wait("clarify", reads=("verdict",), writes=("reply",)),
                    "JUDGE",
                ),
                _node_with_phase(
                    template("render", reads=("verdict",), writes=("ticket_text",)),
                    "POST",
                ),
                _node_with_phase(egress(reads=("ticket_text",)), "EGRESS"),
                egress(node_id="egress_error", reads=("request",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        assert _warning_hits(flow) == ()

    def test_未标注不警告(self) -> None:
        flow = build_flow(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                egress(reads=("validation",)),
            ]
        )
        assert _warning_hits(flow) == ()

    def test_策略关闭时违例不警告(self) -> None:
        nodes = [
            _node_with_phase(ingress(), "POST"),
            _node_with_phase(
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                "EGRESS",
            ),
            egress(reads=("validation",)),
        ]
        flow = build_flow(nodes, meta={"policy": {"stage_lint": "off"}})
        assert _warning_hits(flow) == ()


class Test规则10反例:
    def test_入口类型违例给警告(self) -> None:
        flow = build_flow([_node_with_phase(ingress(), "PRE"), egress(reads=("request",))])
        hits = _warning_hits(flow)
        assert len(hits) == 1
        assert hits[0].node_id == "ingress"
        assert hits[0].rule == 10

    def test_判断类型违例给警告(self) -> None:
        flow = build_flow(
            [
                ingress(),
                _node_with_phase(
                    judge_model("judge", reads=("request",), writes=("verdict",)),
                    "PRE",
                ),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = _warning_hits(flow)
        assert len(hits) == 1
        assert hits[0].node_id == "judge"

    def test_出口类型违例给警告(self) -> None:
        flow = build_flow(
            [_node_with_phase(egress(reads=("request",)), "POST"), ingress()]
        )
        hits = _warning_hits(flow)
        assert len(hits) == 1
        assert hits[0].node_id == "egress"

    def test_违例不阻塞加载(self) -> None:
        flow = build_flow([_node_with_phase(ingress(), "PRE"), egress(reads=("request",))])
        assert rule_errors(validate(flow), 10) == ()

    def test_多违例逐一警告(self) -> None:
        flow = build_flow(
            [
                _node_with_phase(ingress(), "PRE"),
                _node_with_phase(
                    script(
                        "validate",
                        reads=("request",),
                        writes=("validation",),
                        on_failure="egress",
                    ),
                    "EGRESS",
                ),
                egress(reads=("validation",)),
            ]
        )
        hits = _warning_hits(flow)
        assert len(hits) == 2
        assert {h.node_id for h in hits} == {"ingress", "validate"}


class Test规则10severity消费:
    def test_hard时违例走硬通道(self) -> None:
        nodes = [_node_with_phase(ingress(), "PRE"), egress(reads=("request",))]
        flow = build_flow(
            nodes, meta={"policy": {"stage_lint": {"value": "five_stage", "severity": "hard"}}}
        )
        hits = rule_errors(validate(flow), 10)
        assert len(hits) == 1
        assert all(isinstance(e, ValidationError) for e in hits)
        assert hits[0].node_id == "ingress"
        assert _warning_hits(flow) == ()

    def test_soft时违例不走硬通道(self) -> None:
        nodes = [_node_with_phase(ingress(), "PRE"), egress(reads=("request",))]
        flow = build_flow(nodes)
        assert rule_errors(validate(flow), 10) == ()
