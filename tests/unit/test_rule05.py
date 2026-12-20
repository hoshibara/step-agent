"""规则 5 测试：JUDGE 策略预算与契约必填（REQ-VAL-011；设计 §12 规则 5）。

正例：预算内通过、human 不计入预算；反例：超预算、缺 output_schema /
decision_schema（直接构造 Flow 绕过 loader 的防御路径）；severity=soft
时超限走 lint 通道。
"""

from _flowkit import build_flow, egress, errors_of, ingress, judge_human, judge_model, rule_errors

from stepagent.dsl.flow import Flow, JudgeHumanImpl, JudgeModelImpl, Node
from stepagent.dsl.policy import DEFAULT_POLICY
from stepagent.validator import lint, validate
from stepagent.validator.api import ValidationError


def _bare_judge(node_id: str, output_schema: str = "schema://verdict") -> Node:
    return Node(
        id=node_id,
        type="JUDGE",
        title="裸构造",
        impl=JudgeModelImpl(
            backend="model",
            prompt="prompt://x",
            model="model://default",
            output_schema=output_schema,
        ),
    )


def _bare_human(node_id: str, decision_schema: str = "schema://verdict") -> Node:
    return Node(
        id=node_id,
        type="JUDGE",
        title="裸构造",
        impl=JudgeHumanImpl(
            backend="human",
            assignee="role://lead",
            task_schema="schema://task",
            decision_schema=decision_schema,
            on_timeout="egress",
        ),
    )


class Test规则5正例:
    def test_预算内单judge通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=("verdict",)),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 5) == ()

    def test_human不计入预算(self) -> None:
        nodes = [
            ingress(),
            judge_human("review", reads=("request",), writes=("verdict_final",)),
            egress(reads=("verdict_final",)),
            egress(node_id="egress_error", reads=("request",)),
            egress(node_id="egress_timeout", reads=("request",)),
        ]
        errors = errors_of(nodes)
        assert rule_errors(errors, 5) == ()


class Test规则5反例:
    def test_超预算被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_model("judge_a", reads=("request",), writes=("verdict_a",)),
                judge_model("judge_b", reads=("request",), writes=("verdict_b",)),
                egress(reads=("verdict_a",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 5)
        assert len(hits) == 1
        assert "ai_nodes_max" in hits[0].message
        assert hits[0].rule == 5

    def test_策略放开后预算内通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_model("judge_a", reads=("request",), writes=("verdict_a",)),
                judge_model("judge_b", reads=("request",), writes=("verdict_b",)),
                egress(reads=("verdict_a",)),
                egress(node_id="egress_error", reads=("request",)),
            ],
            meta={"policy": {"ai_nodes_max": 2}},
        )
        assert rule_errors(errors, 5) == ()

    def test_策略归零时单个也拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=("verdict",)),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ],
            meta={"policy": {"ai_nodes_max": 0}},
        )
        hits = rule_errors(errors, 5)
        assert len(hits) == 1

    def test_缺output_schema被拒(self) -> None:
        flow = Flow(nodes=(_bare_judge("judge", output_schema=""),), policy=DEFAULT_POLICY)
        hits = rule_errors(validate(flow), 5)
        assert len(hits) == 1
        assert "output_schema" in hits[0].message
        assert hits[0].node_id == "judge"

    def test_缺decision_schema被拒(self) -> None:
        flow = Flow(nodes=(_bare_human("review", decision_schema=""),), policy=DEFAULT_POLICY)
        hits = rule_errors(validate(flow), 5)
        assert len(hits) == 1
        assert "decision_schema" in hits[0].message
        assert hits[0].node_id == "review"


class Test规则5severity消费:
    def test_超预算soft走lint通道(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_model("judge_a", reads=("request",), writes=("verdict_a",)),
                judge_model("judge_b", reads=("request",), writes=("verdict_b",)),
                egress(reads=("verdict_a",)),
                egress(node_id="egress_error", reads=("request",)),
            ],
            meta={"policy": {"ai_nodes_max": {"value": 1, "severity": "soft"}}},
        )
        assert rule_errors(errors, 5) == ()
        flow = _flow_of_two_judges()
        warnings = lint(flow)
        hits = tuple(w for w in warnings if w.rule == 5)
        assert len(hits) == 1
        assert "ai_nodes_max" in hits[0].message

    def test_超预算hard不进lint通道(self) -> None:
        flow = build_flow(
            [
                ingress(),
                judge_model("judge_a", reads=("request",), writes=("verdict_a",)),
                judge_model("judge_b", reads=("request",), writes=("verdict_b",)),
                egress(reads=("verdict_a",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        warnings = lint(flow)
        assert tuple(w for w in warnings if w.rule == 5) == ()


def _flow_of_two_judges() -> Flow:
    return build_flow(
        [
            ingress(),
            judge_model("judge_a", reads=("request",), writes=("verdict_a",)),
            judge_model("judge_b", reads=("request",), writes=("verdict_b",)),
            egress(reads=("verdict_a",)),
            egress(node_id="egress_error", reads=("request",)),
        ],
        meta={"policy": {"ai_nodes_max": {"value": 1, "severity": "soft"}}},
    )


class Test规则5错误模型:
    def test_错误类型与编号(self) -> None:
        errors = errors_of(
            [
                ingress(),
                judge_model("judge_a", reads=("request",), writes=("verdict_a",)),
                judge_model("judge_b", reads=("request",), writes=("verdict_b",)),
                egress(reads=("verdict_a",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 5)
        assert all(isinstance(e, ValidationError) for e in hits)
