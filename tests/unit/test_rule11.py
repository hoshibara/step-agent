"""规则 11 测试：类型固定值（REQ-VAL-017；设计 §12 规则 11）。

正例：固定值合规（声明 true / 未声明 / ROUTER 全空 / EGRESS 无
writes / TEMPLATE 失败出口为 EGRESS）；反例：六类固定值违例各自被拒。
"""

from _flowkit import (
    api_get,
    egress,
    errors_of,
    ingress,
    router,
    rule_errors,
    script,
    template,
)

from stepagent import JsonValue
from stepagent.dsl.flow import Flow, IngressImpl, Node, WaitImpl
from stepagent.dsl.policy import DEFAULT_POLICY
from stepagent.validator import validate


def _base_graph(with_render: bool = True) -> list[dict[str, JsonValue]]:
    nodes: list[dict[str, JsonValue]] = [
        ingress(),
        script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
        egress(reads=("validation",)),
    ]
    if with_render:
        nodes.insert(2, template("render", reads=("validation",), writes=("ticket_text",)))
        nodes[3] = egress(reads=("ticket_text",))
    return nodes


class Test规则11正例:
    def test_固定true类型声明true通过(self) -> None:
        errors = errors_of(_base_graph())
        assert rule_errors(errors, 11) == ()

    def test_固定true类型未声明通过(self) -> None:
        nodes = _base_graph(with_render=False)
        for node in nodes:
            node.pop("idempotent", None)
        errors = errors_of(nodes)
        assert rule_errors(errors, 11) == ()

    def test_get未声明idempotent通过(self) -> None:
        nodes = [
            ingress(),
            api_get("dedup", reads=("request",), writes=("duplicates",)),
            egress(reads=("duplicates",)),
        ]
        nodes[1].pop("idempotent", None)
        errors = errors_of(nodes)
        assert rule_errors(errors, 11) == ()

    def test_router全空egress无writes通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                router(
                    "dup_router",
                    reads=("duplicates",),
                    branches=[{"when": "exists duplicates", "to": "egress_dup"}],
                    default_to="egress",
                ),
                egress(reads=("request",)),
                egress(node_id="egress_dup", reads=("request",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 11) == ()


class Test规则11反例:
    def test_template失败出口非egress被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                template(
                    "render", reads=("validation",), writes=("ticket_text",), on_failure="validate"
                ),
                egress(reads=("ticket_text",)),
            ]
        )
        hits = rule_errors(errors, 11)
        assert len(hits) == 1
        assert "IO_EGRESS" in hits[0].message
        assert hits[0].node_id == "render"
        assert hits[0].rule == 11

    def test_script声明idempotent_false被拒(self) -> None:
        nodes = _base_graph(with_render=False)
        nodes[1]["idempotent"] = False
        errors = errors_of(nodes)
        hits = rule_errors(errors, 11)
        assert len(hits) == 1
        assert hits[0].node_id == "validate"

    def test_template声明idempotent_false被拒(self) -> None:
        nodes = _base_graph()
        nodes[2]["idempotent"] = False
        errors = errors_of(nodes)
        hits = rule_errors(errors, 11)
        assert len(hits) == 1
        assert hits[0].node_id == "render"

    def test_judge声明idempotent_false被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                {
                    "id": "judge",
                    "type": "JUDGE",
                    "title": "判断",
                    "reads": ["request"],
                    "writes": ["verdict"],
                    "timeout": 30,
                    "idempotent": False,
                    "on_failure": "egress",
                    "impl": {
                        "backend": "model",
                        "prompt": "prompt://judge-root-cause",
                        "model": "model://default",
                        "output_schema": "schema://verdict",
                    },
                },
                egress(reads=("verdict",)),
            ]
        )
        hits = rule_errors(errors, 11)
        assert len(hits) == 1
        assert hits[0].node_id == "judge"

    def test_get声明idempotent_false被拒(self) -> None:
        nodes = [
            ingress(),
            api_get("dedup", reads=("request",), writes=("duplicates",)),
            egress(reads=("duplicates",)),
        ]
        nodes[1]["idempotent"] = False
        errors = errors_of(nodes)
        hits = rule_errors(errors, 11)
        assert len(hits) == 1
        assert hits[0].node_id == "dedup"

    def test_io_wait声明timeout被拒(self) -> None:
        """结构装载已拒（REQ-DSL-105）；此处走防御路径直接构造 Flow。"""
        node = Node(
            id="clarify",
            type="IO_WAIT",
            title="追问",
            timeout=30,
            impl=WaitImpl(
                channel="channel://wecom",
                question_schema="schema://clarify-question",
                reply_schema="schema://clarify-reply",
                sla_seconds=86400,
                on_timeout="egress",
            ),
        )
        hits = rule_errors(validate(Flow(nodes=(node,), policy=DEFAULT_POLICY)), 11)
        assert len(hits) == 1
        assert hits[0].node_id == "clarify"

    def test_ingress声明timeout被拒(self) -> None:
        node = Node(
            id="ingress",
            type="IO_INGRESS",
            title="触发",
            timeout=5,
            impl=IngressImpl(
                channel="channel://wecom",
                input_schema="schema://incoming-msg",
                mapping={"msg.body": "request.text"},
            ),
        )
        hits = rule_errors(validate(Flow(nodes=(node,), policy=DEFAULT_POLICY)), 11)
        assert len(hits) == 1
        assert hits[0].node_id == "ingress"

    def test_router声明writes被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                {
                    "id": "dup_router",
                    "type": "ROUTER",
                    "title": "分支",
                    "reads": ["duplicates"],
                    "writes": ["route_hint"],
                    "branches": [],
                    "default_to": "egress",
                },
                egress(reads=("request",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 11)
        assert len(hits) == 1
        assert hits[0].node_id == "dup_router"

    def test_router声明timeout被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                {
                    "id": "dup_router",
                    "type": "ROUTER",
                    "title": "分支",
                    "reads": ["duplicates"],
                    "timeout": 5,
                    "branches": [],
                    "default_to": "egress",
                },
                egress(reads=("request",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 11)
        assert len(hits) == 1

    def test_egress声明writes被拒(self) -> None:
        nodes = [ingress(), egress(reads=("request",))]
        nodes[1]["writes"] = ["receipt"]
        errors = errors_of(nodes)
        hits = rule_errors(errors, 11)
        assert len(hits) == 1
        assert hits[0].node_id == "egress"
