"""规则 7 测试：ROUTER default_to 与表达式字段（REQ-VAL-013；设计 §12 规则 7）。

正例：schema 必写挂载免守卫、exists 守卫；反例：未声明字段、optional
无守卫、内容不可得保守拒绝、语法错误、default_to 缺失。
"""

from _flowkit import egress, errors_of, ingress, judge_model, rule_errors

from stepagent import JsonValue
from stepagent.dsl.flow import Branch, Flow, Node
from stepagent.dsl.policy import DEFAULT_POLICY
from stepagent.validator import validate
from stepagent.validator.content import ContentSource, set_content_source

_VERDICT_REQUIRED: JsonValue = {
    "type": "object",
    "required": ["confidence"],
    "properties": {"confidence": {"type": "number"}},
}
_VERDICT_OPTIONAL: JsonValue = {
    "type": "object",
    "properties": {"confidence": {"type": "number"}},
}


def _router_flow(when: str, reads: tuple[str, ...] = ("verdict",)) -> list[dict[str, JsonValue]]:
    return [
        ingress(),
        judge_model("judge", reads=("request",), writes=("verdict",)),
        {
            "id": "conf_router",
            "type": "ROUTER",
            "title": "阈值分支",
            "reads": list(reads),
            "branches": [{"when": when, "to": "egress_low"}],
            "default_to": "egress",
        },
        egress(reads=("verdict",)),
        egress(node_id="egress_low", reads=("verdict",)),
        egress(node_id="egress_error", reads=("request",)),
    ]


class Test规则7正例:
    def test_schema必写挂载免守卫(self) -> None:
        set_content_source(ContentSource({"verdict": _VERDICT_REQUIRED}, {}, {}))
        errors = errors_of(_router_flow("verdict.confidence < 0.7"))
        assert rule_errors(errors, 7) == ()

    def test_exists守卫通过(self) -> None:
        errors = errors_of(
            _router_flow("exists verdict.confidence and verdict.confidence < 0.7")
        )
        assert rule_errors(errors, 7) == ()

    def test_size运算通过(self) -> None:
        set_content_source(ContentSource({"verdict": _VERDICT_REQUIRED}, {}, {}))
        errors = errors_of(_router_flow("verdict.confidence.size > 0"))
        assert rule_errors(errors, 7) == ()


class Test规则7反例:
    def test_引用未声明字段被拒(self) -> None:
        set_content_source(ContentSource({"verdict": _VERDICT_REQUIRED}, {}, {}))
        errors = errors_of(_router_flow("verdict.confidence < 0.7", reads=("request",)))
        hits = rule_errors(errors, 7)
        assert len(hits) == 1
        assert "未在 reads" in hits[0].message
        assert hits[0].node_id == "conf_router"
        assert hits[0].rule == 7

    def test_optional无守卫被拒(self) -> None:
        set_content_source(ContentSource({"verdict": _VERDICT_OPTIONAL}, {}, {}))
        errors = errors_of(_router_flow("verdict.confidence < 0.7"))
        hits = rule_errors(errors, 7)
        assert len(hits) == 1
        assert "exists 守卫" in hits[0].message

    def test_内容不可得保守拒绝(self) -> None:
        errors = errors_of(_router_flow("verdict.confidence < 0.7"))
        hits = rule_errors(errors, 7)
        assert len(hits) == 1
        assert "exists 守卫" in hits[0].message

    def test_语法错误被拒(self) -> None:
        errors = errors_of(_router_flow("verdict.confidence <"))
        hits = rule_errors(errors, 7)
        assert len(hits) == 1
        assert "语法错误" in hits[0].message

    def test_default_to缺失被拒(self) -> None:
        node = Node(
            id="bare_router",
            type="ROUTER",
            title="裸构造",
            reads=("verdict",),
            branches=(Branch(when="exists verdict.confidence", to="egress"),),
            default_to=None,
        )
        flow = Flow(nodes=(node,), policy=DEFAULT_POLICY)
        hits = rule_errors(validate(flow), 7)
        assert len(hits) == 1
        assert "default_to" in hits[0].message
        assert hits[0].node_id == "bare_router"


class Test规则7回归:
    def test_非法mapping右值不致崩溃(self) -> None:
        """评审 P2-1 回归：非法映射目标路径不挂载、validate 不抛异常。"""
        set_content_source(ContentSource({"dup-search-resp": {"type": "object"}}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                {
                    "id": "dedup",
                    "type": "API",
                    "title": "取数",
                    "reads": ["request"],
                    "writes": ["duplicates"],
                    "timeout": 5,
                    "idempotent": True,
                    "on_failure": "egress",
                    "impl": {
                        "endpoint": "api://ticket/search-dup",
                        "method": "GET",
                        "params": {"key": "request.text"},
                        "response_schema": "schema://dup-search-resp",
                        "response_mapping": {"items": "bad."},
                    },
                },
                {
                    "id": "dup_router",
                    "type": "ROUTER",
                    "title": "分支",
                    "reads": ["duplicates"],
                    "branches": [{"when": "exists duplicates", "to": "egress_dup"}],
                    "default_to": "egress",
                },
                egress(reads=("request",)),
                egress(node_id="egress_dup", reads=("request",)),
            ]
        )
        assert isinstance(errors, tuple)

    def test_互斥多写者并集保守性(self) -> None:
        """评审 P2-1 回归：修复节点（无 schema 来源）与 JUDGE 互斥共写
        同一路径时，该路径并集含形态未知来源 → 子路径引用必须守卫
        （设计 §6.9 全部来源 schema 并集保守判定）。"""
        set_content_source(ContentSource({"verdict": _VERDICT_REQUIRED}, {}, {}))
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=("verdict",)),
                {
                    "id": "repair",
                    "type": "SCRIPT",
                    "title": "修复",
                    "reads": ["error.message"],
                    "writes": ["verdict"],
                    "timeout": 30,
                    "idempotent": True,
                    "on_failure": "egress",
                    "impl": {
                        "runtime": "python",
                        "entry": "scripts/repair.py",
                        "args": {"text": "error.message"},
                    },
                },
                {
                    "id": "conf_router",
                    "type": "ROUTER",
                    "title": "阈值分支",
                    "reads": ["verdict"],
                    "branches": [{"when": "verdict.confidence < 0.7", "to": "egress_low"}],
                    "default_to": "egress",
                },
                egress(reads=("verdict",)),
                egress(node_id="egress_low", reads=("verdict",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 7)
        assert len(hits) == 1
        assert "exists 守卫" in hits[0].message
