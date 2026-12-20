"""M0a 集成验收（任务 2.8；REQ-COL-060 前半）。

八类型最小构造样例经 ``load`` 全部装载通过 + 各类型非法 impl 全部被拒
（unit 测试固化）——M0 验收前半的回归防线。验收口径：
- 每类型 ≥1 合法构造样例装载通过（flow 非 None、errors 为空）；
- 每类型 ≥1 非法 impl 被拒（flow=None、errors 非空且含节点 id）；
- 八类型同图（含 JUDGE 双 backend）端到端装载通过；
- 装载产物全部 frozen 不可变。
"""

import dataclasses
import json

import pytest

from stepagent import JsonValue
from stepagent.dsl.flow import ScriptImpl
from stepagent.dsl.loader import load

_INGRESS_VALID: dict[str, JsonValue] = {
    "channel": "channel://wecom",
    "input_schema": "schema://incoming-msg",
    "mapping": {"msg.body": "request.text"},
    "dedup_key": "msg.id",
}
_INGRESS_INVALID: dict[str, JsonValue] = {
    "channel": "channel://wecom",
    "mapping": {"msg.body": "request.text"},
}
_EGRESS_VALID: dict[str, JsonValue] = {
    "channel": "channel://wecom",
    "template": "template://reply.md",
    "target": "request.sender",
}
_EGRESS_INVALID: dict[str, JsonValue] = {
    "channel": "channel://wecom",
    "target": "request.sender",
}
_WAIT_VALID: dict[str, JsonValue] = {
    "channel": "channel://wecom",
    "question_schema": "schema://clarify-question",
    "reply_schema": "schema://clarify-reply",
    "sla_seconds": 86400,
    "on_timeout": "judge_low_info",
}
_WAIT_INVALID: dict[str, JsonValue] = {
    "channel": "channel://wecom",
    "question_schema": "schema://clarify-question",
    "reply_schema": "schema://clarify-reply",
    "sla_seconds": 86400,
}
_API_VALID: dict[str, JsonValue] = {
    "endpoint": "api://ticket/search-dup",
    "method": "GET",
    "params": {"key": "request.text"},
    "response_schema": "schema://dup-search-resp",
    "response_mapping": {"items": "duplicates"},
}
_API_INVALID: dict[str, JsonValue] = {
    "endpoint": "api://ticket/search-dup",
    "method": "PATCH",
    "response_schema": "schema://dup-search-resp",
    "response_mapping": {"items": "duplicates"},
}
_SCRIPT_VALID: dict[str, JsonValue] = {
    "runtime": "python",
    "entry": "scripts/validate.py",
    "args": {"text": "request.text"},
    "env_whitelist": ["LANG"],
}
_SCRIPT_INVALID: dict[str, JsonValue] = {
    "runtime": "ruby",
    "entry": "scripts/validate.rb",
}
_TEMPLATE_VALID: dict[str, JsonValue] = {
    "template": "template://ticket.md",
    "engine": "mustache",
    "strict": True,
}
_TEMPLATE_INVALID: dict[str, JsonValue] = {"template": "template://ticket.md"}
_JUDGE_MODEL_VALID: dict[str, JsonValue] = {
    "backend": "model",
    "prompt": "prompt://judge-root-cause",
    "model": "model://default",
    "output_schema": "schema://verdict",
    "temperature": 0,
    "max_tokens": 800,
}
_JUDGE_MODEL_INVALID: dict[str, JsonValue] = {
    "backend": "model",
    "model": "model://default",
    "output_schema": "schema://verdict",
}
_JUDGE_HUMAN_VALID: dict[str, JsonValue] = {
    "backend": "human",
    "assignee": "role://support-lead",
    "task_schema": "schema://review-task",
    "decision_schema": "schema://verdict",
    "sla_seconds": 3600,
    "on_timeout": "egress_timeout",
}
_JUDGE_HUMAN_INVALID: dict[str, JsonValue] = {
    "backend": "human",
    "task_schema": "schema://review-task",
    "decision_schema": "schema://verdict",
    "on_timeout": "egress_timeout",
}

_TYPE_MATRIX: list[tuple[str, dict[str, JsonValue] | None, dict[str, JsonValue] | None]] = [
    ("IO_INGRESS", _INGRESS_VALID, _INGRESS_INVALID),
    ("IO_EGRESS", _EGRESS_VALID, _EGRESS_INVALID),
    ("IO_WAIT", _WAIT_VALID, _WAIT_INVALID),
    ("API", _API_VALID, _API_INVALID),
    ("SCRIPT", _SCRIPT_VALID, _SCRIPT_INVALID),
    ("TEMPLATE", _TEMPLATE_VALID, _TEMPLATE_INVALID),
    ("JUDGE", _JUDGE_MODEL_VALID, _JUDGE_MODEL_INVALID),
    ("JUDGE", _JUDGE_HUMAN_VALID, _JUDGE_HUMAN_INVALID),
]


def _flow_json(nodes: list[dict[str, JsonValue]]) -> str:
    return json.dumps({"nodes": nodes}, ensure_ascii=False)


def _node(node_type: str, impl: dict[str, JsonValue] | None) -> dict[str, JsonValue]:
    node: dict[str, JsonValue] = {"id": "n1", "type": node_type, "title": "t"}
    if impl is not None:
        node["impl"] = impl
    return node


class Test八类型装载矩阵:
    @pytest.mark.parametrize(
        "node_type,valid_impl,invalid_impl",
        _TYPE_MATRIX,
        ids=[
            "IO_INGRESS",
            "IO_EGRESS",
            "IO_WAIT",
            "API",
            "SCRIPT",
            "TEMPLATE",
            "JUDGE_model",
            "JUDGE_human",
        ],
    )
    def test_合法样例装载通过_非法impl被拒(
        self,
        node_type: str,
        valid_impl: dict[str, JsonValue] | None,
        invalid_impl: dict[str, JsonValue] | None,
    ) -> None:
        result = load(_flow_json([_node(node_type, valid_impl)]))
        assert result.flow is not None
        assert result.errors == ()
        assert result.flow.nodes[0].type == node_type

        bad = load(_flow_json([_node(node_type, invalid_impl)]))
        assert bad.flow is None
        assert bad.errors
        assert all(e.node_id == "n1" for e in bad.errors)

    def test_ROUTER合法装载与非法拒绝(self) -> None:
        valid: dict[str, JsonValue] = {
            "id": "r1",
            "type": "ROUTER",
            "title": "分支",
            "reads": ["duplicates"],
            "branches": [{"when": "duplicates.size > 0", "to": "e1"}],
            "default_to": "e2",
        }
        result = load(_flow_json([valid]))
        assert result.flow is not None
        assert result.errors == ()
        assert result.flow.nodes[0].impl is None

        invalid = dict(valid)
        del invalid["default_to"]
        bad = load(_flow_json([invalid]))
        assert bad.flow is None
        assert bad.errors
        assert bad.errors[0].node_id == "r1"


class Test八类型同图端到端:
    def test_八类型同图装载通过(self) -> None:
        nodes: list[dict[str, JsonValue]] = [
            _node("IO_INGRESS", _INGRESS_VALID),
            _node("SCRIPT", _SCRIPT_VALID),
            _node("API", _API_VALID),
            _node("ROUTER", None),
            _node("JUDGE", _JUDGE_MODEL_VALID),
            _node("JUDGE", _JUDGE_HUMAN_VALID),
            _node("IO_WAIT", _WAIT_VALID),
            _node("TEMPLATE", _TEMPLATE_VALID),
            _node("IO_EGRESS", _EGRESS_VALID),
        ]
        for index, node in enumerate(nodes):
            node["id"] = f"node_{index}"
        nodes[3]["branches"] = [{"when": "duplicates.size > 0", "to": "node_8"}]
        nodes[3]["default_to"] = "node_4"
        nodes[3]["reads"] = ["duplicates"]
        result = load(_flow_json(nodes))
        assert result.flow is not None
        assert result.errors == ()
        assert len(result.flow.nodes) == 9

    def test_同图任一类型非法impl整体被拒(self) -> None:
        nodes: list[dict[str, JsonValue]] = [
            _node("IO_INGRESS", _INGRESS_VALID),
            _node("SCRIPT", _SCRIPT_INVALID),
            _node("IO_EGRESS", _EGRESS_VALID),
        ]
        for index, node in enumerate(nodes):
            node["id"] = f"node_{index}"
        result = load(_flow_json(nodes))
        assert result.flow is None
        assert any(e.node_id == "node_1" for e in result.errors)


class Test装载产物不可变:
    def test_节点与impl全部frozen(self) -> None:
        result = load(_flow_json([_node("SCRIPT", _SCRIPT_VALID)]))
        assert result.flow is not None
        node = result.flow.nodes[0]
        assert isinstance(node.impl, ScriptImpl)
        with pytest.raises(dataclasses.FrozenInstanceError):
            node.id = "x"  # type: ignore[misc]
        with pytest.raises(dataclasses.FrozenInstanceError):
            node.impl.runtime = "shell"  # type: ignore[misc]

    def test_Flow对象frozen(self) -> None:
        result = load(_flow_json([_node("SCRIPT", _SCRIPT_VALID)]))
        assert result.flow is not None
        with pytest.raises(dataclasses.FrozenInstanceError):
            result.flow.nodes = ()  # type: ignore[misc]
