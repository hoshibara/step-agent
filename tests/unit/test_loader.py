"""Flow 装载器测试（任务 2.7；REQ-DSL-001/101–105 验收）。

八类型最小构造样例结构装载通过 + 各类结构错误（非 JSON、type 非八种、
impl 字段缺失、writes 命中 error、挂起类型/IO_INGRESS 声明 timeout 被拒）。
"""

import json
from typing import cast

import pytest

from stepagent import JsonValue
from stepagent.dsl.flow import (
    ApiImpl,
    EgressImpl,
    IngressImpl,
    JudgeHumanImpl,
    JudgeModelImpl,
    ScriptImpl,
    TemplateImpl,
    WaitImpl,
)
from stepagent.dsl.loader import LoadResult, load

FULL_NODES: list[dict[str, JsonValue]] = [
        {
            "id": "ingress",
            "type": "IO_INGRESS",
            "title": "收消息",
            "stage": "INGRESS",
            "writes": ["request"],
            "impl": {
                "channel": "channel://wecom",
                "input_schema": "schema://incoming-msg",
                "mapping": {"msg.body": "request.text", "msg.from": "request.sender"},
                "dedup_key": "msg.id",
            },
        },
        {
            "id": "validate",
            "type": "SCRIPT",
            "title": "格式校验",
            "stage": "PRE",
            "reads": ["request"],
            "writes": ["validation"],
            "impl": {
                "runtime": "python",
                "entry": "scripts/validate.py",
                "args": {"text": "request.text"},
            },
            "timeout": 30,
            "idempotent": True,
            "on_failure": "egress_error",
        },
        {
            "id": "dedup",
            "type": "API",
            "title": "查重验对",
            "stage": "PRE",
            "reads": ["request"],
            "writes": ["duplicates"],
            "impl": {
                "endpoint": "api://ticket/search-dup",
                "method": "GET",
                "params": {"key": "request.text"},
                "response_schema": "schema://dup-search-resp",
                "response_mapping": {"items": "duplicates"},
            },
            "timeout": 5,
            "idempotent": True,
            "on_failure": "egress_error",
        },
        {
            "id": "dup_router",
            "type": "ROUTER",
            "title": "重复?",
            "stage": "PRE",
            "reads": ["duplicates"],
            "branches": [{"when": "duplicates.size > 0", "to": "egress_dup"}],
            "default_to": "judge",
        },
        {
            "id": "judge",
            "type": "JUDGE",
            "title": "定位问题原因",
            "stage": "JUDGE",
            "reads": ["request"],
            "writes": ["verdict"],
            "impl": {
                "backend": "model",
                "prompt": "prompt://judge-root-cause",
                "model": "model://default",
                "output_schema": "schema://verdict",
                "temperature": 0,
                "max_tokens": 800,
            },
            "timeout": 30,
            "retry": 2,
            "on_failure": "egress_error",
        },
        {
            "id": "human_review",
            "type": "JUDGE",
            "title": "人工复核",
            "stage": "JUDGE",
            "reads": ["request", "verdict"],
            "writes": ["verdict_final"],
            "on_failure": "egress_error",
            "impl": {
                "backend": "human",
                "assignee": "role://support-lead",
                "task_schema": "schema://review-task",
                "decision_schema": "schema://verdict",
                "sla_seconds": 3600,
                "on_timeout": "egress_timeout",
            },
        },
        {
            "id": "clarify",
            "type": "IO_WAIT",
            "title": "向用户追问",
            "stage": "JUDGE",
            "reads": ["verdict"],
            "writes": ["clarify_reply"],
            "on_failure": "egress_error",
            "impl": {
                "channel": "channel://wecom",
                "question_schema": "schema://clarify-question",
                "reply_schema": "schema://clarify-reply",
                "sla_seconds": 86400,
                "on_timeout": "judge",
            },
        },
        {
            "id": "render",
            "type": "TEMPLATE",
            "title": "生成工单",
            "stage": "POST",
            "reads": ["request", "verdict_final"],
            "writes": ["ticket_text"],
            "impl": {"template": "template://ticket.md", "engine": "mustache", "strict": True},
            "timeout": 1,
            "idempotent": True,
            "on_failure": "egress_error",
        },
        {
            "id": "egress",
            "type": "IO_EGRESS",
            "title": "发结果",
            "stage": "EGRESS",
            "reads": ["ticket_text", "request.sender"],
            "impl": {
                "channel": "channel://wecom",
                "template": "template://reply.md",
                "target": "request.sender",
            },
            "timeout": 10,
        },
]


def _flow(
    nodes: list[dict[str, JsonValue]], meta: dict[str, JsonValue] | None = None
) -> str:
    obj: dict[str, JsonValue] = {"nodes": cast(JsonValue, list(nodes))}
    if meta is not None:
        obj["meta"] = meta
    return json.dumps(obj, ensure_ascii=False)


def _node(
    node_type: str, impl: dict[str, JsonValue] | None = None, **extra: JsonValue
) -> dict[str, JsonValue]:
    node: dict[str, JsonValue] = {"id": "n1", "type": node_type, "title": "t"}
    node.update(extra)
    if impl is not None:
        node["impl"] = impl
    return node


class Test八类型装载通过:
    def test_全家桶Flow装载通过(self) -> None:
        result = load(_flow(FULL_NODES, {"policy": {"ai_nodes_max": 2}}))
        assert result.errors == ()
        assert result.flow is not None
        assert len(result.flow.nodes) == 9

    def test_各类型impl变体模型化正确(self) -> None:
        result = load(_flow(FULL_NODES))
        assert result.flow is not None
        nodes = {n.id: n for n in result.flow.nodes}
        assert isinstance(nodes["ingress"].impl, IngressImpl)
        assert isinstance(nodes["validate"].impl, ScriptImpl)
        assert isinstance(nodes["dedup"].impl, ApiImpl)
        assert nodes["dup_router"].impl is None
        assert isinstance(nodes["judge"].impl, JudgeModelImpl)
        assert isinstance(nodes["human_review"].impl, JudgeHumanImpl)
        assert isinstance(nodes["clarify"].impl, WaitImpl)
        assert isinstance(nodes["render"].impl, TemplateImpl)
        assert isinstance(nodes["egress"].impl, EgressImpl)

    def test_策略合并进Flow(self) -> None:
        result = load(_flow(FULL_NODES, {"policy": {"ai_nodes_max": 2}}))
        assert result.flow is not None
        assert result.flow.policy.ai_nodes_max.value == 2
        assert result.flow.policy.stage_lint.value == "five_stage"

    def test_多IO_INGRESS端点允许(self) -> None:
        ingress_a: dict[str, JsonValue] = {
            "id": "in_a",
            "type": "IO_INGRESS",
            "title": "a",
            "writes": ["request"],
            "impl": {"channel": "channel://wecom", "input_schema": "schema://s", "mapping": {}},
        }
        ingress_b: dict[str, JsonValue] = {
            "id": "in_b",
            "type": "IO_INGRESS",
            "title": "b",
            "writes": ["request"],
            "impl": {"channel": "event://webhook", "input_schema": "schema://s", "mapping": {}},
        }
        result = load(_flow([ingress_a, ingress_b]))
        assert result.errors == ()
        assert result.flow is not None
        assert len(result.flow.nodes) == 2

    def test_Mapping输入分支(self) -> None:
        result = load({"nodes": []})
        assert result.flow is not None
        assert result.flow.nodes == ()

    def test_同内容不同空白同版本(self) -> None:
        compact = json.dumps({"nodes": FULL_NODES}, sort_keys=True, separators=(",", ":"))
        spaced = json.dumps({"nodes": FULL_NODES}, sort_keys=True, indent=4)
        result_a = load(compact)
        result_b = load(spaced)
        assert result_a.flow is not None
        assert result_b.flow is not None
        assert result_a.flow.version() == result_b.flow.version()

    def test_未知节点键进annotations(self) -> None:
        node = _node("SCRIPT", {"runtime": "python", "entry": "scripts/a.py"})
        node["owner"] = "team-a"
        node["annotations"] = {"priority": "P1"}
        result = load(_flow([node]))
        assert result.flow is not None
        assert result.flow.nodes[0].annotations == {"owner": "team-a", "priority": "P1"}

    def test_meta未识别键透传(self) -> None:
        result = load(_flow([], {"recipe": {"kind": "ticket"}}))
        assert result.flow is not None
        assert result.flow.meta == {"recipe": {"kind": "ticket"}}


class Test顶层结构错误:
    def test_非JSON文本(self) -> None:
        result = load("{not json")
        assert result.flow is None
        assert len(result.errors) == 1
        assert "非合法 JSON" in result.errors[0].message

    def test_顶层非对象(self) -> None:
        result = load("[1, 2]")
        assert result.flow is None
        assert any("顶层结构" in e.message for e in result.errors)

    def test_缺少nodes(self) -> None:
        result = load('{"meta": {}}')
        assert result.flow is None
        assert any("nodes" in e.message for e in result.errors)

    def test_nodes非数组(self) -> None:
        result = load('{"nodes": {"a": 1}}')
        assert result.flow is None
        assert any("nodes" in e.message for e in result.errors)

    def test_meta非对象(self) -> None:
        result = load('{"nodes": [], "meta": 3}')
        assert result.flow is None
        assert any("meta" in e.message for e in result.errors)


class Test节点结构错误:
    def test_type非八种含节点id(self) -> None:
        result = load(_flow([_node("UNKNOWN_TYPE")]))
        assert result.flow is None
        error = result.errors[0]
        assert error.node_id == "n1"
        assert error.rule == 14
        assert "type" in error.message

    def test_缺少title(self) -> None:
        result = load(_flow([{"id": "n1", "type": "SCRIPT"}]))
        assert result.flow is None
        assert any("title" in e.message for e in result.errors)

    def test_缺少id时以索引定位并拒绝(self) -> None:
        """缺 id 报规则 1 错误（定位用索引占位名），不再改写放行。"""
        result = load(_flow([{"type": "SCRIPT", "title": "t"}]))
        assert result.flow is None
        assert result.errors[0].node_id == "nodes[0]"
        assert result.errors[0].rule == 1
        assert "id 必填" in result.errors[0].message

    def test_id空字符串与非字符串被拒(self) -> None:
        for bad in ("", 7, None):
            result = load(_flow([{"id": bad, "type": "SCRIPT", "title": "t"}]))
            assert result.flow is None, bad
            assert any(e.rule == 1 for e in result.errors), bad

    def test_id非snake_case被拒(self) -> None:
        for bad in ("MyNode", "my-node", "1node", "_node", "node$"):
            result = load(_flow([_node("SCRIPT", {"runtime": "python", "entry": "scripts/a.py"}, id=bad)]))
            assert result.flow is None, bad
            assert any("snake_case" in e.message for e in result.errors), bad

    def test_id合法snake_case通过(self) -> None:
        result = load(
            _flow([_node("SCRIPT", {"runtime": "python", "entry": "scripts/a.py"}, id="my_node_1")])
        )
        assert result.flow is not None
        assert result.flow.nodes[0].id == "my_node_1"

    def test_stage非法值(self) -> None:
        node = _node("SCRIPT", {"runtime": "python", "entry": "scripts/a.py"}, stage="FOO")
        result = load(_flow([node]))
        assert result.flow is None
        assert any("stage" in e.message for e in result.errors)

    def test_reads路径非法(self) -> None:
        node = _node("SCRIPT", {"runtime": "python", "entry": "scripts/a.py"}, reads=["a..b"])
        result = load(_flow([node]))
        assert result.flow is None
        assert any("reads" in e.message for e in result.errors)

    def test_非ROUTER声明branches被拒(self) -> None:
        node = _node(
            "SCRIPT",
            {"runtime": "python", "entry": "scripts/a.py"},
            branches=[{"when": "a == 1", "to": "x"}],
        )
        result = load(_flow([node]))
        assert result.flow is None
        assert any("branches" in e.message for e in result.errors)

    def test_ROUTER声明impl被拒(self) -> None:
        node = _node("ROUTER", {"channel": "channel://x"})
        result = load(_flow([node]))
        assert result.flow is None
        assert any("ROUTER 无 impl" in e.message for e in result.errors)

    def test_ROUTER缺default_to被拒(self) -> None:
        node = _node("ROUTER", branches=[{"when": "a == 1", "to": "x"}])
        result = load(_flow([node]))
        assert result.flow is None
        assert any("default_to" in e.message for e in result.errors)

    def test_ROUTER缺branches被拒(self) -> None:
        node = _node("ROUTER", default_to="x")
        result = load(_flow([node]))
        assert result.flow is None
        assert any("branches" in e.message for e in result.errors)

    def test_多节点错误逐节点报告(self) -> None:
        result = load(
            _flow(
                [
                    _node("UNKNOWN_A", id="n1"),
                    _node("SCRIPT", {"runtime": "python", "entry": "scripts/a.py"}, id="n2"),
                    _node("UNKNOWN_C", id="n3"),
                ]
            )
        )
        assert result.flow is None
        node_ids = {e.node_id for e in result.errors}
        assert "n1" in node_ids
        assert "n3" in node_ids


class TestImpl必填缺失:
    def test_IO_INGRESS缺mapping(self) -> None:
        result = load(
            _flow(
                [_node("IO_INGRESS", {"channel": "channel://wecom", "input_schema": "schema://s"})]
            )
        )
        assert result.flow is None
        assert any("mapping" in e.message for e in result.errors)
        assert all(e.node_id == "n1" for e in result.errors)

    def test_IO_EGRESS缺target(self) -> None:
        result = load(
            _flow(
                [_node("IO_EGRESS", {"channel": "channel://wecom", "template": "template://r.md"})]
            )
        )
        assert result.flow is None
        assert any("target" in e.message for e in result.errors)

    def test_IO_WAIT缺sla_seconds(self) -> None:
        result = load(
            _flow(
                [
                    _node(
                        "IO_WAIT",
                        {
                            "channel": "channel://wecom",
                            "question_schema": "schema://q",
                            "reply_schema": "schema://r",
                            "on_timeout": "x",
                        },
                    )
                ]
            )
        )
        assert result.flow is None
        assert any("sla_seconds" in e.message for e in result.errors)

    def test_API缺response_schema(self) -> None:
        result = load(
            _flow(
                [
                    _node(
                        "API",
                        {
                            "endpoint": "api://x",
                            "method": "GET",
                            "response_mapping": {"a": "b"},
                        },
                    )
                ]
            )
        )
        assert result.flow is None
        assert any("response_schema" in e.message for e in result.errors)

    def test_SCRIPT缺entry(self) -> None:
        result = load(_flow([_node("SCRIPT", {"runtime": "python"})]))
        assert result.flow is None
        assert any("entry" in e.message for e in result.errors)

    def test_TEMPLATE缺engine(self) -> None:
        result = load(_flow([_node("TEMPLATE", {"template": "template://t.md"})]))
        assert result.flow is None
        assert any("engine" in e.message for e in result.errors)

    def test_JUDGE_model缺output_schema(self) -> None:
        result = load(
            _flow(
                [
                    _node(
                        "JUDGE",
                        {"backend": "model", "prompt": "prompt://p", "model": "model://m"},
                    )
                ]
            )
        )
        assert result.flow is None
        assert any("output_schema" in e.message for e in result.errors)

    def test_JUDGE_human缺decision_schema(self) -> None:
        result = load(
            _flow(
                [
                    _node(
                        "JUDGE",
                        {
                            "backend": "human",
                            "assignee": "role://r",
                            "task_schema": "schema://t",
                            "on_timeout": "x",
                        },
                    )
                ]
            )
        )
        assert result.flow is None
        assert any("decision_schema" in e.message for e in result.errors)

    def test_JUDGE_human缺sla_seconds装载通过(self) -> None:
        result = load(
            _flow(
                [
                    _node(
                        "JUDGE",
                        {
                            "backend": "human",
                            "assignee": "role://r",
                            "task_schema": "schema://t",
                            "decision_schema": "schema://d",
                            "on_timeout": "x",
                        },
                    )
                ]
            )
        )
        assert result.flow is not None
        assert result.errors == ()
        impl = result.flow.nodes[0].impl
        assert isinstance(impl, JudgeHumanImpl)
        assert impl.sla_seconds is None

    def test_JUDGE_backend非法(self) -> None:
        result = load(_flow([_node("JUDGE", {"backend": "robot"})]))
        assert result.flow is None
        assert any("backend" in e.message for e in result.errors)

    def test_非ROUTER缺impl整体被拒(self) -> None:
        result = load(_flow([_node("SCRIPT")]))
        assert result.flow is None
        assert any("impl" in e.message for e in result.errors)


class Test缺省物化:
    def test_TEMPLATE_strict缺省物化为true(self) -> None:
        result = load(
            _flow([_node("TEMPLATE", {"template": "template://t.md", "engine": "mustache"})])
        )
        assert result.flow is not None
        assert result.errors == ()
        impl = result.flow.nodes[0].impl
        assert isinstance(impl, TemplateImpl)
        assert impl.strict is True

    def test_TEMPLATE_strict显式false保留(self) -> None:
        result = load(
            _flow(
                [
                    _node(
                        "TEMPLATE",
                        {"template": "template://t.md", "engine": "mustache", "strict": False},
                    )
                ]
            )
        )
        assert result.flow is not None
        impl = result.flow.nodes[0].impl
        assert isinstance(impl, TemplateImpl)
        assert impl.strict is False

    def test_JUDGE_model_temperature缺省物化为0(self) -> None:
        result = load(
            _flow(
                [
                    _node(
                        "JUDGE",
                        {
                            "backend": "model",
                            "prompt": "prompt://p",
                            "model": "model://m",
                            "output_schema": "schema://o",
                        },
                    )
                ]
            )
        )
        assert result.flow is not None
        assert result.errors == ()
        impl = result.flow.nodes[0].impl
        assert isinstance(impl, JudgeModelImpl)
        assert impl.temperature == 0


class Test引用与枚举校验:
    def test_input_schema非schema协议被拒(self) -> None:
        result = load(
            _flow(
                [
                    _node(
                        "IO_INGRESS",
                        {
                            "channel": "channel://wecom",
                            "input_schema": "template://s",
                            "mapping": {},
                        },
                    )
                ]
            )
        )
        assert result.flow is None
        assert any("input_schema" in e.message for e in result.errors)

    def test_INGRESS渠道scheme非法被拒(self) -> None:
        result = load(
            _flow(
                [
                    _node(
                        "IO_INGRESS",
                        {"channel": "schema://wecom", "input_schema": "schema://s", "mapping": {}},
                    )
                ]
            )
        )
        assert result.flow is None
        assert any("channel" in e.message for e in result.errors)

    def test_API_method非法枚举被拒(self) -> None:
        result = load(
            _flow(
                [
                    _node(
                        "API",
                        {
                            "endpoint": "api://x",
                            "method": "PATCH",
                            "response_schema": "schema://s",
                            "response_mapping": {},
                        },
                    )
                ]
            )
        )
        assert result.flow is None
        assert any("method" in e.message for e in result.errors)

    def test_SCRIPT_runtime非法枚举被拒(self) -> None:
        result = load(_flow([_node("SCRIPT", {"runtime": "ruby", "entry": "scripts/a.rb"})]))
        assert result.flow is None
        assert any("runtime" in e.message for e in result.errors)

    def test_SCRIPT_entry路径穿越被拒(self) -> None:
        result = load(_flow([_node("SCRIPT", {"runtime": "python", "entry": "../etc/passwd"})]))
        assert result.flow is None
        assert any("entry" in e.message for e in result.errors)


class TestError保留路径:
    def test_writes命中error被拒(self) -> None:
        node = _node("SCRIPT", {"runtime": "python", "entry": "scripts/a.py"}, writes=["error"])
        result = load(_flow([node]))
        assert result.flow is None
        error = result.errors[0]
        assert error.rule == 13
        assert error.node_id == "n1"

    def test_writes命中error子路径被拒(self) -> None:
        node = _node(
            "SCRIPT", {"runtime": "python", "entry": "scripts/a.py"}, writes=["error.code"]
        )
        result = load(_flow([node]))
        assert result.flow is None
        assert any(e.rule == 13 for e in result.errors)

    def test_writes近似词不误伤(self) -> None:
        node = _node(
            "SCRIPT", {"runtime": "python", "entry": "scripts/a.py"}, writes=["errors"]
        )
        result = load(_flow([node]))
        assert result.errors == ()
        assert result.flow is not None

    def test_writes为error祖先不误伤(self) -> None:
        node = _node("SCRIPT", {"runtime": "python", "entry": "scripts/a.py"}, writes=["er"])
        result = load(_flow([node]))
        assert result.errors == ()


class TestTimeout约束:
    @pytest.mark.parametrize(
        "node_type,impl",
        [
            (
                "IO_INGRESS",
                {"channel": "channel://wecom", "input_schema": "schema://s", "mapping": {}},
            ),
            (
                "IO_WAIT",
                {
                    "channel": "channel://wecom",
                    "question_schema": "schema://q",
                    "reply_schema": "schema://r",
                    "sla_seconds": 60,
                    "on_timeout": "x",
                },
            ),
            (
                "JUDGE",
                {
                    "backend": "human",
                    "assignee": "role://r",
                    "task_schema": "schema://t",
                    "decision_schema": "schema://d",
                    "on_timeout": "x",
                },
            ),
        ],
    )
    def test_挂起与INGRESS声明timeout被拒(self, node_type: str, impl: dict[str, JsonValue]) -> None:
        node = _node(node_type, impl, timeout=30)
        result = load(_flow([node]))
        assert result.flow is None
        assert any(e.rule == 11 for e in result.errors)

    def test_JUDGE_model声明timeout允许(self) -> None:
        node = _node(
            "JUDGE",
            {
                "backend": "model",
                "prompt": "prompt://p",
                "model": "model://m",
                "output_schema": "schema://o",
            },
            timeout=30,
        )
        result = load(_flow([node]))
        assert result.errors == ()
        assert result.flow is not None

    def test_挂起类型未声明timeout通过(self) -> None:
        node = _node(
            "IO_WAIT",
            {
                "channel": "channel://wecom",
                "question_schema": "schema://q",
                "reply_schema": "schema://r",
                "sla_seconds": 60,
                "on_timeout": "x",
            },
        )
        result = load(_flow([node]))
        assert result.errors == ()
        assert result.flow is not None


class Test策略错误并入:
    def test_policy非法值装载拒绝(self) -> None:
        result = load(_flow([], {"policy": {"ai_nodes_max": "x"}}))
        assert result.flow is None
        assert any("ai_nodes_max" in e.message for e in result.errors)


class TestLoadResult契约:
    def test_错误时flow为None(self) -> None:
        result: LoadResult = load("{bad")
        assert result.flow is None
        assert len(result.errors) >= 1

    def test_成功时errors为空(self) -> None:
        result = load(_flow(FULL_NODES))
        assert result.flow is not None
        assert result.errors == ()

    def test_错误不抛异常(self) -> None:
        for bad_input in ("", "null", "[]", '{"nodes": [3]}', '{"nodes": [{"type": 1}]}'):
            result = load(bad_input)
            assert result.flow is None
            assert result.errors
