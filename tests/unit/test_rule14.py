"""规则 14 测试：impl 表达式引用 ⊆ 声明（REQ-VAL-019；设计 §12 规则 14）。

正例：params/args 右值 ⊆ reads、target/assignee 合法或 URI、mapping/
response_mapping 右值 ⊆ writes、dedup_key 不检；反例：各通道越界
引用、非法路径、模板/prompt 变量越界与内容不可得。测试统一注册
模板内容并使 target 与 reads 对齐（隔离被测通道）。
"""

from _flowkit import (
    api_get,
    api_write,
    egress,
    errors_of,
    ingress,
    judge_human,
    judge_model,
    rule_errors,
    script,
    wait,
)

from stepagent import JsonValue
from stepagent.validator.content import ContentSource, set_content_source

_REPLY = {"reply.md": "已处理完毕"}

_MSG_SCHEMA: dict[str, JsonValue] = {
    "type": "object",
    "required": ["msg"],
    "properties": {
        "msg": {
            "type": "object",
            "required": ["body"],
            "properties": {"body": {"type": "string"}},
        }
    },
}


def _source(
    templates: dict[str, str] | None = None, prompts: dict[str, str] | None = None
) -> None:
    if templates is None:
        templates = _REPLY
    if prompts is None:
        prompts = {}
    set_content_source(ContentSource({}, templates, prompts))


class Test规则14正例:
    def test_params与args右值声明通过(self) -> None:
        _source()
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                script(
                    "validate",
                    reads=("duplicates",),
                    writes=("validation",),
                    args={"text": "duplicates.items"},
                    on_failure="egress",
                ),
                egress(reads=("request",)),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 14) == ()

    def test_uri形式target不检(self) -> None:
        _source()
        errors = errors_of(
            [
                ingress(),
                egress(reads=(), target="channel://fixed-queue"),
            ]
        )
        assert rule_errors(errors, 14) == ()

    def test_uri形式assignee不检(self) -> None:
        _source()
        errors = errors_of(
            [
                ingress(),
                {
                    "id": "review",
                    "type": "JUDGE",
                    "title": "复核",
                    "reads": ["request"],
                    "writes": ["verdict_final"],
                    "idempotent": True,
                    "on_failure": "egress",
                    "impl": {
                        "backend": "human",
                        "assignee": "role://support-lead",
                        "task_schema": "schema://review-task",
                        "decision_schema": "schema://verdict",
                        "on_timeout": "egress_error",
                    },
                },
                egress(reads=("verdict_final",), target="verdict_final"),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 14) == ()

    def test_dedup_key不检(self) -> None:
        _source()
        nodes: list[dict[str, JsonValue]] = [
            {
                "id": "ingress",
                "type": "IO_INGRESS",
                "title": "触发",
                "writes": ["request"],
                "impl": {
                    "channel": "channel://wecom",
                    "input_schema": "schema://incoming-msg",
                    "mapping": {"msg.body": "request.text"},
                    "dedup_key": "msg.id",
                },
            },
            egress(reads=("request",)),
        ]
        errors = errors_of(nodes)
        assert rule_errors(errors, 14) == ()

    def test_response_mapping右值声明通过(self) -> None:
        _source()
        errors = errors_of(
            [
                ingress(),
                api_write("create", reads=("request",), writes=("created",)),
                egress(reads=("created",), target="created.id"),
            ]
        )
        assert rule_errors(errors, 14) == ()

    def test_prompt变量声明通过(self) -> None:
        _source(prompts={"judge-root-cause": "{{request}}"})
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=("verdict",)),
                egress(reads=("verdict",), target="verdict.id"),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 14) == ()


class Test规则14反例:
    def test_params右值越界被拒(self) -> None:
        _source()
        nodes = [
            ingress(),
            api_get(
                "dedup",
                reads=("request",),
                writes=("duplicates",),
                params={"key": "ghost"},
            ),
            egress(reads=("request",)),
            egress(node_id="egress_error", reads=("request",)),
        ]
        errors = errors_of(nodes)
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "params" in hits[0].message
        assert hits[0].node_id == "dedup"
        assert hits[0].rule == 14

    def test_args右值越界被拒(self) -> None:
        _source()
        nodes = [
            ingress(),
            script(
                "validate",
                reads=("request",),
                writes=("validation",),
                args={"text": "duplicates"},
                on_failure="egress",
            ),
            egress(reads=("request",)),
        ]
        errors = errors_of(nodes)
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "args" in hits[0].message

    def test_args右值非法路径被拒(self) -> None:
        _source()
        nodes = [
            ingress(),
            script(
                "validate",
                reads=("request",),
                writes=("validation",),
                args={"text": "bad."},
                on_failure="egress",
            ),
            egress(reads=("request",)),
        ]
        errors = errors_of(nodes)
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "非法黑板路径" in hits[0].message

    def test_target越界被拒(self) -> None:
        _source()
        errors = errors_of(
            [
                ingress(),
                egress(reads=("request",), target="duplicates"),
            ]
        )
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "target" in hits[0].message

    def test_egress模板变量越界被拒(self) -> None:
        _source(templates={"reply.md": "{{ghost}}"})
        errors = errors_of(
            [
                ingress(),
                egress(reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "template" in hits[0].message
        assert hits[0].node_id == "egress"

    def test_egress模板内容不可得被拒(self) -> None:
        _source(templates={})
        errors = errors_of(
            [
                ingress(),
                egress(reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "内容不可得" in hits[0].message

    def test_prompt变量越界被拒(self) -> None:
        _source(prompts={"judge-root-cause": "{{ghost}}"})
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=("verdict",)),
                egress(reads=("verdict",), target="verdict.id"),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "prompt" in hits[0].message
        assert hits[0].node_id == "judge"

    def test_prompt内容不可得被拒(self) -> None:
        _source()
        errors = errors_of(
            [
                ingress(),
                judge_model("judge", reads=("request",), writes=("verdict",)),
                egress(reads=("verdict",), target="verdict.id"),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "内容不可得" in hits[0].message

    def test_assignee裸路径越界被拒(self) -> None:
        _source()
        nodes: list[dict[str, JsonValue]] = [
            ingress(),
            {
                "id": "review",
                "type": "JUDGE",
                "title": "复核",
                "reads": ["request"],
                "writes": ["verdict_final"],
                "idempotent": True,
                "on_failure": "egress",
                "impl": {
                    "backend": "human",
                    "assignee": "duplicates",
                    "task_schema": "schema://review-task",
                    "decision_schema": "schema://verdict",
                    "on_timeout": "egress_error",
                },
            },
            egress(reads=("request",)),
            egress(node_id="egress_error", reads=("request",)),
        ]
        errors = errors_of(nodes)
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "assignee" in hits[0].message
        assert hits[0].node_id == "review"

    def test_ingress_mapping右值越界被拒(self) -> None:
        _source()
        nodes: list[dict[str, JsonValue]] = [
            {
                "id": "ingress",
                "type": "IO_INGRESS",
                "title": "触发",
                "writes": ["request"],
                "impl": {
                    "channel": "channel://wecom",
                    "input_schema": "schema://incoming-msg",
                    "mapping": {"msg.body": "duplicates"},
                },
            },
            egress(reads=("request",)),
        ]
        errors = errors_of(nodes)
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "mapping" in hits[0].message
        assert hits[0].node_id == "ingress"

    def test_response_mapping右值越界被拒(self) -> None:
        _source()
        nodes: list[dict[str, JsonValue]] = [
            ingress(),
            {
                "id": "create",
                "type": "API",
                "title": "动作",
                "reads": ["request"],
                "writes": ["created"],
                "timeout": 5,
                "on_failure": "egress",
                "impl": {
                    "endpoint": "api://ticket/create",
                    "method": "POST",
                    "idempotency_key": "request.text",
                    "response_schema": "schema://create-resp",
                    "response_mapping": {"id": "ghost"},
                },
            },
            egress(reads=("created",), target="created.id"),
        ]
        errors = errors_of(nodes)
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "response_mapping" in hits[0].message

class TestSchema组装引用检查:
    """task_schema/question_schema 组装引用 ⊆ reads（设计规则 14 明列）：
    schema 内容中的 mustache 变量经守卫管道校验；纯 JSON Schema 零检查；
    内容不可得跳过。"""

    def test_task_schema组装变量在reads中通过(self) -> None:
        set_content_source(
            ContentSource(
                {
                    "task": {
                        "type": "object",
                        "properties": {
                            "summary": {
                                "type": "string",
                                "description": "结论：{{verdict}}",
                            }
                        },
                    }
                },
                _REPLY,
                {},
            )
        )
        errors = errors_of(
            [
                ingress(),
                _judge_human(reads=("request", "verdict")),
                egress(reads=("verdict_final",), target="verdict_final"),
                egress(node_id="egress_error", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 14) == ()

    def test_task_schema组装变量越界被拒(self) -> None:
        set_content_source(
            ContentSource(
                {"task": {"type": "object", "properties": {"a": {"description": "{{ghost}}"}}}},
                _REPLY,
                {},
            )
        )
        errors = errors_of(
            [ingress(), _judge_human(reads=("request",)), egress(reads=("verdict_final",), target="verdict_final")]
        )
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "task_schema" in hits[0].message

    def test_question_schema组装变量越界被拒(self) -> None:
        set_content_source(
            ContentSource(
                {
                    "question": {
                        "type": "object",
                        "properties": {"q": {"description": "请澄清 {{ghost}}"}},
                    }
                },
                _REPLY,
                {},
            )
        )
        errors = errors_of(
            [
                ingress(),
                wait("clarify", reads=("request",), writes=("clarify_reply",)),
                egress(reads=("request",)),
                egress(node_id="egress_error", reads=("request",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "question_schema" in hits[0].message

    def test_纯JSONSchema零检查(self) -> None:
        set_content_source(
            ContentSource(
                {"task": {"type": "object", "properties": {"a": {"type": "string"}}}},
                _REPLY,
                {},
            )
        )
        errors = errors_of([ingress(), _judge_human(reads=("request",)), egress(reads=("verdict_final",), target="verdict_final")])
        assert rule_errors(errors, 14) == ()

    def test_内容不可得跳过(self) -> None:
        _source()
        errors = errors_of([ingress(), _judge_human(reads=("request",)), egress(reads=("verdict_final",), target="verdict_final")])
        assert rule_errors(errors, 14) == ()


def _judge_human(reads: tuple[str, ...]) -> dict[str, JsonValue]:
    return judge_human("review", reads, ("verdict_final",), on_timeout="egress_error")


class TestIngressMapping左值Schema一致性:
    """mapping 左值每段 ∈ input_schema required（设计 §6.2 运行期承诺封闭）：
    optional 字段合法缺失时投影必失败，而 IO_INGRESS 豁免 on_failure——
    缺口会外溢为实例失败终态，加载期封闭。"""

    def test_左值逐段在required中通过(self) -> None:
        set_content_source(ContentSource({"incoming-msg": _MSG_SCHEMA}, _REPLY, {}))
        errors = errors_of([ingress(), egress(reads=("request",))])
        assert rule_errors(errors, 14) == ()

    def test_顶层段不在required被拒(self) -> None:
        schema = dict(_MSG_SCHEMA)
        del schema["required"]
        set_content_source(ContentSource({"incoming-msg": schema}, _REPLY, {}))
        errors = errors_of([ingress(), egress(reads=("request",))])
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "required" in hits[0].message

    def test_子段不在required被拒(self) -> None:
        schema: JsonValue = {
            "type": "object",
            "required": ["msg"],
            "properties": {
                "msg": {
                    "type": "object",
                    "properties": {"body": {"type": "string"}},
                }
            },
        }
        set_content_source(ContentSource({"incoming-msg": schema}, _REPLY, {}))
        errors = errors_of([ingress(), egress(reads=("request",))])
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "body" in hits[0].message

    def test_anyOf一分支缺required被拒(self) -> None:
        branch_ok = dict(_MSG_SCHEMA)
        branch_bad: JsonValue = {
            "type": "object",
            "required": [],
            "properties": {"msg": {"type": "string"}},
        }
        schema: JsonValue = {"anyOf": [branch_ok, branch_bad]}
        set_content_source(ContentSource({"incoming-msg": schema}, _REPLY, {}))
        errors = errors_of([ingress(), egress(reads=("request",))])
        hits = rule_errors(errors, 14)
        assert len(hits) == 1

    def test_allOf一分支缺required被拒(self) -> None:
        branch_bad: JsonValue = {
            "type": "object",
            "required": [],
            "properties": {"msg": {"type": "string"}},
        }
        schema: JsonValue = {"allOf": [dict(_MSG_SCHEMA), branch_bad]}
        set_content_source(ContentSource({"incoming-msg": schema}, _REPLY, {}))
        errors = errors_of([ingress(), egress(reads=("request",))])
        hits = rule_errors(errors, 14)
        assert len(hits) == 1

    def test_内容不可得跳过(self) -> None:
        """input_schema 未注册时 Guard 按 schema_unknown 拒收，事件到不了
        执行器，缝隙不可达——加载期跳过，不误拒。"""
        _source()
        errors = errors_of([ingress(), egress(reads=("request",))])
        assert rule_errors(errors, 14) == ()

    def test_左值路径非法被拒(self) -> None:
        set_content_source(ContentSource({"incoming-msg": _MSG_SCHEMA}, _REPLY, {}))
        nodes: list[dict[str, JsonValue]] = [
            {
                "id": "ingress",
                "type": "IO_INGRESS",
                "title": "触发",
                "writes": ["request"],
                "impl": {
                    "channel": "channel://wecom",
                    "input_schema": "schema://incoming-msg",
                    "mapping": {"a..b": "request.text"},
                },
            },
            egress(reads=("request",)),
        ]
        errors = errors_of(nodes)
        hits = rule_errors(errors, 14)
        assert len(hits) == 1
        assert "非法消息路径" in hits[0].message
