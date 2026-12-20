"""规则 8 测试：TEMPLATE 模板变量与 optional 守卫（REQ-VAL-014；设计 §12 规则 8）。

正例：变量 ⊆ reads 且来源 schema 必写、optional 子字段在正向 section
守卫内、SCRIPT 写入顶层变量免守卫（writes 顶层承诺）；反例：变量未
声明、optional 无守卫、祖先 section 不守卫子路径、内容不可得、语法
超子集、section 未闭合/不匹配、section 名未声明；strict 分级：非
strict 走 lint 通道。
"""

from _flowkit import build_flow, egress, errors_of, ingress, judge_model, rule_errors, template

from stepagent import JsonValue
from stepagent.validator import lint
from stepagent.validator.api import ValidationError
from stepagent.validator.content import ContentSource, set_content_source

_VALIDATION_REQUIRED: JsonValue = {
    "type": "object",
    "required": ["text"],
    "properties": {"text": {"type": "string"}},
}
_VALIDATION_OPTIONAL_NOTE: JsonValue = {
    "type": "object",
    "required": ["text"],
    "properties": {"text": {"type": "string"}, "note": {"type": "string"}},
}


def _nodes(
    reads: tuple[str, ...] = ("validation",),
    text: str = "{{validation.text}}",
    strict: bool = True,
) -> list[dict[str, JsonValue]]:
    return [
        ingress(),
        judge_model(
            "judge", reads=("request",), writes=("validation",), output_schema="schema://validation"
        ),
        template("render", reads=reads, writes=("ticket_text",), strict=strict),
        egress(reads=("ticket_text",)),
        egress(node_id="egress_error", reads=("request",)),
    ]


def _render(
    reads: tuple[str, ...] = ("validation",),
    text: str | None = "{{validation.text}}",
    strict: bool = True,
    schema: JsonValue | None = _VALIDATION_REQUIRED,
) -> tuple[ValidationError, ...]:
    schemas: dict[str, JsonValue] = {} if schema is None else {"validation": schema}
    templates: dict[str, str] = {} if text is None else {"ticket.md": text}
    set_content_source(ContentSource(schemas, templates, {}))
    return errors_of(_nodes(reads, text or "", strict))


class Test规则8正例:
    def test_变量声明且schema必写通过(self) -> None:
        errors = _render()
        assert rule_errors(errors, 8) == ()

    def test_optional子字段在section守卫内通过(self) -> None:
        errors = _render(
            text="{{#validation.note}}{{validation.note}}{{/validation.note}}",
            schema=_VALIDATION_OPTIONAL_NOTE,
        )
        assert rule_errors(errors, 8) == ()

    def test_script顶层变量免守卫(self) -> None:
        """SCRIPT 写入路径顶层由 writes 声明承诺（子结构未知仍保守）。"""
        set_content_source(ContentSource({}, {"ticket.md": "{{summary}}"}, {}))
        errors = errors_of(
            [
                ingress(),
                {
                    "id": "summarize",
                    "type": "SCRIPT",
                    "title": "汇总",
                    "reads": ["request"],
                    "writes": ["summary"],
                    "timeout": 30,
                    "idempotent": True,
                    "on_failure": "egress",
                    "impl": {
                        "runtime": "python",
                        "entry": "scripts/summarize.py",
                        "args": {"text": "request.text"},
                    },
                },
                template("render", reads=("summary",), writes=("ticket_text",)),
                egress(reads=("ticket_text",)),
            ]
        )
        assert rule_errors(errors, 8) == ()

    def test_注释与反向section合法通过(self) -> None:
        errors = _render(
            text="{{!说明}}{{^validation.note}}x{{/validation.note}}",
            schema=_VALIDATION_OPTIONAL_NOTE,
        )
        assert rule_errors(errors, 8) == ()


class Test规则8反例:
    def test_变量未在reads声明被拒(self) -> None:
        errors = _render(reads=("request",))
        hits = rule_errors(errors, 8)
        assert len(hits) == 1
        assert "未在 reads" in hits[0].message
        assert hits[0].node_id == "render"
        assert hits[0].rule == 8

    def test_optional子字段无守卫被拒(self) -> None:
        errors = _render(
            text="{{validation.text}} {{validation.note}}",
            schema=_VALIDATION_OPTIONAL_NOTE,
        )
        hits = rule_errors(errors, 8)
        assert len(hits) == 1
        assert "exists 守卫" in hits[0].message

    def test_祖先section不守卫子路径optional(self) -> None:
        errors = _render(
            text="{{#validation}}{{validation.note}}{{/validation}}",
            schema=_VALIDATION_OPTIONAL_NOTE,
        )
        hits = rule_errors(errors, 8)
        assert len(hits) == 1

    def test_script子路径无schema仍要求守卫(self) -> None:
        set_content_source(ContentSource({}, {"ticket.md": "{{summary.text}}"}, {}))
        errors = errors_of(
            [
                ingress(),
                {
                    "id": "summarize",
                    "type": "SCRIPT",
                    "title": "汇总",
                    "reads": ["request"],
                    "writes": ["summary"],
                    "timeout": 30,
                    "idempotent": True,
                    "on_failure": "egress",
                    "impl": {
                        "runtime": "python",
                        "entry": "scripts/summarize.py",
                        "args": {"text": "request.text"},
                    },
                },
                template("render", reads=("summary",), writes=("ticket_text",)),
                egress(reads=("ticket_text",)),
            ]
        )
        hits = rule_errors(errors, 8)
        assert len(hits) == 1
        assert "exists 守卫" in hits[0].message

    def test_模板内容不可得被拒(self) -> None:
        errors = _render(text=None)
        hits = rule_errors(errors, 8)
        assert len(hits) == 1
        assert "内容不可得" in hits[0].message

    def test_语法超出受限子集被拒(self) -> None:
        errors = _render(text="{{.}}")
        hits = rule_errors(errors, 8)
        assert len(hits) == 1
        assert "受限子集" in hits[0].message

    def test_三花括号被拒(self) -> None:
        errors = _render(text="{{{validation.text}}}")
        hits = rule_errors(errors, 8)
        assert len(hits) == 1

    def test_section未闭合被拒(self) -> None:
        errors = _render(text="{{#validation.note}}x")
        hits = rule_errors(errors, 8)
        assert len(hits) == 1
        assert "未闭合" in hits[0].message

    def test_section闭合不匹配被拒(self) -> None:
        errors = _render(text="{{#validation.note}}x{{/validation.text}}")
        hits = rule_errors(errors, 8)
        assert len(hits) == 1
        assert "不匹配" in hits[0].message

    def test_section名未声明被拒(self) -> None:
        errors = _render(text="{{#ghost}}x{{/ghost}}")
        hits = rule_errors(errors, 8)
        assert len(hits) == 1
        assert "ghost" in hits[0].message


class Test规则8strict分级:
    def test_非strict违规走lint通道(self) -> None:
        source = ContentSource(
            {"validation": _VALIDATION_REQUIRED}, {"ticket.md": "{{validation.text}}"}, {}
        )
        set_content_source(source)
        errors = errors_of(_nodes(reads=("request",), strict=False))
        assert rule_errors(errors, 8) == ()
        flow = build_flow(_nodes(reads=("request",), strict=False))
        warnings = lint(flow)
        hits = tuple(w for w in warnings if w.rule == 8)
        assert len(hits) == 1
        assert hits[0].node_id == "render"

    def test_非strict内容不可得仍硬拒绝(self) -> None:
        errors = _render(text=None, strict=False)
        hits = rule_errors(errors, 8)
        assert len(hits) == 1
        assert "内容不可得" in hits[0].message

    def test_strict违规不进lint通道(self) -> None:
        source = ContentSource(
            {"validation": _VALIDATION_REQUIRED}, {"ticket.md": "{{validation.text}}"}, {}
        )
        set_content_source(source)
        flow = build_flow(_nodes(reads=("request",)))
        warnings = lint(flow)
        assert tuple(w for w in warnings if w.rule == 8) == ()
