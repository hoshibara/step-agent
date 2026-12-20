"""TEMPLATE 纯渲染测试（M4b 任务 10.2；REQ-EXE-060–062）。

覆盖：mustache 纯替换子集渲染语义（变量/section/inverted/注释/数组
循环/JSON 序列化）、strict 双态、语法拒绝类、与 validator.template_vars
的变量语法交叉验证、执行器契约（writes 落点/失败码映射/调度闭环）。
"""

from __future__ import annotations

import pytest
from tests.support.builders import mk_egress, mk_flow, mk_ingress, mk_node
from tests.support.fake_executors import produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import TemplateImpl
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.template import (
    TemplateExecutor,
    TemplateRenderError,
    render_mustache,
    template_paths,
)
from stepagent.validator.template_vars import extract_vars


def _mk_ctx(
    snapshot: dict[str, JsonValue] | None = None,
    reads: tuple[str, ...] = (),
    writes: tuple[str, ...] = ("ticket_text",),
    strict: bool | None = True,
    engine: str = "mustache",
    template: str = "template://ticket.md",
) -> ExecutionContext:
    node = mk_node(
        "render",
        "TEMPLATE",
        reads=reads,
        writes=writes,
        impl=TemplateImpl(template=template, engine=engine, strict=strict),
    )
    return ExecutionContext(node=node, snapshot=snapshot or {}, clock=FixedClock())


async def _exec(
    snapshot: dict[str, JsonValue] | None = None,
    *,
    templates: dict[str, str],
    reads: tuple[str, ...] = (),
    writes: tuple[str, ...] = ("ticket_text",),
    strict: bool | None = True,
    engine: str = "mustache",
    template: str = "template://ticket.md",
) -> ExecutorOutcome:
    ctx = _mk_ctx(
        snapshot=snapshot,
        reads=reads,
        writes=writes,
        strict=strict,
        engine=engine,
        template=template,
    )
    return await TemplateExecutor(templates).execute(ctx)


# ---- 渲染语义 ----


def test_render_simple_variable() -> None:
    assert render_mustache("你好 {{name}}", {"name": "世界"}, strict=True) == "你好 世界"


def test_render_nested_path() -> None:
    snap: dict[str, JsonValue] = {"request": {"text": "hi"}}
    assert render_mustache("{{request.text}}!", snap, strict=True) == "hi!"


def test_render_escaped_literal_key() -> None:
    assert render_mustache("{{msg\\.body}}", {"msg.body": "v"}, strict=True) == "v"


def test_render_scalar_stringification() -> None:
    snap: dict[str, JsonValue] = {"b": True, "n": 3, "f": 2.5, "s": None}
    out = render_mustache("[{{b}}][{{n}}][{{f}}][{{s}}]", snap, strict=True)
    assert out == "[true][3][2.5][]"


def test_render_collection_to_json() -> None:
    snap: dict[str, JsonValue] = {"items": [1, "a"], "obj": {"k": "值"}}
    out = render_mustache("{{items}}|{{obj}}", snap, strict=True)
    assert out == '[1,"a"]|{"k":"值"}'


def test_render_section_dict_truthy() -> None:
    text = "{{#verdict}}结论:{{verdict.level}}{{/verdict}}"
    snap: dict[str, JsonValue] = {"verdict": {"level": "L1"}}
    assert render_mustache(text, snap, strict=True) == "结论:L1"


def test_render_section_list_repeats_body() -> None:
    """list 真值循环渲染 body（元素不注入上下文——受限子集文档化限制）。"""
    text = "<{{#items}}·{{/items}}>"
    snap: dict[str, JsonValue] = {"items": [1, 2, 3]}
    assert render_mustache(text, snap, strict=True) == "<···>"


def test_render_section_falsy_skips() -> None:
    text = "A{{#flag}}X{{/flag}}B"
    values: tuple[JsonValue, ...] = (False, None, [], {})
    for value in values:
        snap: dict[str, JsonValue] = {"flag": value}
        assert render_mustache(text, snap, strict=True) == "AB"


def test_render_inverted_section() -> None:
    text = "A{{^flag}}缺失{{/flag}}B"
    assert render_mustache(text, {}, strict=True) == "A缺失B"
    assert render_mustache(text, {"flag": False}, strict=True) == "A缺失B"
    assert render_mustache(text, {"flag": True}, strict=True) == "AB"


def test_render_comment_ignored() -> None:
    assert render_mustache("X{{! 注释 }}Y", {}, strict=True) == "XY"


def test_render_plain_text_passthrough() -> None:
    assert render_mustache("无变量模板。", {}, strict=True) == "无变量模板。"


# ---- strict 双态（REQ-EXE-062）----


def test_strict_missing_variable_raises() -> None:
    with pytest.raises(TemplateRenderError, match="strict 模式变量缺失"):
        render_mustache("{{missing}}", {}, strict=True)


def test_strict_missing_section_guarded_children_raise() -> None:
    with pytest.raises(TemplateRenderError, match="strict 模式变量缺失"):
        render_mustache("{{#a.b}}{{a.b.c}}{{/a.b}}", {}, strict=True)


def test_lenient_missing_variable_empty() -> None:
    assert render_mustache("[{{missing}}]", {}, strict=False) == "[]"
    assert render_mustache("[{{#a}}X{{/a}}]", {}, strict=False) == "[]"


# ---- 语法拒绝（超出受限子集）----


@pytest.mark.parametrize(
    "text",
    [
        "{{{raw}}}",  # 三花括号
        "{{> partial}}",  # partial
        "{{& raw}}",  # 未转义插值
        "{{.}}",  # 隐式迭代器
        "{{#a}}{{/b}}",  # 闭合不匹配
        "{{#a}}X",  # 未闭合
        "{{a..b}}",  # 非法路径
        "{{ }}",  # 空名
    ],
)
def test_invalid_syntax_rejected(text: str) -> None:
    with pytest.raises(TemplateRenderError):
        render_mustache(text, {}, strict=True)


def test_syntax_errors_independent_of_strict() -> None:
    with pytest.raises(TemplateRenderError):
        render_mustache("{{{raw}}}", {}, strict=False)


def test_unguarded_empty_braces_passthrough() -> None:
    """{{}} 不构成合法标签（正则要求至少一字符）——与 validator 同为
    透传盲区（提取为空集），语义一致。"""
    assert render_mustache("a{{}}b", {}, strict=True) == "a{{}}b"
    assert template_paths("a{{}}b") == ()


# ---- 与静态校验共享同一变量语法（交叉验证）----


@pytest.mark.parametrize(
    "text",
    [
        "工单 {{request.text}} 由 {{verdict.level}} 定级",
        "{{#verdict}}{{verdict.level}}{{/verdict}}{{^clarify}}无追问{{/clarify}}",
        "{{! 注释 }}{{msg\\.body}} 尾部",
        "空 {{ }} 与空 {{}}",
    ],
)
def test_paths_agree_with_validator_extraction(text: str) -> None:
    """渲染器与 validator.template_vars 提取同一路径集合（同语法锚定）。

    非法语法（空名等）两侧行为一致：模板合法时集合相等；{{ }} 一侧
    validator 抛 ValueError、渲染侧抛 TemplateRenderError（同拒绝语义）。
    """
    try:
        extracted = {var.path for var in extract_vars(text)}
        rendered_paths = set(template_paths(text))
    except ValueError:
        with pytest.raises(TemplateRenderError):
            template_paths(text)
        return
    assert rendered_paths == extracted


# ---- 执行器契约（REQ-EXE-001/060–062）----


async def test_executor_produces_single_write() -> None:
    outcome = await _exec(
        snapshot={"request": {"text": "hi"}},
        templates={"ticket.md": "工单:{{request.text}}"},
    )
    assert isinstance(outcome, Produced)
    assert len(outcome.writes) == 1
    assert outcome.writes[0].path == "ticket_text"
    assert outcome.writes[0].value == "工单:hi"


async def test_executor_strict_missing_maps_schema_mismatch() -> None:
    outcome = await _exec(
        snapshot={}, templates={"t": "{{x}}"}, template="template://t"
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"


async def test_executor_lenient_missing_renders_empty() -> None:
    outcome = await _exec(
        snapshot={}, strict=False, templates={"t": "[{{x}}]"}, template="template://t"
    )
    assert isinstance(outcome, Produced)
    assert outcome.writes[0].value == "[]"


async def test_executor_missing_asset_maps_infra_failure() -> None:
    outcome = await _exec(snapshot={}, template="template://absent", templates={})
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "模板资产缺失" in outcome.message


async def test_executor_rejects_non_mustache_engine() -> None:
    outcome = await _exec(engine="jinja2", snapshot={}, templates={"t": "{{x}}"})
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


async def test_executor_rejects_multi_writes() -> None:
    outcome = await _exec(
        snapshot={"x": 1}, writes=("a", "b"), templates={"t": "{{x}}"}
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


async def test_executor_rejects_wrong_node_type() -> None:
    ctx = ExecutionContext(node=mk_ingress(), snapshot={}, clock=FixedClock())
    outcome = await TemplateExecutor({"t": "x"}).execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


async def test_executor_internal_exception_maps_infra_failure() -> None:
    class _Broken(TemplateExecutor):
        async def _run(self, ctx: ExecutionContext) -> ExecutorOutcome:
            raise RuntimeError("炸裂")

    node = mk_node(
        "render",
        "TEMPLATE",
        writes=("out",),
        impl=TemplateImpl(template="template://t", engine="mustache"),
    )
    ctx = ExecutionContext(node=node, snapshot={}, clock=FixedClock())
    outcome = await _Broken({"t": "x"}).execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


# ---- 与 engine 调度闭环（writes 落黑板 + 下游激活 + 终态）----


class _PipelineExecutor:
    """组合执行器：ingress 写触发数据，TEMPLATE 交真实执行器，其余放行。"""

    def __init__(self, templates: dict[str, str]) -> None:
        self._template_executor = TemplateExecutor(templates)
        self.calls: list[str] = []

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
        self.calls.append(ctx.node.id)
        if ctx.node.type == "IO_INGRESS":
            return produced({"request": {"text": "hi"}})
        if ctx.node.type == "TEMPLATE":
            return await self._template_executor.execute(ctx)
        return Produced()


async def test_executor_through_engine_pipeline() -> None:
    flow = mk_flow(
        mk_ingress(),
        mk_node(
            "render",
            "TEMPLATE",
            reads=("request",),
            writes=("ticket_text",),
            impl=TemplateImpl(template="template://t", engine="mustache", strict=True),
            on_failure="egress_error",
        ),
        mk_egress("egress", reads=("ticket_text",)),
        mk_egress("egress_error", reads=("error",)),
    )
    executor = _PipelineExecutor({"t": "工单:{{request.text}}"})
    engine = Engine(store=MemoryStore(), registry=registry_of(executor), clock=FixedClock())
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress", payload={}))
    assert engine.state(iid).status == "success"
    store = engine._store
    board = store.board(iid)  # type: ignore[attr-defined]
    assert board["ticket_text"] == "工单:hi"
    assert executor.calls == ["ingress", "render", "egress"]
