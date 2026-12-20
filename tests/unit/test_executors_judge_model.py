"""JUDGE(model) 执行器测试（M4b；REQ-EXE-070–073）。

FakeModelClient 脚本化输出序列驱动全部重采样路径（REQ-EXE-072）：
客户端异常 → model_error 类、不合 schema → schema_mismatch 类，均可
重试，耗尽以最后一次失败类别映射；prompt 渲染失败/资产缺失不进入
采样循环（重采样同因同果）。无真实网络、无供应商绑定。
"""

from __future__ import annotations

import json
from collections.abc import Sequence

from tests.support.builders import mk_egress, mk_flow, mk_ingress, mk_node
from tests.support.fake_executors import produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import JudgeModelImpl, Node
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.judge_model import (
    JudgeModelExecutor,
    ModelRequest,
    ModelResponse,
)
from stepagent.executors.template import TemplateExecutor
from stepagent.persistence.records import WriteOp

# 与 builders._ENGINE_CONTENT 的 schema://o 同构（level/cause 必写）
_OUTPUT_SCHEMA: JsonValue = {
    "type": "object",
    "properties": {"level": {"type": "string"}, "cause": {"type": "string"}},
    "required": ["level", "cause"],
}


class FakeModelClient:
    """脚本化模型客户端：预置响应/异常序列，记录全部请求供断言。"""

    def __init__(self, outcomes: Sequence[ModelResponse | Exception]) -> None:
        self._outcomes: list[ModelResponse | Exception] = list(outcomes)
        self.requests: list[ModelRequest] = []

    async def complete(self, request: ModelRequest) -> ModelResponse:
        self.requests.append(request)
        if not self._outcomes:
            raise AssertionError("输出序列耗尽——测试编排与 attempts 不符")
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class _Timeout(Exception):
    """模拟供应商客户端超时（协议约定：调用失败以异常表达）。"""


def _resp(payload: object) -> ModelResponse:
    return ModelResponse(text=json.dumps(payload, ensure_ascii=False))


def _node(
    retry: int | None = None,
    writes: tuple[str, ...] = ("verdict",),
    prompt: str = "prompt://t",
    temperature: int | float | None = None,
    max_tokens: int | None = None,
) -> Node:
    return mk_node(
        "judge",
        "JUDGE",
        reads=("request",),
        writes=writes,
        retry=retry,
        idempotent=True,
        on_failure="egress_error",
        impl=JudgeModelImpl(
            backend="model",
            prompt=prompt,
            model="model://t",
            output_schema="schema://o",
            temperature=temperature,
            max_tokens=max_tokens,
        ),
    )


async def _exec(
    snapshot: dict[str, JsonValue],
    client: FakeModelClient,
    node: Node,
    *,
    prompts: dict[str, str] | None = None,
    schemas: dict[str, JsonValue] | None = None,
) -> ExecutorOutcome:
    ctx = ExecutionContext(node=node, snapshot=snapshot, clock=FixedClock())
    executor = JudgeModelExecutor(
        client,
        prompts if prompts is not None else {"t": "关于 {{request.text}} 的判断"},
        schemas if schemas is not None else {"o": _OUTPUT_SCHEMA},
    )
    return await executor.execute(ctx)


# ---- 正常采样（REQ-EXE-070/071）----


async def test_produces_single_write_with_whole_object() -> None:
    client = FakeModelClient([_resp({"level": "L1", "cause": "配置错误"})])
    outcome = await _exec({"request": {"text": "hi"}}, client, _node())
    assert isinstance(outcome, Produced)
    assert outcome.writes == (
        WriteOp(path="verdict", value={"level": "L1", "cause": "配置错误"}),
    )
    assert len(client.requests) == 1
    request = client.requests[0]
    assert request.model == "model://t"
    assert request.prompt == "关于 hi 的判断"
    assert request.temperature == 0.0  # 默认 0（REQ-EXE-071 追求可复现）
    assert request.max_tokens is None


async def test_temperature_and_max_tokens_passthrough() -> None:
    client = FakeModelClient([_resp({"level": "L1", "cause": "x"})])
    await _exec(
        {"request": {"text": "hi"}}, client, _node(temperature=0.7, max_tokens=800)
    )
    assert client.requests[0].temperature == 0.7
    assert client.requests[0].max_tokens == 800


# ---- 重采样语义（REQ-EXE-072）----


async def test_resample_until_schema_valid() -> None:
    """异常、非 JSON、不合 schema 均可重试——重新采样直到合规。"""
    client = FakeModelClient(
        [
            _Timeout("超时"),
            ModelResponse(text="not-json"),
            _resp({"level": "L2"}),  # 缺 cause
            _resp({"level": "L2", "cause": "ok"}),  # 合规
        ]
    )
    outcome = await _exec({"request": {"text": "hi"}}, client, _node(retry=3))
    assert isinstance(outcome, Produced)
    assert len(client.requests) == 4
    assert client.requests[0].prompt == client.requests[3].prompt


async def test_exhausted_model_error() -> None:
    client = FakeModelClient([_Timeout("a"), _Timeout("b")])
    outcome = await _exec({"request": {"text": "hi"}}, client, _node(retry=1))
    assert isinstance(outcome, Failed)
    assert outcome.code == "model_error"
    assert len(client.requests) == 2


async def test_exhausted_schema_mismatch() -> None:
    client = FakeModelClient(
        [ModelResponse(text="not-json"), ModelResponse(text="still-not-json")]
    )
    outcome = await _exec({"request": {"text": "hi"}}, client, _node(retry=1))
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"


async def test_last_failure_category_wins() -> None:
    """耗尽映射以最后一次失败为准（混合序列：异常后不合 schema）。"""
    client = FakeModelClient([_Timeout("a"), ModelResponse(text="not-json")])
    outcome = await _exec({"request": {"text": "hi"}}, client, _node(retry=1))
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"


async def test_retry_zero_single_attempt() -> None:
    client = FakeModelClient([_Timeout("超时")])
    outcome = await _exec({"request": {"text": "hi"}}, client, _node(retry=None))
    assert isinstance(outcome, Failed)
    assert outcome.code == "model_error"
    assert len(client.requests) == 1


# ---- prompt 渲染（采样前完成——不进入重采样循环）----


async def test_prompt_asset_missing_no_sampling() -> None:
    client = FakeModelClient([])
    outcome = await _exec(
        {"request": {"text": "hi"}},
        client,
        _node(),
        prompts={},  # 资产表为空
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "prompt 资产缺失" in outcome.message
    assert client.requests == []


async def test_prompt_variable_missing_maps_schema_mismatch() -> None:
    client = FakeModelClient([])
    outcome = await _exec(
        {},
        client,
        _node(prompt="prompt://missing-var"),
        prompts={"missing-var": "关于 {{request.absent}} 的判断"},
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert client.requests == []


# ---- 挂载语义落点（单 writes 整体 / 多 writes 一一对应）----


async def test_multi_writes_top_level_keys_correspond() -> None:
    client = FakeModelClient([_resp({"a": 1, "b": "x"})])
    outcome = await _exec(
        {"request": {"text": "hi"}},
        client,
        _node(writes=("a", "b")),
        schemas={
            "o": {
                "type": "object",
                "properties": {"a": {"type": "integer"}, "b": {"type": "string"}},
                "required": ["a", "b"],
            }
        },
    )
    assert isinstance(outcome, Produced)
    assert outcome.writes == (
        WriteOp(path="a", value=1),
        WriteOp(path="b", value="x"),
    )


async def test_multi_writes_missing_key_maps_schema_mismatch() -> None:
    client = FakeModelClient([_resp({"a": 1})])
    outcome = await _exec(
        {"request": {"text": "hi"}}, client, _node(writes=("a", "b"))
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"


async def test_multi_writes_non_object_maps_schema_mismatch() -> None:
    client = FakeModelClient([ModelResponse(text='"scalar"')])
    outcome = await _exec(
        {"request": {"text": "hi"}}, client, _node(writes=("a", "b"))
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"


# ---- 结构防御 ----


async def test_wrong_node_type_maps_infra_failure() -> None:
    ctx = ExecutionContext(node=mk_ingress(), snapshot={}, clock=FixedClock())
    outcome = await JudgeModelExecutor(FakeModelClient([]), {}, {}).execute(ctx)
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


# ---- 调度闭环：JUDGE(model) 产出落黑板 + 实例 success----


async def test_engine_pipeline_judge_model_produced() -> None:
    class _Pipeline:
        def __init__(
            self,
            judge: JudgeModelExecutor,
            template: TemplateExecutor,
        ) -> None:
            self._judge = judge
            self._template = template
            self.calls: list[str] = []

        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            self.calls.append(ctx.node.id)
            if ctx.node.type == "IO_INGRESS":
                return produced({"request": {"text": "hi"}})
            if ctx.node.type == "JUDGE":
                return await self._judge.execute(ctx)
            if ctx.node.type == "TEMPLATE":
                return await self._template.execute(ctx)
            return Produced()

    node = _node()
    flow = mk_flow(
        mk_ingress(),
        node,
        mk_egress("egress_main", reads=("verdict",), target="channel://static"),
        mk_egress("egress_error", reads=("error",)),
    )
    client = FakeModelClient([_resp({"level": "L1", "cause": "配置错误"})])
    pipeline = _Pipeline(
        JudgeModelExecutor(client, {"t": "判断:{{request.text}}"}, {"o": _OUTPUT_SCHEMA}),
        TemplateExecutor({"t": "结论 {{verdict.level}}"}),
    )
    engine = Engine(
        store=MemoryStore(), registry=registry_of(pipeline), clock=FixedClock()
    )
    iid = await engine.start(flow, TriggerEvent(endpoint="ingress", payload={}))
    assert engine.state(iid).status == "success"
    board = engine._store.board(iid)  # type: ignore[attr-defined]
    assert board["verdict"] == {"level": "L1", "cause": "配置错误"}
    assert pipeline.calls == ["ingress", "judge", "egress_main"]
