"""API 执行器测试（M4b；REQ-EXE-040–043）。

覆盖：params 求值（query/JSON body 分流）、幂等键携带与防御、
response_schema anyOf 覆盖 2xx/4xx 异构（REQ-EXE-042）、status 虚拟键
映射进黑板、4xx 业务结果、超时/5xx/网络错误映射（REQ-EXE-043）、
mapping 投影语义（左值缺失跳过/右值越界拒绝）与调度闭环。出站 IO
全部经 httpx.MockTransport——禁真实网络（REQ-EXE-040 测试纪律）。
"""

from __future__ import annotations

import json
from collections.abc import Callable

import httpx
from tests.support.builders import mk_egress, mk_flow, mk_ingress, mk_node
from tests.support.fake_executors import produced, registry_of
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.dsl.flow import ApiImpl, HttpMethod, Node
from stepagent.engine.api import Engine, TriggerEvent
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.api_client import ApiExecutor
from stepagent.persistence.records import WriteOp

# anyOf 覆盖 2xx/4xx 异构形态（REQ-EXE-042）：4xx 分支 required 仅 status
# ——响应体缺失（非 JSON）时仍可合规映射 status 供 ROUTER 分支。
_RESP_SCHEMA: JsonValue = {
    "anyOf": [
        {
            "type": "object",
            "properties": {
                "status": {"const": 200},
                "items": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["status", "items"],
        },
        {
            "type": "object",
            "properties": {
                "status": {"const": 409},
                "reason": {"type": "string"},
            },
            "required": ["status"],
        },
    ]
}

_SCHEMAS: dict[str, JsonValue] = {"dup-search-resp": _RESP_SCHEMA}

_ENDPOINTS: dict[str, str] = {"dup-search": "http://test/dup-search"}


class _Recorder:
    """MockTransport 处理器：记录请求（url/method/头/体）供断言。"""

    def __init__(
        self, responder: Callable[[httpx.Request], httpx.Response]
    ) -> None:
        self.calls: list[httpx.Request] = []
        self._responder = responder

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        return self._responder(request)


def _impl(
    method: HttpMethod = "GET",
    endpoint: str = "api://dup-search",
    params: dict[str, str] | None = None,
    response_schema: str = "schema://dup-search-resp",
    response_mapping: dict[str, str] | None = None,
    idempotency_key: str | None = None,
) -> ApiImpl:
    return ApiImpl(
        endpoint=endpoint,
        method=method,
        params=params if params is not None else {"key": "request.text"},
        response_schema=response_schema,
        response_mapping=response_mapping
        if response_mapping is not None
        else {"items": "duplicates"},
        idempotency_key=idempotency_key,
    )


def _node(impl: ApiImpl, writes: tuple[str, ...] = ("duplicates",)) -> Node:
    return mk_node(
        "dedup",
        "API",
        reads=("request",),
        writes=writes,
        impl=impl,
        timeout=5,
        idempotent=True,
    )


async def _exec(
    snapshot: dict[str, JsonValue],
    responder: Callable[[httpx.Request], httpx.Response],
    impl: ApiImpl,
    *,
    writes: tuple[str, ...] = ("duplicates",),
) -> tuple[ExecutorOutcome, list[httpx.Request]]:
    recorder = _Recorder(responder)
    ctx = ExecutionContext(
        node=_node(impl, writes), snapshot=snapshot, clock=FixedClock()
    )
    client = httpx.AsyncClient(transport=httpx.MockTransport(recorder))
    try:
        executor = ApiExecutor(_ENDPOINTS, client, _SCHEMAS)
        outcome = await executor.execute(ctx)
    finally:
        await client.aclose()
    return outcome, recorder.calls


# ---- params 求值与 method 分流（REQ-EXE-040）----


async def test_get_params_become_query_string() -> None:
    outcome, calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(200, json={"items": ["a", "b"]}),
        _impl(),
    )
    assert isinstance(outcome, Produced)
    assert len(calls) == 1
    assert calls[0].method == "GET"
    assert calls[0].url.params["key"] == "hi"
    assert outcome.writes == (WriteOp(path="duplicates", value=["a", "b"]),)


async def test_get_non_scalar_param_maps_schema_mismatch() -> None:
    outcome, calls = await _exec(
        {"request": {"text": {"nested": 1}}},
        lambda request: httpx.Response(200, json={"items": []}),
        _impl(params={"key": "request.text"}),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert calls == []


async def test_params_missing_maps_schema_mismatch() -> None:
    outcome, calls = await _exec(
        {},
        lambda request: httpx.Response(200, json={"items": []}),
        _impl(params={"key": "request.absent"}),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert calls == []


async def test_post_carries_idempotency_key_and_json_body() -> None:
    outcome, calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(200, json={"items": []}),
        _impl(method="POST", idempotency_key="request.text"),
    )
    assert isinstance(outcome, Produced)
    assert calls[0].method == "POST"
    assert calls[0].headers["Idempotency-Key"] == "hi"
    body = json.loads(calls[0].read().decode())
    assert body == {"key": "hi"}


async def test_write_method_without_key_maps_infra_failure() -> None:
    """加载期规则 6 保证写入类必填；运行期缺失属装配缺陷，不静默。"""
    outcome, calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(200, json={"items": []}),
        _impl(method="POST", idempotency_key=None),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert calls == []


async def test_put_and_delete_carry_idempotency_key() -> None:
    """写入类三分支（POST/PUT/DELETE）均携带 Idempotency-Key 与 JSON 体。"""
    for method in ("PUT", "DELETE"):
        outcome, calls = await _exec(
            {"request": {"text": "hi"}},
            lambda request: httpx.Response(200, json={"items": []}),
            _impl(method=method, idempotency_key="request.text"),
        )
        assert isinstance(outcome, Produced)
        assert calls[0].method == method
        assert calls[0].headers["Idempotency-Key"] == "hi"


async def test_1xx_maps_infra_failure() -> None:
    outcome, _calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(102, json={}),
        _impl(),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


async def test_write_method_key_missing_maps_schema_mismatch() -> None:
    outcome, calls = await _exec(
        {},
        lambda request: httpx.Response(200, json={"items": []}),
        _impl(method="POST", idempotency_key="request.absent"),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert calls == []


async def test_write_method_key_non_string_maps_schema_mismatch() -> None:
    outcome, calls = await _exec(
        {"request": {"text": 42}},
        lambda request: httpx.Response(200, json={"items": []}),
        _impl(method="POST", idempotency_key="request.text"),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert calls == []


# ---- 状态分流（REQ-EXE-043）----


async def test_4xx_is_business_result_with_status_mapping() -> None:
    outcome, calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(409, json={"reason": "dup"}),
        _impl(response_mapping={"status": "dup_status", "items": "duplicates"}),
        writes=("duplicates", "dup_status"),
    )
    assert isinstance(outcome, Produced)
    # 异构形态投影：409 形态无 items——跳过该映射，仅产出存在的字段
    assert outcome.writes == (WriteOp(path="dup_status", value=409),)
    assert calls[0].url.params["key"] == "hi"


async def test_2xx_virtual_status_maps_alongside_body() -> None:
    """status 虚拟键恒为权威 HTTP 状态码——响应体同名键不覆盖。"""
    outcome, _calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(200, json={"status": 999, "items": ["a"]}),
        _impl(response_mapping={"status": "dup_status", "items": "duplicates"}),
        writes=("duplicates", "dup_status"),
    )
    assert isinstance(outcome, Produced)
    assert dict((w.path, w.value) for w in outcome.writes)["dup_status"] == 200


async def test_5xx_maps_infra_failure() -> None:
    outcome, _calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(503, json={"error": "down"}),
        _impl(),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


async def test_3xx_maps_infra_failure() -> None:
    outcome, _calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(302, json={}),
        _impl(),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


async def test_timeout_maps_infra_failure() -> None:
    def _responder(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("连接超时")

    outcome, calls = await _exec({"request": {"text": "hi"}}, _responder, _impl())
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "超时" in outcome.message
    assert len(calls) == 1


async def test_network_error_maps_infra_failure() -> None:
    def _responder(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("网络不可达")

    outcome, _calls = await _exec({"request": {"text": "hi"}}, _responder, _impl())
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "网络" in outcome.message


# ---- response_schema 校验与 mapping 投影（REQ-EXE-040/042）----


async def test_schema_violation_maps_schema_mismatch() -> None:
    outcome, _calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(200, json={"items": "not-array"}),
        _impl(),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"


async def test_non_json_4xx_body_maps_status_only() -> None:
    outcome, _calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(409, text="<html>gateway</html>"),
        _impl(response_mapping={"status": "dup_status"}),
        writes=("duplicates", "dup_status"),
    )
    assert isinstance(outcome, Produced)
    assert outcome.writes == (WriteOp(path="dup_status", value=409),)


async def test_mapping_target_outside_writes_maps_schema_mismatch() -> None:
    outcome, _calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(200, json={"items": ["a"]}),
        _impl(response_mapping={"items": "other_path"}),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "schema_mismatch"
    assert "未被 writes 声明覆盖" in outcome.message


# ---- 资产与结构防御 ----


async def test_missing_endpoint_asset_maps_infra_failure() -> None:
    outcome, _calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(200, json={"items": []}),
        _impl(endpoint="api://absent"),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "接口资产缺失" in outcome.message


async def test_missing_response_schema_asset_maps_infra_failure() -> None:
    outcome, _calls = await _exec(
        {"request": {"text": "hi"}},
        lambda request: httpx.Response(200, json={"items": []}),
        _impl(response_schema="schema://absent"),
    )
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


async def test_wrong_node_type_maps_infra_failure() -> None:
    ctx = ExecutionContext(node=mk_ingress(), snapshot={}, clock=FixedClock())
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    try:
        outcome = await ApiExecutor(_ENDPOINTS, client, _SCHEMAS).execute(ctx)
    finally:
        await client.aclose()
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


# ---- 调度闭环：API 产出落黑板 + 实例 success----


async def test_engine_pipeline_api_produced_lands_on_board() -> None:
    class _Pipeline:
        def __init__(self, api: ApiExecutor) -> None:
            self._api = api
            self.calls: list[str] = []

        async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
            self.calls.append(ctx.node.id)
            if ctx.node.type == "IO_INGRESS":
                return produced({"request": {"text": "hi"}})
            if ctx.node.type == "API":
                return await self._api.execute(ctx)
            return Produced()

    node = mk_node(
        "dedup",
        "API",
        reads=("request",),
        writes=("duplicates",),
        impl=_impl(),
        on_failure="egress_error",
    )
    flow = mk_flow(
        mk_ingress(),
        node,
        mk_egress("egress_main", reads=("duplicates",), target="channel://static"),
        mk_egress("egress_error", reads=("error",)),
    )
    recorder = _Recorder(lambda request: httpx.Response(200, json={"items": ["a", "b"]}))
    client = httpx.AsyncClient(transport=httpx.MockTransport(recorder))
    try:
        pipeline = _Pipeline(ApiExecutor(_ENDPOINTS, client, _SCHEMAS))
        engine = Engine(
            store=MemoryStore(), registry=registry_of(pipeline), clock=FixedClock()
        )
        iid = await engine.start(flow, TriggerEvent(endpoint="ingress", payload={}))
        board = engine._store.board(iid)  # type: ignore[attr-defined]
    finally:
        await client.aclose()
    assert engine.state(iid).status == "success"
    assert board["duplicates"] == ["a", "b"]
    assert pipeline.calls == ["ingress", "dedup", "egress_main"]
