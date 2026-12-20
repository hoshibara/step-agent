"""API 执行器（REQ-EXE-040–043；设计 §6.5）。

唯一出站 IO 为组合根注入的 ``httpx.AsyncClient``（测试经
httpx.MockTransport，禁真实网络）。语义要点：

- params 求值：黑板字段路径导航（与加载期 parse_path 校验同构——
  求值原语 snapshot_lookup，映射值是字段路径而非布尔表达式）；任一
  表达式未命中 → schema_mismatch（reads 承诺与实际快照不符）；
- method 分流：GET → params 作 query 参数（标量值：bool → true/false、
  数值 → JSON 文本；集合/null → schema_mismatch）；写入类
  （POST/PUT/DELETE）→ params 作 JSON 请求体并携带 Idempotency-Key
  头（幂等键表达式求值；加载期规则 6 保证必填，运行期缺失属装配
  缺陷 → infra_failure）；
- 响应先过 response_schema（Draft 2020-12，执行器内校验）再按
  response_mapping 投影进黑板，不整体透传（REQ-EXE-040）；HTTP 状态
  码以虚拟键 ``status`` 注入响应导航源且恒为权威值——响应体同名键被
  覆盖、覆盖先于校验（response_schema 无法表达对体自身 status 的校验，
  REQ-EXE-042 既定取舍）——2xx 与 4xx 响应体异构时 response_schema 用
  anyOf 覆盖两种形态（REQ-EXE-042）；
- mapping 投影语义：左值（响应字段路径）缺失则跳过该映射——异构
  形态下仅该形态存在的字段产出（status 恒存在，供 ROUTER 分支）；
  右值未被 writes 覆盖属装配缺陷 → schema_mismatch（与 engine 契约
  把守同码）；
- 状态分流（REQ-EXE-043）：2xx/4xx 都是"响应"——4xx 视为业务结果；
  超时/5xx/网络错误/1xx/3xx → Failed(infra_failure)，由 engine 决策
  on_failure 或失败终态；
- 响应体非 JSON 时按 ``{"status": code}`` 参与校验与映射；节点
  timeout 声明为单次请求超时（秒）。
"""

from __future__ import annotations

import json
from collections.abc import Mapping

import httpx
from httpx import USE_CLIENT_DEFAULT

from stepagent import JsonValue
from stepagent.dsl.errors import ValidationError
from stepagent.dsl.flow import ApiImpl, Node
from stepagent.dsl.path import is_ancestor
from stepagent.dsl.refs import parse_ref
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.base import (
    BaseExecutor,
    MissingField,
    Snapshot,
    schema_error,
    snapshot_lookup,
)
from stepagent.persistence.records import WriteOp

_WRITE_METHODS: frozenset[str] = frozenset({"POST", "PUT", "DELETE"})

_IDEMPOTENCY_HEADER: str = "Idempotency-Key"

# HTTP 状态码注入响应导航源的虚拟键（REQ-EXE-042：status 纳入 response_mapping）
_STATUS_KEY: str = "status"


def _query_value(value: JsonValue) -> str | None:
    """query 参数值标量序列化（bool → true/false、数值 → JSON 文本）。

    集合与 null 无法承载于查询串——返回 None 由调用方映射 schema_mismatch。
    """
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return json.dumps(value)
    return None


class ApiExecutor(BaseExecutor):
    """API 执行器：params 求值 → HTTP 调用 → response_schema 校验 → mapping 投影。"""

    def __init__(
        self,
        endpoint_urls: Mapping[str, str],
        client: httpx.AsyncClient,
        schemas: Mapping[str, JsonValue],
    ) -> None:
        self._endpoint_urls: Mapping[str, str] = dict(endpoint_urls)
        self._client = client
        self._schemas: Mapping[str, JsonValue] = dict(schemas)

    async def run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        node = ctx.node
        if node.type != "API":
            return Failed("infra_failure", f"节点 {node.id} 类型 {node.type} 非 API")
        impl = node.impl
        if not isinstance(impl, ApiImpl):
            return Failed("infra_failure", f"节点 {node.id} impl 非 ApiImpl")
        params = self._resolve_params(ctx.snapshot, impl.params)
        if params is None:
            return Failed(
                "schema_mismatch", f"节点 {node.id} params 表达式未命中快照"
            )
        query: dict[str, str] | None = None
        body: dict[str, JsonValue] | None = None
        headers: dict[str, str] | None = None
        if impl.method in _WRITE_METHODS:
            key = self._resolve_key(ctx.snapshot, impl.idempotency_key)
            if isinstance(key, Failed):
                return key
            headers = {_IDEMPOTENCY_HEADER: key}
            body = params
        else:
            query = {}
            for name, value in params.items():
                rendered = _query_value(value)
                if rendered is None:
                    return Failed(
                        "schema_mismatch",
                        f"节点 {node.id} query 参数 {name!r} 值非标量，无法作查询串",
                    )
                query[name] = rendered
        url = self._endpoint_url(node.id, impl.endpoint)
        if isinstance(url, Failed):
            return url
        response = await self._request(ctx, impl, url, query, body, headers)
        if isinstance(response, Failed):
            return response
        return self._project(node, impl, response)

    # ---- 请求装配 ----

    def _resolve_params(
        self, snapshot: Snapshot, params: Mapping[str, str]
    ) -> dict[str, JsonValue] | None:
        """impl.params 求值（黑板字段路径导航）；任一未命中返回 None。"""
        resolved: dict[str, JsonValue] = {}
        for name, expr in params.items():
            value = snapshot_lookup(snapshot, expr)
            if isinstance(value, MissingField):
                return None
            resolved[name] = value
        return resolved

    def _resolve_key(self, snapshot: Snapshot, key_expr: str | None) -> str | Failed:
        """幂等键求值：加载期保证必填（规则 6），运行期缺失属装配缺陷。"""
        if key_expr is None:
            return Failed(
                "infra_failure",
                "写入类 method 缺少 idempotency_key（加载期规则 6 应拒绝）",
            )
        value = snapshot_lookup(snapshot, key_expr)
        if isinstance(value, MissingField) or not isinstance(value, str):
            return Failed(
                "schema_mismatch",
                f"幂等键表达式 {key_expr!r} 未命中快照或非字符串",
            )
        return value

    def _endpoint_url(self, node_id: str, endpoint: str) -> str | Failed:
        """接口引用解析：api://name → 注入的 URL 表；资产缺失即部署错误。"""
        try:
            ref = parse_ref(endpoint)
        except ValidationError as exc:
            return Failed("infra_failure", f"节点 {node_id} 接口引用非法: {exc}")
        url = self._endpoint_urls.get(ref.name)
        if url is None:
            return Failed("infra_failure", f"节点 {node_id} 接口资产缺失: {endpoint}")
        return url

    async def _request(
        self,
        ctx: ExecutionContext,
        impl: ApiImpl,
        url: str,
        query: dict[str, str] | None,
        body: dict[str, JsonValue] | None,
        headers: dict[str, str] | None,
    ) -> httpx.Response | Failed:
        """单次 HTTP 请求；节点 timeout 声明为请求超时（秒）。"""
        timeout = (
            USE_CLIENT_DEFAULT
            if ctx.node.timeout is None
            else float(ctx.node.timeout)
        )
        try:
            return await self._client.request(
                impl.method,
                url,
                params=query,
                json=body,
                headers=headers,
                timeout=timeout,
            )
        except httpx.TimeoutException as exc:
            return Failed("infra_failure", f"节点 {ctx.node.id} 接口超时: {exc}")
        except httpx.TransportError as exc:
            return Failed("infra_failure", f"节点 {ctx.node.id} 网络错误: {exc}")

    # ---- 响应校验与投影 ----

    def _response_schema(self, node_id: str, schema_ref: str) -> JsonValue | Failed:
        try:
            ref = parse_ref(schema_ref)
        except ValidationError as exc:
            return Failed("infra_failure", f"节点 {node_id} 响应 schema 引用非法: {exc}")
        schema = self._schemas.get(ref.name)
        if schema is None:
            return Failed(
                "infra_failure", f"节点 {node_id} 响应 schema 资产缺失: {schema_ref}"
            )
        return schema

    def _project(
        self, node: Node, impl: ApiImpl, response: httpx.Response
    ) -> ExecutorOutcome:
        """状态分流 + schema 校验 + mapping 投影（左值缺失跳过该映射）。"""
        node_id = node.id
        code = response.status_code
        is_business_response = (200 <= code < 300) or (400 <= code < 500)
        if not is_business_response:
            return Failed(
                "infra_failure", f"节点 {node_id} 接口异常状态 {code}（非 2xx/4xx）"
            )
        try:
            parsed: JsonValue = json.loads(response.text)
        except ValueError:
            parsed = None
        source: dict[str, JsonValue] = dict(parsed) if isinstance(parsed, dict) else {}
        source[_STATUS_KEY] = code
        schema = self._response_schema(node_id, impl.response_schema)
        if isinstance(schema, Failed):
            return schema
        error = schema_error(source, schema)
        if error is not None:
            return Failed(
                "schema_mismatch",
                f"节点 {node_id} 响应不合 response_schema: {error}",
            )
        for board_path in impl.response_mapping.values():
            if not any(is_ancestor(declared, board_path) for declared in node.writes):
                return Failed(
                    "schema_mismatch",
                    f"节点 {node_id} 映射目标 {board_path!r} 未被 writes 声明覆盖",
                )
        writes: list[WriteOp] = []
        for resp_field, board_path in impl.response_mapping.items():
            value = snapshot_lookup(source, resp_field)
            if isinstance(value, MissingField):
                continue
            writes.append(WriteOp(path=board_path, value=value))
        return Produced(writes=tuple(writes))
