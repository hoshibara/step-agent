"""JUDGE(backend=model) 执行器（REQ-EXE-070–073；设计 §6.8）。

抽象模型客户端（``ModelClient`` Protocol，构造注入、不绑定供应商）：
供应商 SDK 由组合根适配为本协议；调用失败以异常表达（超时/网络/限流），
执行器按可重试失败处理。非确定性转换的执行语义：

- prompt 渲染：``render_mustache(strict=True)``——变量只能来自 reads
  （加载期校验），运行期缺失 = reads 承诺与实际快照不符 →
  schema_mismatch（不进入采样循环——重采样同因同果）；prompt 资产
  缺失属部署错误 → infra_failure；
- temperature 默认 0（追求可复现，REQ-EXE-071）；max_tokens 透传；
- retry 语义是**重新采样**（REQ-EXE-072）：attempts = 1 + node.retry，
  每次重发同一 request（temperature=0 下同因可同果，重试本身无图级
  副作用）；客户端异常 → model_error 类、输出不合 schema（JSON 解析
  失败或校验失败）→ schema_mismatch 类——两类均可重试，耗尽以**最后
  一次失败**的类别映射 Failed（REQ-EXE-072 重试耗尽走 on_failure）；
- output_schema 校验在执行器内（契约先行 REQ-EXE-001）：先过 schema
  再写黑板，原始输出不透传；写入按 SchemaSet 挂载语义——单 writes
  输出整体写该路径，多 writes 输出顶层键与 writes 一一对应（缺键/
  多键 → schema_mismatch）。

框架不为任何输出字段名开控制流特权（REQ-EXE-073）——confidence 等
字段是普通业务数据，分支由流程作者以 ROUTER 表达。
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

from stepagent import JsonValue
from stepagent.dsl.errors import ValidationError
from stepagent.dsl.flow import JudgeModelImpl, Node
from stepagent.dsl.refs import parse_ref
from stepagent.engine.activation import FailureCode
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.base import BaseExecutor, schema_error
from stepagent.executors.template import TemplateRenderError, render_mustache
from stepagent.persistence.records import WriteOp


@dataclass(frozen=True)
class ModelRequest:
    """模型采样请求（抽象名与供应商解耦；temperature 缺省 0）。"""

    model: str
    prompt: str
    temperature: float
    max_tokens: int | None = None


@dataclass(frozen=True)
class ModelResponse:
    """模型采样响应：文本载体（结构化解析与校验在执行器内完成）。"""

    text: str


class ModelClient(Protocol):
    """抽象模型客户端（供应商适配层实现；异常 = 可重试的调用失败）。"""

    async def complete(self, request: ModelRequest) -> ModelResponse: ...


class JudgeModelExecutor(BaseExecutor):
    """JUDGE(model) 执行器：prompt 渲染 → 重采样 → output_schema 校验 → 落黑板。"""

    def __init__(
        self,
        client: ModelClient,
        prompts: Mapping[str, str],
        schemas: Mapping[str, JsonValue],
    ) -> None:
        self._client = client
        self._prompts: Mapping[str, str] = dict(prompts)
        self._schemas: Mapping[str, JsonValue] = dict(schemas)

    async def run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        node = ctx.node
        if node.type != "JUDGE":
            return Failed("infra_failure", f"节点 {node.id} 类型 {node.type} 非 JUDGE")
        impl = node.impl
        if not isinstance(impl, JudgeModelImpl):
            return Failed(
                "infra_failure", f"节点 {node.id} impl 非 JudgeModelImpl（backend=model）"
            )
        prompt = self._render_prompt(ctx, impl)
        if isinstance(prompt, Failed):
            return prompt
        request = ModelRequest(
            model=impl.model,
            prompt=prompt,
            temperature=0.0 if impl.temperature is None else float(impl.temperature),
            max_tokens=impl.max_tokens,
        )
        attempts = 1 + (node.retry or 0)
        last_code: FailureCode = "model_error"
        last_message: str = ""
        for _ in range(attempts):
            try:
                response = await self._client.complete(request)
            except Exception as exc:
                last_code = "model_error"
                last_message = (
                    f"节点 {node.id} 模型调用失败: {type(exc).__name__}: {exc}"
                )
                continue
            outcome = self._settle(node, impl, response)
            if isinstance(outcome, Produced):
                return outcome
            last_code = outcome.code
            last_message = outcome.message
        return Failed(last_code, last_message)

    # ---- prompt 渲染（采样前完成——渲染失败不进入重采样循环）----

    def _render_prompt(
        self, ctx: ExecutionContext, impl: JudgeModelImpl
    ) -> str | Failed:
        try:
            ref = parse_ref(impl.prompt)
        except ValidationError as exc:
            return Failed("infra_failure", f"节点 {ctx.node.id} prompt 引用非法: {exc}")
        text = self._prompts.get(ref.name)
        if text is None:
            return Failed(
                "infra_failure", f"节点 {ctx.node.id} prompt 资产缺失: {impl.prompt}"
            )
        try:
            return render_mustache(text, ctx.snapshot, strict=True)
        except TemplateRenderError as exc:
            return Failed(
                "schema_mismatch", f"节点 {ctx.node.id} prompt 变量缺失: {exc}"
            )

    # ---- 单次采样结算（解析 + schema 校验 + 挂载语义落点）----

    def _settle(
        self, node: Node, impl: JudgeModelImpl, response: ModelResponse
    ) -> Produced | Failed:
        """单次采样的解析与校验；不合 schema 返回可重试的 Failed(schema_mismatch)。"""
        node_id = node.id
        try:
            parsed: JsonValue = json.loads(response.text)
        except ValueError as exc:
            return Failed(
                "schema_mismatch", f"节点 {node_id} 模型输出非合法 JSON: {exc}"
            )
        schema = self._output_schema(node_id, impl.output_schema)
        if isinstance(schema, Failed):
            return schema
        error = schema_error(parsed, schema)
        if error is not None:
            return Failed(
                "schema_mismatch",
                f"节点 {node_id} 模型输出不合 output_schema: {error}",
            )
        return self._writes(node, parsed)

    def _output_schema(self, node_id: str, schema_ref: str) -> JsonValue | Failed:
        try:
            ref = parse_ref(schema_ref)
        except ValidationError as exc:
            return Failed("infra_failure", f"节点 {node_id} 输出 schema 引用非法: {exc}")
        schema = self._schemas.get(ref.name)
        if schema is None:
            return Failed(
                "infra_failure", f"节点 {node_id} 输出 schema 资产缺失: {schema_ref}"
            )
        return schema

    def _writes(self, node: Node, parsed: JsonValue) -> Produced | Failed:
        """挂载语义落点：单 writes 输出整体写该路径；多 writes 输出顶层
        键与 writes 声明一一对应（缺键/多键 = 输出与挂载对应性不符）。"""
        if len(node.writes) == 1:
            return Produced(writes=(WriteOp(path=node.writes[0], value=parsed),))
        if not isinstance(parsed, dict):
            return Failed(
                "schema_mismatch",
                f"节点 {node.id} 多 writes 挂载要求输出为对象（顶层键一一对应）",
            )
        if set(parsed.keys()) != set(node.writes):
            return Failed(
                "schema_mismatch",
                f"节点 {node.id} 输出顶层键与 writes 声明不一一对应",
            )
        return Produced(
            writes=tuple(WriteOp(path=path, value=parsed[path]) for path in node.writes)
        )
