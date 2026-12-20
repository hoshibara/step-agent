"""channel 交互适配层基座（M4c 任务组 11；Tech-Design §2.5.2(4a)(5)、§2.7）。

外部世界进入引擎的唯一通道（channel 持 engine 引用——组合根第三层注入，
提交方向 channel → ``Engine.submit`` 合法，§2.7 白名单）：

- ingress 通径：RawEvent → 路由表 → Guard(input_schema) → dedup_key 去重
  → ``Engine.start``。不合规事件按渠道固定格式回执并丢弃（流程不启动，
  REQ-EXE-010 后半；错误格式由 channel 定义，引擎不参与）。
- 回复通径 submit_reply：凭证 id（含代际段）+ schema_ref + 表单内容
  → Guard(reply/decision_schema) → DedupGate（凭证代际去重/实例终止
  拒收）→ ``Engine.submit``。不合规提交不触碰引擎（REQ-CHN-001/002/
  003）；引擎 Rejected 原因透传渠道侧并回流 gate（自适应学习）。
- dispatch：挂起任务派发（收发记录可断言——M2 fake 端口的正式化承接）。
- send：终点消息发送——内部重试在此层（注入 sleeper 的确定性退避），
  三态 delivered/exhausted/unsupported_dedup（REQ-CHN-005）。

契约校验三层分工（§2.5.2(4a)）：Guard 决定提交是否到达引擎，engine
决定是否落盘——本层不重复引擎的写黑板最终校验。
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Literal, Protocol

from stepagent import JsonValue
from stepagent.channel.dedup import DedupGate
from stepagent.dsl.flow import Flow, IngressImpl
from stepagent.dsl.path import parse_path
from stepagent.engine.api import (
    Accepted,
    EngineStartError,
    SubmitOutcome,
    TriggerEvent,
)
from stepagent.executors.io_port import (
    Guard,
    IngressOutcome,
    OutboundMessage,
    RawEvent,
    SendResult,
    TaskPayload,
)
from stepagent.persistence.records import InstanceId


class SendTransport(Protocol):
    """单次投递通道（适配器承载——memory 脚本化、webhook httpx 出站）。"""

    async def deliver(self, message: OutboundMessage) -> bool: ...


class _NullTransport:
    """缺省通道：无外部投递目标，声明成功（组合根注入真实通道）。"""

    async def deliver(self, message: OutboundMessage) -> bool:
        return True


_BACKOFF_SECONDS: tuple[float, ...] = (0.1, 0.5, 2.0)


def _backoff(attempt: int) -> float:
    """确定性退避（attempt 为刚失败的第 n 次尝试，从 1 起；按表取第
    attempt 项、超出表长取末值——退避序列全表固定，测试可断言）。"""
    return _BACKOFF_SECONDS[min(attempt - 1, len(_BACKOFF_SECONDS) - 1)]


_INGRESS_REJECT_FORMAT = "ingress.rejected/{code}: {detail}"


class SubmittingEngine(Protocol):
    """提交通径消费的引擎面（结构协议——Engine 与测试 spy 均满足）。"""

    async def start(self, flow: Flow, trigger: TriggerEvent) -> InstanceId: ...

    async def submit(
        self, credential_id: str, payload: Mapping[str, JsonValue]
    ) -> SubmitOutcome: ...


@dataclass(frozen=True)
class IngressRoute:
    """触发通径路由：渠道端点 → IO_INGRESS 节点声明（组合根组装）。"""

    flow: Flow
    node_id: str
    input_schema: str
    dedup_key: str | None = None


def ingress_route(flow: Flow, node_id: str) -> IngressRoute:
    """从 IO_INGRESS 节点声明构造路由（impl.input_schema/impl.dedup_key）。"""
    node = next((n for n in flow.nodes if n.id == node_id), None)
    if node is None or node.type != "IO_INGRESS":
        raise ValueError(f"IO_INGRESS 节点不存在: {node_id!r}")
    impl = node.impl
    if not isinstance(impl, IngressImpl):
        raise ValueError(f"节点 {node_id!r} 缺少 IO_INGRESS impl 声明")
    return IngressRoute(
        flow=flow,
        node_id=node_id,
        input_schema=impl.input_schema,
        dedup_key=impl.dedup_key,
    )


@dataclass(frozen=True)
class SubmissionOutcome:
    """回复通径结果：origin 标记裁决层——guard 拒收未触碰引擎；engine
    为引擎裁决（Rejected 原因透传渠道侧，REQ-CHN-002）。"""

    outcome: Literal["accepted", "rejected"]
    origin: Literal["guard", "dedup", "engine"]
    reason: str | None = None


def _ingress_rejected(code: str, detail: str) -> IngressOutcome:
    """渠道固定错误格式（引擎不参与；REQ-EXE-010 后半）。"""
    return IngressOutcome(
        "rejected", None, _INGRESS_REJECT_FORMAT.format(code=code, detail=detail)
    )


def _evaluate_dedup_key(
    expression: str, payload: Mapping[str, JsonValue]
) -> str | None:
    """dedup_key 对事件体的键取值（设计 §6.2）。键为字段路径（设计
    §3.1 字段路径规范：原始消息字段点分寻址——非布尔域表达式，不经
    check_expr）。路径非法或事件体取值不出返回 None——声明即契约，
    防重复触发的机制完整性优先，按保守方向拒收。键值按 JSON 量纲
    规范化（类型区分：数字 1 与字符串 "1" 为不同键，不误杀；数值
    1 与 1.0 键不同属漏判——方向安全，少拒不误杀）。"""
    try:
        segments = parse_path(expression)
    except ValueError:
        return None
    current: JsonValue | Mapping[str, JsonValue] = payload
    for segment in segments:
        if not isinstance(current, Mapping) or segment not in current:
            return None
        current = current[segment]
    return json.dumps(current, sort_keys=True, ensure_ascii=False)


class DefaultChannel:
    """Channel 协议基座实现：通径编排（Guard/去重/引擎提交）+ 收发记录。

    记录（ingress_events/dispatched_tasks/sent_messages）供组合根观测与
    测试断言；单次投递经注入传输通道承载。去重状态（事件键集）随渠道
    生命周期单调增长——治理（清理/重置）由组合根按渠道重建策略承担
    （实例终态即事件键失去意义，可与 DedupGate 同策略治理）。
    """

    def __init__(
        self,
        engine: SubmittingEngine,
        guard: Guard,
        gate: DedupGate,
        *,
        routes: Mapping[str, IngressRoute] | None = None,
        transport: SendTransport | None = None,
        send_max_attempts: int = 3,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        supports_dedup: bool = True,
    ) -> None:
        self._engine = engine
        self._guard = guard
        self._gate = gate
        self._transport: SendTransport = (
            transport if transport is not None else _NullTransport()
        )
        self._send_max_attempts = send_max_attempts if send_max_attempts >= 1 else 1
        self._sleep: Callable[[float], Awaitable[None]] = (
            sleep if sleep is not None else asyncio.sleep
        )
        self._supports_dedup = supports_dedup
        self._routes: dict[str, IngressRoute] = dict(routes or {})
        self._seen_keys: set[str] = set()
        self._ingress_log: list[RawEvent] = []
        self._dispatch_log: list[TaskPayload] = []
        self._send_log: list[OutboundMessage] = []

    async def ingress(self, raw: RawEvent) -> IngressOutcome:
        """触发事件入口：input_schema 校验 + dedup_key 去重后转交引擎。"""
        self._ingress_log.append(raw)
        route = self._routes.get(raw.endpoint)
        if route is None:
            return _ingress_rejected("no_route", raw.endpoint)
        verdict = self._guard.check(route.input_schema, raw.payload)
        if verdict.outcome == "rejected":
            return _ingress_rejected("schema_violation", verdict.reason or "未指明")
        if route.dedup_key is not None:
            key = _evaluate_dedup_key(route.dedup_key, raw.payload)
            if key is None:
                return _ingress_rejected("dedup_key_missing", route.dedup_key)
            if key in self._seen_keys:
                return _ingress_rejected("duplicate_event", key)
            self._seen_keys.add(key)
        try:
            instance_id = await self._engine.start(
                route.flow,
                TriggerEvent(endpoint=route.node_id, payload=dict(raw.payload)),
            )
        except EngineStartError as exc:
            detail = "; ".join(error.message for error in exc.errors) or str(exc)
            return _ingress_rejected("start_refused", detail)
        return IngressOutcome("accepted", instance_id=instance_id)

    async def submit_reply(
        self,
        credential_id: str,
        schema_ref: str,
        payload: Mapping[str, JsonValue],
        *,
        mount: str | None = None,
    ) -> SubmissionOutcome:
        """回复通径（IO_WAIT 回复/JUDGE(human) 回填共用）：凭证 id 含
        代际段；payload 按 schema_ref 校验，两种形态对应规则 9 挂载语义：

        - mount 提供时（单 writes——schema 直接描述该路径内容）：payload
          为表单内容，合规后按 {mount: payload} 包装提交引擎（引擎挂载
          契约：payload 顶层键 ∈ node.writes）；mount 由组合根从流程声明
          提供（提交者不可指定挂载路径）。
        - mount 缺省时（多 writes——schema 顶层字段名与 writes 路径一一
          对应挂载）：payload 本身即挂载形态且与 schema 同构，原样直通
          引擎。

        Guard/门拒收不触碰引擎。"""
        verdict = self._guard.check(schema_ref, payload)
        if verdict.outcome == "rejected":
            return SubmissionOutcome("rejected", "guard", verdict.reason)
        reason = self._gate.check(credential_id)
        if reason is not None:
            return SubmissionOutcome("rejected", "dedup", reason)
        submission = {mount: dict(payload)} if mount is not None else dict(payload)
        outcome = await self._engine.submit(credential_id, submission)
        self._gate.observe_submission(credential_id, outcome)
        if isinstance(outcome, Accepted):
            return SubmissionOutcome("accepted", "engine", None)
        return SubmissionOutcome("rejected", "engine", outcome.reason)

    async def dispatch(self, task: TaskPayload) -> None:
        """派发挂起任务/澄清问题到渠道（凭证代际注册——同 key 重派刷新
        活跃代，重派后到达的旧代提交按 gate 拒收，设计 §3.1）。"""
        self._gate.observe_dispatch(task.credential_id)
        self._dispatch_log.append(task)

    async def send(self, message: OutboundMessage) -> SendResult:
        """终点消息发送；内部重试在此层，耗尽或渠道不支持去重交回引擎
        （REQ-CHN-005；设计 §6.3）。渠道故障（投递异常）按失败处理，
        不抛异常；退避等待经注入 sleeper（测试用 no-op——禁真实时钟，
        REQ-DFX-004）。渠道声明不支持去重直接返回 unsupported_dedup
        （REQ-EXE-021：引擎走 on_failure）。"""
        if not self._supports_dedup:
            return "unsupported_dedup"
        self._send_log.append(message)
        attempt = 0
        while attempt < self._send_max_attempts:
            attempt += 1
            try:
                delivered = await self._transport.deliver(message)
            except Exception:
                delivered = False
            if delivered:
                return "delivered"
            if attempt < self._send_max_attempts:
                await self._sleep(_backoff(attempt))
        return "exhausted"

    @property
    def ingress_events(self) -> tuple[RawEvent, ...]:
        """入站事件记录（含被拒收者）。"""
        return tuple(self._ingress_log)

    @property
    def dispatched_tasks(self) -> tuple[TaskPayload, ...]:
        """派发记录（挂起任务材料）。"""
        return tuple(self._dispatch_log)

    @property
    def sent_messages(self) -> tuple[OutboundMessage, ...]:
        """出站消息记录（每次 send 调用一条；投递/重试细节由通道观测）。"""
        return tuple(self._send_log)
