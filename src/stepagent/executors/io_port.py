"""Channel 协议与端口类型（M4a 协议冻结；Tech-Design §2.5.2(5) 逐字段定案）。

协议归属消费方：IO 执行器（JUDGE(human)/IO_WAIT/IO_EGRESS）经本协议出站，
channel 包实现并反向依赖 executors（§2.7 依赖倒置）。渠道实例由组合根注入
IO 执行器（default_registry(channel=...)），engine 不持有 channel 引用。

契约校验三层分工（§2.5.2(4a)）：Guard 是提交通径契约层——ingress 过
input_schema、IO_WAIT 回复过 reply_schema、JUDGE(human) 回填过
decision_schema，不合规提交在此拒收，不到达引擎。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal, Protocol, TypeAlias

from stepagent import JsonValue


@dataclass(frozen=True)
class RawEvent:
    """渠道触发事件（IO_INGRESS 入口；dedup_key 由 impl 声明表达式求值）。"""

    endpoint: str
    payload: Mapping[str, JsonValue] = field(default_factory=dict)
    dedup_key: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "payload", MappingProxyType(dict(self.payload)))


@dataclass(frozen=True)
class IngressOutcome:
    """触发入口结果：合规事件已转交引擎启动，或按渠道固定格式回错后丢弃（流程不启动）。"""

    outcome: Literal["accepted", "rejected"]
    instance_id: str | None = None
    reason: str | None = None


@dataclass(frozen=True)
class TaskPayload:
    """挂起任务派发材料（JUDGE(human)/IO_WAIT 经 dispatch 发往渠道）。"""

    credential_id: str
    node_id: str
    title: str
    materials: Mapping[str, JsonValue] = field(default_factory=dict)
    sla_seconds: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "materials", MappingProxyType(dict(self.materials)))


@dataclass(frozen=True)
class OutboundMessage:
    """终点消息（IO_EGRESS 渲染产物经 send 发出；target 为接收方）。"""

    target: str
    body: str


SendResult: TypeAlias = Literal[
    "delivered",  # 成功
    "exhausted",  # 渠道层内部重试耗尽——引擎走 on_failure 或失败终态
    "unsupported_dedup",  # 渠道不支持去重——引擎走 on_failure（REQ-EXE-021）
]

GuardReason: TypeAlias = str


@dataclass(frozen=True)
class GuardResult:
    """表单/消息层拦截结果：不合规提交 rejected，引擎只接受合规结构化数据。"""

    outcome: Literal["accepted", "rejected"]
    reason: GuardReason | None = None


class Channel(Protocol):
    """交互适配层协议（channel 包实现；REQ-CHN-001/005）。"""

    async def ingress(self, raw: RawEvent) -> IngressOutcome:
        """触发事件入口：input_schema 校验 + dedup_key 去重后转交引擎。"""
        ...

    async def dispatch(self, task: TaskPayload) -> None:
        """派发挂起任务/澄清问题到渠道（凭证代际由引擎维护并同步渠道）。"""
        ...

    async def send(self, message: OutboundMessage) -> SendResult:
        """终点消息发送；内部重试在此层，耗尽或渠道不支持去重交回引擎。"""
        ...


class Guard(Protocol):
    """schema 拦截器（channel 包实现；不合规提交在此拒收）。"""

    def check(
        self, schema_ref: str, payload: Mapping[str, JsonValue]
    ) -> GuardResult:
        """按引用 schema 校验 payload（jsonschema Draft 2020-12）。"""
        ...
