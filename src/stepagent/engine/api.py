"""engine 门面与 Executor 协议（M2b；Tech-Design §2.5.2(3)(4)）。

协议归属消费方（§2.7 依赖倒置）：Executor/ExecutionContext/ExecutorOutcome/
ExecutorRegistry 定义于 engine，executors 模块实现并反向依赖 engine。
Engine 构造器只收 store/registry/clock——engine 不持有交互渠道引用，
外部回复经 ``Engine.submit`` 进入（渠道侧已过 Guard 校验）；执行器产出
（Produced）由 engine 过契约把守后写黑板——执行器不直接写黑板、不直接
调 Store（engine 是唯一写入口，REQ-PST-007）。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal, Protocol, TypeAlias

from stepagent import JsonValue
from stepagent.dsl.flow import Flow, Node
from stepagent.engine.activation import FailureCode
from stepagent.engine.clock import Clock
from stepagent.engine.instance import Instance, InstanceStatus
from stepagent.persistence.api import Store
from stepagent.persistence.records import (
    InstanceId,
    InstanceRecord,
    LogEntry,
    LogKind,
    TerminalRecord,
    WriteOp,
)
from stepagent.validator.api import ValidationError, validate


@dataclass(frozen=True)
class TriggerEvent:
    """触发事件（§2.5.2(4b)）：渠道 ingress 过 Guard 后调用 start 携带。"""

    endpoint: str
    payload: Mapping[str, JsonValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "payload", MappingProxyType(dict(self.payload)))


@dataclass(frozen=True)
class ExecutionContext:
    """执行器上下文：reads 快照（只含声明字段，不可变）+ 注入时钟。

    error 上下文已按激活记录注入（reads 引用 error 的节点，设计 §8）。
    """

    node: Node
    snapshot: Mapping[str, JsonValue]
    clock: Clock

    def __post_init__(self) -> None:
        object.__setattr__(self, "snapshot", MappingProxyType(dict(self.snapshot)))


@dataclass(frozen=True)
class Produced:
    """产出（待契约把守后由 engine 写黑板；执行器不直接写黑板）。"""

    writes: tuple[WriteOp, ...] = ()


@dataclass(frozen=True)
class Routed:
    """选边结果（目标节点 id）。"""

    to: str


@dataclass(frozen=True)
class Suspended:
    """挂起请求（request 为派发材料；engine 签发凭证并等待外部回复）。"""

    request: Mapping[str, JsonValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request", MappingProxyType(dict(self.request)))


@dataclass(frozen=True)
class Failed:
    """失败（走 on_failure 通道；code 枚举见 §2.5.2(4)）。"""

    code: FailureCode
    message: str = ""


ExecutorOutcome: TypeAlias = Produced | Routed | Suspended | Failed


class Executor(Protocol):
    """八种执行器的统一协议：快照进、四种结果出（REQ-EXE-001/002/003）。"""

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome: ...


class ExecutorRegistry:
    """节点类型 → 执行器绑定表（组合根第二层注入的载体）。"""

    def __init__(self, bindings: Mapping[str, Executor] | None = None) -> None:
        self._bindings: dict[str, Executor] = dict(bindings or {})

    def bind(self, node_type: str, executor: Executor) -> None:
        self._bindings[node_type] = executor

    def get(self, node_type: str) -> Executor | None:
        return self._bindings.get(node_type)


RejectReason = Literal["credential_invalid", "generation_stale", "instance_terminated"]


@dataclass(frozen=True)
class Accepted:
    """回填被接受（已按挂载语义写黑板）。"""


@dataclass(frozen=True)
class Rejected:
    """回填拒收（防御性：正常流已被渠道 Guard 拦截）。"""

    reason: RejectReason


SubmitOutcome: TypeAlias = Accepted | Rejected


@dataclass(frozen=True)
class InstanceState:
    """实例只读状态（§2.4.3(a) 状态机：created/running/三终态）。"""

    status: InstanceStatus


class EngineStartError(Exception):
    """start 拒绝：图未过硬校验（引擎不执行未校验的图）或触发端点非法。"""

    def __init__(self, errors: tuple[ValidationError, ...], message: str = "") -> None:
        super().__init__(message or "流程未通过硬校验，拒绝启动")
        self.errors = errors


class Engine:
    """流程实例生命周期入口（§2.5.2(3)）；单线程事件循环内调度。"""

    def __init__(self, store: Store, registry: ExecutorRegistry, clock: Clock) -> None:
        self._store = store
        self._registry = registry
        self._clock = clock
        self._instances: dict[InstanceId, Instance] = {}
        self._counter = 0

    async def start(self, flow: Flow, trigger: TriggerEvent) -> InstanceId:
        """创建实例并绑定图版本；内部强制硬校验，非空即拒启动。"""
        errors = validate(flow)
        if errors:
            raise EngineStartError(errors)
        endpoint = next((n for n in flow.nodes if n.id == trigger.endpoint), None)
        if endpoint is None or endpoint.type != "IO_INGRESS":
            raise EngineStartError((), f"触发端点 {trigger.endpoint!r} 不存在或非入口类型")
        flow_version = await self._store.save_flow(flow)
        self._counter += 1
        instance_id = f"{flow_version[:12]}-{self._clock.now()}-{self._counter}"
        record = InstanceRecord(
            instance_id=instance_id, flow_version=flow_version, created_at=self._clock.now()
        )
        await self._store.create_instance(record)
        inst = Instance(record, flow)
        inst.status = "running"
        self._instances[instance_id] = inst
        return instance_id

    async def submit(
        self, credential_id: str, payload: Mapping[str, JsonValue]
    ) -> SubmitOutcome:
        """外部回复落地入口（凭证代际裁决；payload 已过渠道 Guard）。"""
        inst = self._instances.get(credential_id.split(":", 1)[0])
        if inst is None:
            return Rejected("credential_invalid")
        if inst.is_terminal():
            return Rejected("instance_terminated")
        cred = inst.credentials.get(credential_id)
        if cred is None or cred.status != "issued":
            return Rejected("credential_invalid")
        raise NotImplementedError  # 落地随调度内核交付（tasks.md 6.2）

    async def cancel(self, instance_id: InstanceId) -> None:
        """实例级强取消：激活与等待全撤销、凭证作废、CANCELLED 第三终态。"""
        inst = self._instances.get(instance_id)
        if inst is None:
            raise KeyError(f"实例不存在: {instance_id}")
        if inst.is_terminal():
            return
        inst.activation.clear()
        inst.outcome = "cancelled"
        inst.status = "cancelled"
        now = self._clock.now()
        await self._store.finalize(
            TerminalRecord(
                instance_id=instance_id,
                outcome="cancelled",
                unexecuted=inst.unexecuted(),
                at=now,
            )
        )
        await self._store.append_log(
            instance_id,
            LogEntry(LogKind.INSTANCE_TERMINAL, None, {"outcome": "cancelled"}, now),
        )

    async def recover(self) -> tuple[InstanceId, ...]:
        """崩溃恢复：日志重放重建调度状态（M3b 交付，tasks.md 8.1）。"""
        raise NotImplementedError("崩溃恢复随 recovery 模块交付（tasks.md 8.1）")

    def state(self, instance_id: InstanceId) -> InstanceState:
        """只读状态查询。"""
        inst = self._instances.get(instance_id)
        if inst is None:
            raise KeyError(f"实例不存在: {instance_id}")
        return InstanceState(status=inst.status)
