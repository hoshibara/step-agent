"""engine 门面（M2b；Tech-Design §2.5.2(3)）。

Executor 协议与执行上下文定义于 protocol.py（纯类型模块），经本模块
再导出——对外导入面保持 §2.5.2(3)(4) 的冻结路径不变。Engine 构造器
只收 store/registry/clock——engine 不持有交互渠道引用，外部回复经
``Engine.submit`` 进入（渠道侧已过 Guard 校验）；执行器产出（Produced）
由 engine 过契约把守后写黑板——执行器不直接写黑板、不直接调 Store
（engine 是唯一写入口，REQ-PST-007）。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from stepagent import JsonValue
from stepagent.dsl.flow import Flow
from stepagent.engine import recovery, scheduler
from stepagent.engine.activation import FailureCode
from stepagent.engine.clock import Clock
from stepagent.engine.instance import Instance, InstanceStatus
from stepagent.engine.protocol import (
    Accepted,
    ExecutionContext,
    Executor,
    ExecutorOutcome,
    ExecutorRegistry,
    Failed,
    Produced,
    Rejected,
    RejectReason,
    Routed,
    SubmitOutcome,
    Suspended,
    TriggerEvent,
)
from stepagent.persistence.api import Store
from stepagent.persistence.records import InstanceId, InstanceRecord
from stepagent.validator.api import ValidationError, validate

__all__ = [
    "Accepted",
    "Engine",
    "EngineStartError",
    "ExecutionContext",
    "Executor",
    "ExecutorOutcome",
    "ExecutorRegistry",
    "Failed",
    "FailureCode",
    "InstanceState",
    "Produced",
    "RejectReason",
    "Rejected",
    "Routed",
    "SubmitOutcome",
    "Suspended",
    "TriggerEvent",
]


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
        while True:
            self._counter += 1
            instance_id = f"{flow_version[:12]}-{self._clock.now()}-{self._counter}"
            if instance_id in self._instances:
                continue
            if await self._store.load_instance(instance_id) is not None:
                continue
            break
        record = InstanceRecord(
            instance_id=instance_id, flow_version=flow_version, created_at=self._clock.now()
        )
        await self._store.create_instance(record)
        inst = Instance(record, flow)
        inst.status = "running"
        inst.trigger_payload = trigger.payload
        self._instances[instance_id] = inst
        scheduler.activate_control(inst, endpoint.id, None)
        await scheduler.run(self._store, self._registry, self._clock, inst)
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
        if cred is None:
            return Rejected("credential_invalid")
        if cred.status == "invalidated":
            if cred.reason == "refreshed":
                return Rejected("generation_stale")
            return Rejected("credential_invalid")
        return await scheduler.land_submission(
            self._store, self._registry, self._clock, inst, cred, payload
        )

    async def cancel(self, instance_id: InstanceId) -> None:
        """实例级强取消：激活与等待全撤销、凭证作废、CANCELLED 第三终态。"""
        inst = self._instances.get(instance_id)
        if inst is None:
            raise KeyError(f"实例不存在: {instance_id}")
        if inst.is_terminal():
            return
        await scheduler.cancel_instance(self._store, self._clock, inst)

    async def pump(self) -> None:
        """驱动到期 SLA 裁决与就绪调度（时钟推进后由宿主/测试调用）。"""
        for instance_id in sorted(self._instances):
            inst = self._instances[instance_id]
            if inst.is_terminal():
                continue
            await scheduler.pump_instance(self._store, self._registry, self._clock, inst)

    async def recover(self) -> tuple[InstanceId, ...]:
        """崩溃恢复：经 list_pending_instances 枚举，日志重放重建调度状态。

        已终态实例跳过（instance_terminal 日志）；恢复后调度重启
        （§2.4.3(h) 恢复流程）。
        """
        pending = await self._store.list_pending_instances()
        recovered: list[InstanceId] = []
        for instance_id in sorted(pending):
            if instance_id in self._instances:
                continue
            inst = await recovery.recover_instance(
                self._store, self._registry, self._clock, instance_id
            )
            if inst is None:
                continue
            self._instances[instance_id] = inst
            await scheduler.run(self._store, self._registry, self._clock, inst)
            recovered.append(instance_id)
        return tuple(recovered)

    def state(self, instance_id: InstanceId) -> InstanceState:
        """只读状态查询。"""
        inst = self._instances.get(instance_id)
        if inst is None:
            raise KeyError(f"实例不存在: {instance_id}")
        return InstanceState(status=inst.status)
