"""Store 协议与记录模型（M2a 协议冻结；Tech-Design §2.5.2(6) 逐字段定案）。

engine 是唯一写入口（REQ-PST-007）：全部写方法仅 engine 调用。
恢复读取面支撑 Engine.recover（§2.4.3(h) 恢复流程的全部输入）。
"""

from __future__ import annotations

from typing import Protocol

from stepagent.dsl.flow import Flow
from stepagent.persistence.records import (
    Blackboard,
    CredentialRecord,
    FlowVersion,
    InstanceId,
    InstanceRecord,
    LogEntry,
    TerminalRecord,
    WriteBatch,
)


class Store(Protocol):
    """四类记录（黑板/执行日志/挂起凭证/终态记录）的持久化协议（REQ-PST-001–007）。"""

    async def save_flow(self, flow: Flow) -> FlowVersion:
        """内容寻址版本存储（§2.2.1）：同内容幂等同版本号。"""
        ...

    async def create_instance(self, record: InstanceRecord) -> None:
        """实例记录落盘（含 flow_version，创建后只读）。"""
        ...

    async def write_blackboard(self, instance_id: str, batch: WriteBatch) -> None:
        """黑板追加式写入（持续持久化，恢复后唯一事实源）。"""
        ...

    async def append_log(self, instance_id: str, entry: LogEntry) -> None:
        """执行日志追加；按调用顺序获得全序序列号（重放逐字节一致的存储基础）。"""
        ...

    async def save_credential(self, cred: CredentialRecord) -> None:
        """挂起凭证落盘（JUDGE(human) 与 IO_WAIT 复用同一机制）。"""
        ...

    async def invalidate_credential(self, credential_id: str) -> None:
        """凭证作废（正常完成/实例终止；复合操作以单事务实现）。"""
        ...

    async def finalize(self, record: TerminalRecord) -> None:
        """终态记录先行落盘（含未执行节点清单；IO 副作用事后补记）。"""
        ...

    # ---- 恢复读取（只读）----

    async def load_instance(self, instance_id: str) -> InstanceRecord | None:
        ...

    async def load_flow(self, flow_version: FlowVersion) -> Flow | None:
        ...

    async def list_pending_instances(self) -> tuple[InstanceId, ...]:
        ...

    async def load_blackboard(self, instance_id: str) -> Blackboard:
        ...

    async def load_log(self, instance_id: str) -> tuple[LogEntry, ...]:
        ...

    async def load_credentials(self, instance_id: str) -> tuple[CredentialRecord, ...]:
        ...
