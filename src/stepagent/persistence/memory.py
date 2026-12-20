"""MemoryStore——Store 协议内存实现（任务 5.2；REQ-PST-001 协议行为）。

M2b engine 开发的首个消费方。全部方法在事件循环内同步完成（无 await
点）——凭证作废/刷新复合操作天然原子可见；append_log 按调用顺序分配
实例内全序序列号（从 1 连续，重放逐字节一致的存储基础）；save_flow
内容寻址（§2.2.1），版本库 append-only（同内容幂等同版本号）。
"""

from __future__ import annotations

import dataclasses

from stepagent.dsl.flow import Flow
from stepagent.persistence import board, flowcodec
from stepagent.persistence.records import (
    Blackboard,
    CredentialRecord,
    FlowVersion,
    InstanceId,
    InstanceRecord,
    LogEntry,
    TerminalRecord,
    WriteBatch,
    WriteOp,
)


class MemoryStore:
    """四类记录的进程内存储；黑板为写入序列的重放视图（REQ-PST-002）。"""

    def __init__(self) -> None:
        self._flows: dict[FlowVersion, str] = {}
        self._instances: dict[InstanceId, InstanceRecord] = {}
        self._board_ops: dict[InstanceId, list[WriteOp]] = {}
        self._logs: dict[InstanceId, list[LogEntry]] = {}
        self._credentials: dict[str, CredentialRecord] = {}
        self._terminals: dict[InstanceId, TerminalRecord] = {}

    async def save_flow(self, flow: Flow) -> FlowVersion:
        version, text = flowcodec.flow_entry(flow)
        self._flows.setdefault(version, text)  # append-only：同内容幂等不覆盖
        return version

    async def create_instance(self, record: InstanceRecord) -> None:
        if record.instance_id in self._instances:
            raise ValueError(f"实例 {record.instance_id} 已存在（实例记录创建后只读）")
        self._instances[record.instance_id] = record

    async def write_blackboard(self, instance_id: str, batch: WriteBatch) -> None:
        self._board_ops.setdefault(instance_id, []).extend(batch)

    async def append_log(self, instance_id: str, entry: LogEntry) -> None:
        logs = self._logs.setdefault(instance_id, [])
        logs.append(dataclasses.replace(entry, seq=len(logs) + 1))

    async def save_credential(self, cred: CredentialRecord) -> None:
        # 刷新移尾：同 credential_id 新代际覆盖旧代际，按最新保存序可见
        self._credentials.pop(cred.credential_id, None)
        self._credentials[cred.credential_id] = cred

    async def invalidate_credential(self, credential_id: str) -> None:
        self._credentials.pop(credential_id, None)  # 幂等：作废已作废凭证为无操作

    async def finalize(self, record: TerminalRecord) -> None:
        # 先行落盘；io_effects 事后补记以再次 finalize 覆盖，终态性不变
        self._terminals[record.instance_id] = record

    async def load_instance(self, instance_id: str) -> InstanceRecord | None:
        return self._instances.get(instance_id)

    async def load_flow(self, flow_version: FlowVersion) -> Flow | None:
        text = self._flows.get(flow_version)
        return None if text is None else flowcodec.parse_flow(text)

    async def list_pending_instances(self) -> tuple[InstanceId, ...]:
        return tuple(iid for iid in self._instances if iid not in self._terminals)

    async def load_blackboard(self, instance_id: str) -> Blackboard:
        return board.replay(tuple(self._board_ops.get(instance_id, ())))

    async def load_log(self, instance_id: str) -> tuple[LogEntry, ...]:
        return tuple(self._logs.get(instance_id, ()))

    async def load_credentials(self, instance_id: str) -> tuple[CredentialRecord, ...]:
        return tuple(c for c in self._credentials.values() if c.instance_id == instance_id)
