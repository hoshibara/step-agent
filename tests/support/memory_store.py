"""Store 协议的内存实现（测试基座）。

M2a 正式 memory 实现未合入本分支基线，本实现供 engine 测试消费，语义
与 §2.5.2(6) 契约一致：append_log 按调用顺序分配全序序列号、finalize
先行落盘（以记录顺序保证）。支持跨 Engine 共享——崩溃恢复测试中途
新建 Engine 经同一 store 恢复。
"""

from __future__ import annotations

from dataclasses import replace

from stepagent import JsonValue
from stepagent.dsl.flow import Flow
from stepagent.dsl.path import parse_path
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


def _set_path(board: dict[str, JsonValue], path: str, value: JsonValue) -> None:
    segs = parse_path(path)
    cur: dict[str, JsonValue] = board
    for seg in segs[:-1]:
        child = cur.get(seg)
        if not isinstance(child, dict):
            child = {}
            cur[seg] = child
        cur = child
    cur[segs[-1]] = value


class MemoryStore:
    """内存版 Store；calls 记录方法调用序（终态先行落盘等断言依据）。"""

    def __init__(self) -> None:
        self._flows: dict[FlowVersion, Flow] = {}
        self._instances: dict[InstanceId, InstanceRecord] = {}
        self._batches: dict[InstanceId, list[WriteBatch]] = {}
        self._logs: dict[InstanceId, list[LogEntry]] = {}
        self._credentials: dict[str, CredentialRecord] = {}
        self._invalidated: set[str] = set()
        self._terminals: dict[InstanceId, TerminalRecord] = {}
        self.calls: list[str] = []

    async def save_flow(self, flow: Flow) -> FlowVersion:
        self.calls.append("save_flow")
        version = flow.version()
        self._flows.setdefault(version, flow)
        return version

    async def create_instance(self, record: InstanceRecord) -> None:
        self.calls.append("create_instance")
        self._instances[record.instance_id] = record

    async def write_blackboard(self, instance_id: str, batch: WriteBatch) -> None:
        self.calls.append("write_blackboard")
        self._batches.setdefault(instance_id, []).append(batch)

    async def append_log(self, instance_id: str, entry: LogEntry) -> None:
        self.calls.append("append_log")
        logs = self._logs.setdefault(instance_id, [])
        logs.append(replace(entry, seq=len(logs)))

    async def save_credential(self, cred: CredentialRecord) -> None:
        self.calls.append("save_credential")
        self._credentials[cred.credential_id] = cred

    async def invalidate_credential(self, credential_id: str) -> None:
        self.calls.append("invalidate_credential")
        self._invalidated.add(credential_id)

    async def finalize(self, record: TerminalRecord) -> None:
        self.calls.append("finalize")
        self._terminals[record.instance_id] = record

    async def load_instance(self, instance_id: InstanceId) -> InstanceRecord | None:
        return self._instances.get(instance_id)

    async def load_flow(self, flow_version: FlowVersion) -> Flow | None:
        return self._flows.get(flow_version)

    async def list_pending_instances(self) -> tuple[InstanceId, ...]:
        return tuple(sorted(iid for iid in self._instances if iid not in self._terminals))

    async def load_blackboard(self, instance_id: InstanceId) -> Blackboard:
        return self.board(instance_id)

    async def load_log(self, instance_id: InstanceId) -> tuple[LogEntry, ...]:
        return tuple(self._logs.get(instance_id, ()))

    async def load_credentials(self, instance_id: InstanceId) -> tuple[CredentialRecord, ...]:
        return tuple(
            cred
            for _, cred in sorted(self._credentials.items())
            if cred.instance_id == instance_id
        )

    # ---- 测试辅助（只读视图，断言用）----

    def board(self, instance_id: InstanceId) -> Blackboard:
        board: dict[str, JsonValue] = {}
        for batch in self._batches.get(instance_id, ()):
            for op in batch:
                _set_path(board, op.path, op.value)
        return board

    def log(self, instance_id: InstanceId) -> tuple[LogEntry, ...]:
        return tuple(self._logs.get(instance_id, ()))

    def terminal(self, instance_id: InstanceId) -> TerminalRecord | None:
        return self._terminals.get(instance_id)

    def credential(self, credential_id: str) -> CredentialRecord | None:
        return self._credentials.get(credential_id)

    def is_credential_invalidated(self, credential_id: str) -> bool:
        return credential_id in self._invalidated
