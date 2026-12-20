"""持久化记录模型（frozen dataclass；Tech-Design §2.4.3(h) LogKind 枚举表）。

"进度"无独立字段（定案）：节点状态由执行日志重放推导（§2.4.3(h)）。
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Literal

from stepagent import JsonValue

InstanceId = str
FlowVersion = str
Timestamp = int


class LogKind(Enum):
    """执行日志条目类型（11 条，凭证生命周期全留痕）。"""

    NODE_STARTED = "node_started"
    NODE_COMPLETED = "node_completed"
    NODE_FAILED = "node_failed"
    NODE_SUSPENDED = "node_suspended"
    CONTROL_JUMP = "control_jump"
    WRITE_EVENT = "write_event"
    CREDENTIAL_ISSUED = "credential_issued"
    CREDENTIAL_REFRESHED = "credential_refreshed"
    CREDENTIAL_LANDED = "credential_landed"
    CREDENTIAL_INVALIDATED = "credential_invalidated"
    INSTANCE_TERMINAL = "instance_terminal"


@dataclass(frozen=True)
class LogEntry:
    """追加不可变日志条目；seq 为全序序列号（重放语义的一部分）。"""

    kind: LogKind
    node_id: str | None
    detail: JsonValue = None
    at: Timestamp = 0
    seq: int = 0  # 由 Store.append_log 分配


@dataclass(frozen=True)
class WriteOp:
    """黑板写入操作（追加式，路径按 dsl 字段路径规范）。"""

    path: str
    value: JsonValue


WriteBatch = tuple[WriteOp, ...]
Blackboard = dict[str, JsonValue]


@dataclass(frozen=True)
class DecisionTrace:
    """人工决定留痕（谁/何时/填了什么；REQ-DFX-009）。"""

    who: str
    at: Timestamp
    payload: JsonValue


@dataclass(frozen=True)
class CredentialRecord:
    """挂起凭证（挂起窗口专属上下文：generation 与 decision 留痕）。"""

    credential_id: str
    instance_id: InstanceId
    node_id: str
    generation: int
    decision: DecisionTrace | None = None


@dataclass(frozen=True)
class InstanceRecord:
    """实例记录；flow_version 创建时写入、此后只读（§2.2.1 实例绑定版本）。"""

    instance_id: InstanceId
    flow_version: FlowVersion
    created_at: Timestamp = 0


Outcome = Literal["success", "failure", "cancelled"]


@dataclass(frozen=True)
class IoEffect:
    """终止时进行中 IO 副作用的事后补记。"""

    description: str
    at: Timestamp = 0


@dataclass(frozen=True)
class TerminalRecord:
    """终态记录（先行落盘；含未执行节点清单）。"""

    instance_id: InstanceId
    outcome: Outcome
    unexecuted: tuple[str, ...] = ()
    io_effects: tuple[IoEffect, ...] = ()
    at: Timestamp = 0
