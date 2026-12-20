"""实例调度状态分区（Tech-Design §2.4.3(d)：全部调度状态按 instance_id 分区）。

黑板本身即实例级作用域（设计 §3.1）；本对象封装单实例的全部调度状态
（激活集/写入表/节点状态/凭证/终态标志），engine 持有
``dict[InstanceId, Instance]``——实例间互不共享。节点状态机见
§2.4.3(b)（inact/act/exec/susp/done/fail/done_timeout/intercepted）。
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Literal

from stepagent import JsonValue
from stepagent.dsl.flow import Flow, Node
from stepagent.engine.activation import (
    ActivationRecord,
    CredentialState,
    DroppedActivation,
)
from stepagent.persistence.records import (
    InstanceRecord,
    IoEffect,
    Outcome,
    Timestamp,
)

InstanceStatus = Literal["created", "running", "success", "failure", "cancelled"]

NodeState = Literal[
    "inact", "act", "exec", "susp", "done", "fail", "done_timeout", "intercepted"
]

_DONE_STATES: frozenset[str] = frozenset({"done", "fail", "done_timeout"})


class Instance:
    """单实例调度状态（可变内核状态；对外只读视图经 engine.state 暴露）。"""

    def __init__(self, record: InstanceRecord, flow: Flow) -> None:
        self.record = record
        self.flow = flow
        self.nodes: dict[str, Node] = {n.id: n for n in flow.nodes}
        self.status: InstanceStatus = "created"
        self.outcome: Outcome | None = None
        self.blackboard: dict[str, JsonValue] = {}
        self.written: set[str] = set()
        self.activation: dict[str, ActivationRecord] = {}
        self.node_state: dict[str, NodeState] = {nid: "inact" for nid in self.nodes}
        self.terminated: set[str] = set()
        self.credentials: dict[str, CredentialState] = {}
        self.deadlines: dict[str, Timestamp] = {}
        self.dropped: list[DroppedActivation] = []
        self.warnings: list[str] = []
        self.io_effects: list[IoEffect] = []
        self.terminal_at: Timestamp = 0
        # 触发载荷（本实例的 TriggerEvent.payload，引擎不落盘——IO_INGRESS
        # mapping 求值的输入源，Tech-Design §2.5.2(4b)；恢复不重放）。
        self.trigger_payload: Mapping[str, JsonValue] = MappingProxyType({})

    def is_terminal(self) -> bool:
        return self.outcome is not None

    def unexecuted(self) -> tuple[str, ...]:
        """未完整执行的节点清单（终态记录字段；区分全部完成与部分完成）。"""
        return tuple(
            sorted(nid for nid, st in self.node_state.items() if st not in _DONE_STATES)
        )
