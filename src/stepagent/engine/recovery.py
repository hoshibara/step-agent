"""崩溃恢复：日志重放重建调度状态（Tech-Design §2.4.3(h)；REQ-ENG-018/019）。

恢复流程：加载实例记录（含 flow_version）→ 按版本加载 Flow（实例绑定
版本）→ 加载黑板（唯一事实源，不回填不覆盖——REQ-PST-002 高危点）→
按日志序列号重放：control_jump 重建激活集与隔离标记、write_event 重建
写入表、凭证操作记录重建凭证状态 → 凭证表对账 → 幂等重放决策（幂等
节点安全重放、非幂等凭 node_started 跳过——崩溃窗口响应丢失由人工
介入兜底）→ 恢复调度。重放只重建内存状态，不产生持久化副作用。
"""

from __future__ import annotations

from dataclasses import replace
from typing import cast

from stepagent import JsonValue
from stepagent.dsl.flow import ApiImpl, Node
from stepagent.engine import scheduler
from stepagent.engine.activation import CredentialState, ErrorContext, FailureCode
from stepagent.engine.clock import Clock
from stepagent.engine.instance import Instance
from stepagent.engine.protocol import ExecutorRegistry
from stepagent.persistence.api import Store
from stepagent.persistence.records import (
    CredentialRecord,
    InstanceId,
    LogEntry,
    LogKind,
)


def _detail_of(entry: LogEntry) -> dict[str, JsonValue]:
    if isinstance(entry.detail, dict):
        detail: dict[str, JsonValue] = entry.detail
        return detail
    return {}


def _parse_error(raw: object) -> ErrorContext | None:
    if not isinstance(raw, dict):
        return None
    failed = raw.get("failed_node_id")
    code = raw.get("code")
    message = raw.get("message")
    occurred = raw.get("occurred_at")
    if (
        not isinstance(failed, str)
        or not isinstance(code, str)
        or not isinstance(message, str)
        or not isinstance(occurred, int)
    ):
        return None
    return ErrorContext(
        failed_node_id=failed,
        code=cast(FailureCode, code),
        message=message,
        occurred_at=occurred,
    )


def _replay_entry(inst: Instance, entry: LogEntry) -> None:
    """单条日志重放：内存状态重建（与原执行同构，无持久化副作用）。"""
    nid = entry.node_id
    detail = _detail_of(entry)
    kind = entry.kind
    if kind == LogKind.NODE_STARTED:
        assert nid is not None
        inst.node_state[nid] = "exec"
    elif kind == LogKind.NODE_COMPLETED:
        assert nid is not None
        if detail.get("intercepted") is True:
            inst.node_state[nid] = "intercepted"
        else:
            inst.node_state[nid] = "done"
    elif kind == LogKind.NODE_FAILED:
        assert nid is not None
        inst.node_state[nid] = "fail"
    elif kind == LogKind.NODE_SUSPENDED:
        assert nid is not None
        inst.node_state[nid] = "susp"
    elif kind == LogKind.CONTROL_JUMP:
        assert nid is not None
        to = detail.get("to")
        inst.terminated.add(nid)
        if nid in inst.nodes:
            scheduler.quarantine(inst, inst.nodes[nid])
        if isinstance(to, str) and to in inst.nodes:
            scheduler.activate_control(inst, to, _parse_error(detail.get("error")))
    elif kind == LogKind.WRITE_EVENT:
        assert nid is not None
        path = detail.get("path")
        if isinstance(path, str):
            inst.written.add(path)
            scheduler.propagate_write(inst, nid, path)
    elif kind == LogKind.CREDENTIAL_ISSUED:
        assert nid is not None
        cid = detail.get("credential_id")
        gen = detail.get("generation")
        if isinstance(cid, str) and isinstance(gen, int):
            cred = CredentialRecord(
                credential_id=cid,
                instance_id=inst.record.instance_id,
                node_id=nid,
                generation=gen,
            )
            inst.credentials[cid] = CredentialState(record=cred, status="issued")
            rec = inst.activation.get(nid)
            if rec is not None:
                inst.activation[nid] = replace(rec, generation=gen)
    elif kind == LogKind.CREDENTIAL_REFRESHED:
        assert nid is not None
        gen = detail.get("generation")
        rec = inst.activation.get(nid)
        if rec is not None and isinstance(gen, int):
            inst.activation[nid] = replace(rec, generation=gen)
    elif kind == LogKind.CREDENTIAL_LANDED:
        cid = detail.get("credential_id")
        if isinstance(cid, str) and cid in inst.credentials:
            inst.credentials[cid] = replace(
                inst.credentials[cid], status="invalidated", reason="landed"
            )
            inst.deadlines.pop(cid, None)
    elif kind == LogKind.CREDENTIAL_INVALIDATED:
        cid = detail.get("credential_id")
        reason = detail.get("reason")
        if isinstance(cid, str) and cid in inst.credentials:
            inst.credentials[cid] = replace(
                inst.credentials[cid],
                status="invalidated",
                reason=reason if isinstance(reason, str) else None,
            )
            inst.deadlines.pop(cid, None)


def _is_idempotent(node: Node) -> bool:
    """幂等声明优先，类型默认兜底（设计 §8：GET 未声明视为幂等）。"""
    if node.idempotent is not None:
        return node.idempotent
    if node.type in ("SCRIPT", "TEMPLATE", "JUDGE"):
        return True
    if node.type == "API":
        impl = node.impl
        if isinstance(impl, ApiImpl) and impl.method == "GET":
            return True
    return False


async def recover_instance(
    store: Store, registry: ExecutorRegistry, clock: Clock, instance_id: InstanceId
) -> Instance | None:
    """单实例恢复：重放重建 → 对账 → 重放决策；已终态返回 None（跳过）。"""
    record = await store.load_instance(instance_id)
    if record is None:
        return None
    flow = await store.load_flow(record.flow_version)
    if flow is None:
        return None
    inst = Instance(record, flow)
    inst.blackboard = dict(await store.load_blackboard(instance_id))
    entries = await store.load_log(instance_id)
    for entry in sorted(entries, key=lambda e: e.seq):
        if entry.kind == LogKind.INSTANCE_TERMINAL:
            return None
        _replay_entry(inst, entry)
    for cred in await store.load_credentials(instance_id):
        if cred.credential_id not in inst.credentials:
            inst.credentials[cred.credential_id] = CredentialState(
                record=cred, status="issued"
            )
    for nid in sorted(inst.nodes):
        state = inst.node_state[nid]
        node = inst.nodes[nid]
        if node.type == "IO_INGRESS" and state in ("act", "exec"):
            # 触发载荷不落盘（渠道域资产，每实例仅一次触发）——恢复不重放
            # ingress（消息不可重取），实例以失败终态收束：ingress 无
            # on_failure 且下游永不就绪，终态是唯一可观察的出口（§6.2
            # "收不到 = 流程不启动"的恢复对应物）。
            inst.node_state[nid] = "fail"
            inst.warnings.append(
                f"触发端点 {nid} 崩溃于执行窗口，载荷不可重取——实例以失败终态收束"
            )
            await scheduler.finalize_instance(store, clock, inst, "failure")
            return None
        if state == "exec":
            if _is_idempotent(node):
                inst.node_state[nid] = "act"
            else:
                inst.warnings.append(
                    f"非幂等节点 {nid} 处于崩溃窗口，凭日志跳过重放（响应丢失由人工介入兜底）"
                )
        elif state == "susp":
            issued = [
                cid
                for cid in sorted(inst.credentials)
                if inst.credentials[cid].record.node_id == nid
                and inst.credentials[cid].status == "issued"
            ]
            if issued:
                latest = max(issued, key=lambda c: inst.credentials[c].record.generation)
                inst.deadlines[latest] = (
                    clock.now() + scheduler.sla_seconds(inst, node) * 1000
                )
            else:
                inst.node_state[nid] = "act"
    inst.status = "running"
    return inst
