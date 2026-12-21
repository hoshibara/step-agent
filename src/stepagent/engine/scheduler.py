"""调度内核（设计 §7；Tech-Design §2.4.3(d)(e)）。

事件驱动激活集：控制跳转把目标加入激活集，写入事件使数据流下游加入
激活集——激活不预传播（写入事件发生前不存在已激活的等待者）。就绪 =
在激活集内 且 reads 每字段已写入（is_ancestor 前缀匹配，祖先写入即可）；
reads error 的节点仅由跳转激活满足就绪。全部集合遍历按 node_id 字典序
（重放逐字节一致的实现基础，REQ-DFX-003）。执行器产出（Produced）由
engine 过契约把守后写黑板——执行器不直接写黑板、不直接调 Store。

出口节点的发送实现为实例状态机内的原子序列（§2.4.3(g)）：检查终态
标志 → 执行器内发送 → 成功即终态落盘；并行竞态时第一个完成发送的
建立终态，后续发送请求在检查阶段发现终态即拦截并记录。
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import replace

from stepagent import JsonValue
from stepagent.dsl.flow import IngressImpl, JudgeHumanImpl, Node, WaitImpl
from stepagent.dsl.path import is_ancestor, parse_path
from stepagent.engine.activation import (
    ActivationRecord,
    CredentialState,
    DroppedActivation,
    ErrorContext,
    FailureCode,
)
from stepagent.engine.board import set_path, try_get_path
from stepagent.engine.clock import Clock
from stepagent.engine.instance import Instance, InstanceStatus
from stepagent.engine.protocol import (
    Accepted,
    ExecutionContext,
    ExecutorOutcome,
    ExecutorRegistry,
    Failed,
    Produced,
    Rejected,
    Routed,
    SubmitOutcome,
    Suspended,
)
from stepagent.persistence.api import Store
from stepagent.persistence.records import (
    CredentialRecord,
    IoEffect,
    LogEntry,
    LogKind,
    Outcome,
    TerminalRecord,
    WriteOp,
)


def _error_detail(error: ErrorContext) -> dict[str, JsonValue]:
    return {
        "failed_node_id": error.failed_node_id,
        "code": error.code,
        "message": error.message,
        "occurred_at": error.occurred_at,
    }


class _PayloadMissing:
    """触发载荷路径未命中哨兵（区别于载荷中已存在的 null 值）。"""


_PAYLOAD_MISSING = _PayloadMissing()


def _lookup_payload(
    payload: Mapping[str, JsonValue], path: str
) -> JsonValue | _PayloadMissing:
    """按字段路径导航触发载荷（点分寻址，``\\.`` 转义同 dsl 规范）。"""
    try:
        segments = parse_path(path)
    except ValueError:
        return _PAYLOAD_MISSING
    current: JsonValue = dict(payload)
    for seg in segments:
        if not isinstance(current, dict) or seg not in current:
            return _PAYLOAD_MISSING
        current = current[seg]
    return current


def sla_seconds(inst: Instance, node: Node) -> int:
    """挂起等待时限（秒）：human 未声明取策略默认，其余挂起类型必声明。"""
    impl = node.impl
    if isinstance(impl, JudgeHumanImpl):
        if impl.sla_seconds is not None:
            return impl.sla_seconds
        return inst.flow.policy.human_sla_default.value
    if isinstance(impl, WaitImpl):
        return impl.sla_seconds
    return 0


# ---- 就绪判定（REQ-ENG-003/004）----


def field_satisfied(inst: Instance, field: str) -> bool:
    """字段已写入 = 写入表存在该路径或其祖先路径的写入（前缀匹配）。"""
    return any(is_ancestor(w, field) for w in inst.written)


def is_ready(inst: Instance, node: Node, rec: ActivationRecord) -> bool:
    """就绪 = 在激活集内 且 reads 每字段已写入；error 仅控制激活满足。"""
    reads_error = any(is_ancestor("error", f) for f in node.reads)
    if reads_error and rec.kind != "control":
        return False
    for field in node.reads:
        if is_ancestor("error", field):
            continue
        if not field_satisfied(inst, field):
            return False
    return True


def ready_nodes(inst: Instance) -> list[str]:
    """就绪节点清单（node_id 字典序；仅激活未开始态可执行）。"""
    result: list[str] = []
    for nid in sorted(inst.activation):
        if inst.node_state[nid] != "act":
            continue
        if is_ready(inst, inst.nodes[nid], inst.activation[nid]):
            result.append(nid)
    return result


# ---- 激活集操作（REQ-ENG-001/002）----


def activate_data(inst: Instance, nid: str, writer: str) -> None:
    """写入事件激活：reads 与写入区域有前缀关系的下游加入激活集。"""
    st = inst.node_state[nid]
    if st == "inact":
        inst.activation[nid] = ActivationRecord(kind="data", writer=writer)
        inst.node_state[nid] = "act"
    elif st == "act":
        rec = inst.activation.get(nid)
        if rec is not None and rec.kind == "data":
            inst.activation[nid] = ActivationRecord(kind="data", writer=writer)


def _router_gated_targets(inst: Instance) -> frozenset[str]:
    """ROUTER 门控目标集合：全部分支目标与 default 目标（设计 §7）。

    "ROUTER 求值后仅沿选中分支传播"——分支目标的到达路径是选边跳转
    （控制激活），不被上游写入事件直接数据激活（否则未选分支也会因
    共享上游产物而执行，绕过路由语义）。
    """
    gated: set[str] = set()
    for nid in sorted(inst.nodes):
        node = inst.nodes[nid]
        if node.type != "ROUTER":
            continue
        gated.update(branch.to for branch in node.branches)
        if node.default_to is not None:
            gated.add(node.default_to)
    return frozenset(gated)


def propagate_write(inst: Instance, writer: str, path: str) -> None:
    """写入事件传播（不预传播：写入事件发生前不存在已激活的等待者）。

    ROUTER 分支目标被门控（不数据激活）——它们仅由选边跳转控制激活
    （设计 §7"ROUTER 求值后仅沿选中分支传播"）。
    """
    gated = _router_gated_targets(inst)
    for nid in sorted(inst.nodes):
        if nid == writer or nid in gated:
            continue
        node = inst.nodes[nid]
        if any(is_ancestor(path, field) for field in node.reads):
            activate_data(inst, nid, writer)


def activate_control(inst: Instance, nid: str, error: ErrorContext | None) -> str:
    """控制激活（跳转目标/触发端点）；返回 activated/refreshed/dropped。

    挂起中收到新跳转激活 → 同 key 刷新（凭证代际 +1、激活记录与 error
    上下文更新、重派由调度自然执行、SLA 随重派重算，§2.4.3(f)）；
    执行中/完成后新激活 → 静默失效 + 告警携带被丢弃的 error 上下文
    （至多一次执行，设计 §3.1）。
    """
    st = inst.node_state[nid]
    if st == "inact":
        inst.activation[nid] = ActivationRecord(kind="control", error=error)
        inst.node_state[nid] = "act"
        return "activated"
    if st == "act":
        # 重激活继承旧代际：act 态已可能携带历史代际（susp → refresh →
        # 重派前的跳转），重置为 1 会让后续凭证 id 与已作废的历史凭证
        # 冲突（generation_stale 防御失效）。
        old = inst.activation.get(nid)
        gen = old.generation if old is not None else 1
        inst.activation[nid] = ActivationRecord(kind="control", error=error, generation=gen)
        inst.node_state[nid] = "act"
        return "activated"
    if st == "susp":
        _refresh(inst, nid, error)
        return "refreshed"
    inst.dropped.append(DroppedActivation(node_id=nid, error=error))
    return "dropped"


def _refresh(inst: Instance, nid: str, error: ErrorContext | None) -> tuple[str, int]:
    """同 key 刷新的内存迁移；返回 (旧凭证 id, 新代际) 供留痕落盘。"""
    old = inst.activation.get(nid)
    new_gen = (old.generation + 1) if old is not None else 1
    inst.activation[nid] = ActivationRecord(kind="control", error=error, generation=new_gen)
    old_cid = f"{inst.record.instance_id}:{nid}:{old.generation}" if old is not None else ""
    if old_cid and old_cid in inst.credentials:
        cred = inst.credentials[old_cid]
        if cred.status == "issued":
            inst.credentials[old_cid] = replace(cred, status="invalidated", reason="refreshed")
            inst.deadlines.pop(old_cid, None)
    inst.node_state[nid] = "act"
    return old_cid, new_gen


# ---- 跳转即隔离与复活（REQ-ENG-005/006）----


def quarantine(inst: Instance, source: Node) -> tuple[str, ...]:
    """跳转即隔离：撤销仅因等待跳转源产出而数据激活的记录。

    撤销按字段依赖精确判定：激活记录为数据来源、节点处于激活未开始态、
    且存在未满足的 reads 字段被跳转源的写入区域覆盖（该字段在当前路径
    变体上不可满足）。解除的是"等待"不是"许可"——控制激活记录不撤销；
    被隔离节点不入黑名单，后续任何激活节点写入其等待字段（如修复节点
    补写前置事实），写入事件照常触发其重新激活——复活是写入事件传播的
    自然结果，无特殊分支（设计 §7/§9）。
    """
    dropped: list[str] = []
    for nid in sorted(inst.activation):
        rec = inst.activation[nid]
        if rec.kind != "data" or inst.node_state[nid] != "act":
            continue
        node = inst.nodes[nid]
        for field in node.reads:
            if field_satisfied(inst, field):
                continue
            if any(is_ancestor(sw, field) for sw in source.writes):
                del inst.activation[nid]
                inst.node_state[nid] = "inact"
                dropped.append(nid)
                break
    return tuple(dropped)


# ---- 跳转与终态（REQ-ENG-014）----


async def jump(
    store: Store,
    clock: Clock,
    inst: Instance,
    from_id: str,
    to_id: str,
    error: ErrorContext | None,
) -> None:
    """控制跳转：目标控制激活（error 上下文随激活记录交付，不进黑板）。"""
    now = clock.now()
    iid = inst.record.instance_id
    inst.terminated.add(from_id)
    quarantine(inst, inst.nodes[from_id])
    result = activate_control(inst, to_id, error)
    detail: dict[str, JsonValue] = {"to": to_id}
    if error is not None:
        detail["error"] = _error_detail(error)
    await store.append_log(iid, LogEntry(LogKind.CONTROL_JUMP, from_id, detail, now))
    if result == "refreshed":
        old_cid, new_gen = _refresh_result(inst, to_id)
        if old_cid:
            await store.append_log(
                iid,
                LogEntry(
                    LogKind.CREDENTIAL_INVALIDATED,
                    to_id,
                    {"credential_id": old_cid, "reason": "refreshed"},
                    now,
                ),
            )
            await store.invalidate_credential(old_cid)
        await store.append_log(
            iid,
            LogEntry(
                LogKind.CREDENTIAL_REFRESHED,
                to_id,
                {"credential_id": f"{iid}:{to_id}:{new_gen}", "generation": new_gen},
                now,
            ),
        )


def _refresh_result(inst: Instance, nid: str) -> tuple[str, int]:
    """读取刷新后的代际信息（与 _refresh 的迁移配套，供留痕落盘）。"""
    rec = inst.activation.get(nid)
    new_gen = rec.generation if rec is not None else 1
    old_cid = f"{inst.record.instance_id}:{nid}:{new_gen - 1}" if new_gen > 1 else ""
    return old_cid, new_gen


async def finalize_instance(
    store: Store, clock: Clock, inst: Instance, outcome: Outcome
) -> None:
    """终态建立：终态记录先行落盘（含未执行清单），随后终态日志与凭证作废。"""
    now = clock.now()
    iid = inst.record.instance_id
    inst.outcome = outcome
    inst.terminal_at = now
    status_map: dict[Outcome, InstanceStatus] = {
        "success": "success",
        "failure": "failure",
        "cancelled": "cancelled",
    }
    inst.status = status_map[outcome]
    unexecuted = inst.unexecuted()
    invalidated: list[str] = []
    for cid in sorted(inst.credentials):
        cred = inst.credentials[cid]
        if cred.status == "issued":
            inst.credentials[cid] = replace(cred, status="invalidated", reason="terminal")
            invalidated.append(cid)
    await store.finalize(
        TerminalRecord(
            instance_id=iid,
            outcome=outcome,
            unexecuted=unexecuted,
            io_effects=tuple(inst.io_effects),
            at=now,
        )
    )
    await store.append_log(
        iid, LogEntry(LogKind.INSTANCE_TERMINAL, None, {"outcome": outcome}, now)
    )
    for cid in invalidated:
        cred = inst.credentials[cid]
        await store.append_log(
            iid,
            LogEntry(
                LogKind.CREDENTIAL_INVALIDATED,
                cred.record.node_id,
                {"credential_id": cid, "reason": "terminal"},
                now,
            ),
        )
        await store.invalidate_credential(cid)


async def cancel_instance(store: Store, clock: Clock, inst: Instance) -> None:
    """实例级强取消：激活与等待全撤销、凭证作废、CANCELLED 第三终态。"""
    now = clock.now()
    iid = inst.record.instance_id
    inst.activation.clear()
    invalidated: list[str] = []
    for cid in sorted(inst.credentials):
        cred = inst.credentials[cid]
        if cred.status == "issued":
            inst.credentials[cid] = replace(cred, status="invalidated", reason="cancelled")
            inst.deadlines.pop(cid, None)
            invalidated.append(cid)
    await finalize_instance(store, clock, inst, "cancelled")
    for cid in invalidated:
        cred = inst.credentials[cid]
        await store.append_log(
            iid,
            LogEntry(
                LogKind.CREDENTIAL_INVALIDATED,
                cred.record.node_id,
                {"credential_id": cid, "reason": "cancelled"},
                now,
            ),
        )
        await store.invalidate_credential(cid)


# ---- 快照交付（REQ-ENG-020）----


def build_snapshot(
    inst: Instance, node: Node, rec: ActivationRecord
) -> dict[str, JsonValue]:
    """reads 快照：只交付声明字段（不可变），error 上下文按激活记录注入。

    IO_INGRESS 例外（Tech-Design §2.5.2(4b)）：reads 恒空（设计 §6.2），
    快照交付 impl.mapping 左值字段（从触发载荷导航）——mapping 求值的
    输入即"本端点声明的消息字段"，多端点场景互不掺杂。
    """
    impl = node.impl
    if node.type == "IO_INGRESS" and isinstance(impl, IngressImpl):
        snap: dict[str, JsonValue] = {}
        for msg_field in impl.mapping:
            value = _lookup_payload(inst.trigger_payload, msg_field)
            if not isinstance(value, _PayloadMissing):
                snap[msg_field] = value
        return snap
    snap = {}
    for field in node.reads:
        if is_ancestor("error", field):
            continue
        found, value = try_get_path(inst.blackboard, field)
        if found:
            snap[field] = value
    if rec.error is not None and any(is_ancestor("error", f) for f in node.reads):
        snap["error"] = _error_detail(rec.error)
    return snap


def build_context(clock: Clock, inst: Instance, nid: str) -> ExecutionContext:
    node = inst.nodes[nid]
    return ExecutionContext(
        node=node,
        snapshot=build_snapshot(inst, node, inst.activation[nid]),
        clock=clock,
        instance_id=inst.record.instance_id,
        generation=inst.activation[nid].generation,
    )


# ---- 执行编排（REQ-ENG-001/011/012）----


async def dispatch(registry: ExecutorRegistry, ctx: ExecutionContext) -> ExecutorOutcome:
    """派发执行器；未注册与执行器异常统一映射 infra_failure（§2.5.2(4)）。"""
    executor = registry.get(ctx.node.type)
    if executor is None:
        return Failed("infra_failure", f"执行器未注册: {ctx.node.type}")
    try:
        return await executor.execute(ctx)
    except Exception as exc:
        return Failed("infra_failure", f"执行器异常: {exc}")


async def run(
    store: Store, registry: ExecutorRegistry, clock: Clock, inst: Instance
) -> None:
    """调度到不动点：无就绪节点或实例终态即返回（挂起等待外部回复）。"""
    while not inst.is_terminal():
        ready = ready_nodes(inst)
        if not ready:
            return
        await execute_batch(store, registry, clock, inst, ready)


async def execute_batch(
    store: Store,
    registry: ExecutorRegistry,
    clock: Clock,
    inst: Instance,
    ready: list[str],
) -> None:
    """一批就绪节点的执行与结果处理：全程按 node_id 字典序（REQ-DFX-003）。

    非出口节点并发派发（任务预热）；处理循环按 ready 字典序统一收割——
    出口节点在自身字典序位置执行"终态检查 → 发送 → 终态建立"的原子
    临界序列（§2.4.3(g)），出口之间天然串行、并行竞态恰一条发出。
    """
    iid = inst.record.instance_id
    now = clock.now()
    for nid in ready:
        inst.node_state[nid] = "exec"
    for nid in ready:
        await store.append_log(iid, LogEntry(LogKind.NODE_STARTED, nid, None, now))
    tasks: dict[str, asyncio.Task[ExecutorOutcome]] = {}
    for nid in ready:
        if inst.nodes[nid].type != "IO_EGRESS":
            tasks[nid] = asyncio.create_task(
                dispatch(registry, build_context(clock, inst, nid))
            )
    for nid in ready:
        if inst.nodes[nid].type != "IO_EGRESS":
            outcome = await tasks[nid]
            await handle_outcome(store, registry, clock, inst, nid, outcome)
        else:
            if inst.is_terminal():
                inst.node_state[nid] = "intercepted"
                await store.append_log(
                    iid,
                    LogEntry(
                        LogKind.NODE_COMPLETED, nid, {"intercepted": True}, clock.now()
                    ),
                )
                continue
            outcome = await dispatch(registry, build_context(clock, inst, nid))
            await handle_outcome(store, registry, clock, inst, nid, outcome)


async def pump_instance(
    store: Store, registry: ExecutorRegistry, clock: Clock, inst: Instance
) -> None:
    """驱动到期 SLA 裁决与就绪调度（时钟推进后由宿主/测试调用）。

    回填与 SLA 超时的原子裁决：单线程事件循环内 submit 与超时在同一
    tick 串行处理——先落地者胜出、二者恰取其一（§2.4.3(f)）。
    """
    while not inst.is_terminal():
        now = clock.now()
        expired = [
            cid
            for cid in sorted(inst.deadlines)
            if inst.deadlines[cid] <= now
            and cid in inst.credentials
            and inst.credentials[cid].status == "issued"
        ]
        if not expired:
            break
        for cid in expired:
            await _handle_timeout(store, clock, inst, cid)
        await run(store, registry, clock, inst)


async def _handle_timeout(store: Store, clock: Clock, inst: Instance, cid: str) -> None:
    """SLA 超时裁决：凭证作废、超时出口跳转（内存迁移无 await 点）。"""
    now = clock.now()
    iid = inst.record.instance_id
    nid = inst.credentials[cid].record.node_id
    node = inst.nodes[nid]
    inst.credentials[cid] = replace(
        inst.credentials[cid], status="invalidated", reason="timeout"
    )
    inst.deadlines.pop(cid, None)
    inst.node_state[nid] = "done_timeout"
    await store.append_log(
        iid,
        LogEntry(
            LogKind.CREDENTIAL_INVALIDATED,
            nid,
            {"credential_id": cid, "reason": "timeout"},
            now,
        ),
    )
    await store.invalidate_credential(cid)
    on_timeout = _on_timeout_target(node)
    error = ErrorContext(
        failed_node_id=nid, code="timeout", message="等待超时", occurred_at=now
    )
    await jump(store, clock, inst, nid, on_timeout, error)


def _on_timeout_target(node: Node) -> str:
    impl = node.impl
    if isinstance(impl, JudgeHumanImpl):
        return impl.on_timeout
    if isinstance(impl, WaitImpl):
        return impl.on_timeout
    return ""


async def handle_outcome(
    store: Store,
    registry: ExecutorRegistry,
    clock: Clock,
    inst: Instance,
    nid: str,
    outcome: ExecutorOutcome,
) -> None:
    """结果处理：终态后丢弃进行中结果（强取消/终态竞态，设计 §7）。"""
    if inst.is_terminal():
        effect = IoEffect(
            description=f"节点 {nid} 的进行中副作用随终态丢弃", at=clock.now()
        )
        inst.io_effects.append(effect)
        inst.warnings.append(f"终态后丢弃节点 {nid} 的执行结果")
        assert inst.outcome is not None
        await store.finalize(
            TerminalRecord(
                instance_id=inst.record.instance_id,
                outcome=inst.outcome,
                unexecuted=inst.unexecuted(),
                io_effects=tuple(inst.io_effects),
                at=inst.terminal_at,
            )
        )
        return
    match outcome:
        case Produced(writes=writes):
            await handle_produced(store, clock, inst, nid, writes)
        case Routed(to=to):
            await handle_routed(store, clock, inst, nid, to)
        case Suspended(request=request):
            await handle_suspended(store, clock, inst, nid, request)
        case Failed(code=code, message=message):
            await handle_failed(store, clock, inst, nid, code, message)


async def handle_produced(
    store: Store,
    clock: Clock,
    inst: Instance,
    nid: str,
    writes: tuple[WriteOp, ...],
) -> None:
    """产出落地：契约把守（路径 ⊆ writes 声明）→ 写黑板 → 传播。"""
    node = inst.nodes[nid]
    for w in writes:
        if not any(is_ancestor(declared, w.path) for declared in node.writes):
            await handle_failed(
                store,
                clock,
                inst,
                nid,
                "schema_mismatch",
                f"产出路径未被 writes 声明覆盖: {w.path}",
            )
            return
    now = clock.now()
    iid = inst.record.instance_id
    for w in writes:
        set_path(inst.blackboard, w.path, w.value)
        inst.written.add(w.path)
        # 写入表记录节点 writes 声明区域（设计 §3.1：writes 声明写入该路径
        # 含其子树）——叶子与声明区域双记，就绪/传播按声明区域判定
        for declared in node.writes:
            if is_ancestor(declared, w.path):
                inst.written.add(declared)
    inst.node_state[nid] = "done"
    if writes:
        await store.write_blackboard(iid, writes)
        for w in writes:
            await store.append_log(
                iid, LogEntry(LogKind.WRITE_EVENT, nid, {"path": w.path}, now)
            )
    await store.append_log(
        iid,
        LogEntry(LogKind.NODE_COMPLETED, nid, {"writes": [w.path for w in writes]}, now),
    )
    for declared in node.writes:
        propagate_write(inst, nid, declared)
    if node.type == "IO_EGRESS":
        await finalize_instance(store, clock, inst, "success")


async def handle_routed(
    store: Store, clock: Clock, inst: Instance, nid: str, to: str
) -> None:
    """选边完成：仅沿选中分支传播（未选分支不激活，设计 §7）。"""
    now = clock.now()
    iid = inst.record.instance_id
    inst.node_state[nid] = "done"
    await store.append_log(iid, LogEntry(LogKind.NODE_COMPLETED, nid, {"writes": []}, now))
    if to in inst.nodes:
        await jump(store, clock, inst, nid, to, None)
    else:
        inst.warnings.append(f"选边目标不存在: {to}")


async def handle_suspended(
    store: Store,
    clock: Clock,
    inst: Instance,
    nid: str,
    request: Mapping[str, JsonValue],
) -> None:
    """挂起：签发凭证（代际 = 激活记录代际）、SLA 起算、等待外部回复。

    request 为派发材料（渠道派发是执行器侧职责，engine 不持有渠道引用）。
    """
    rec = inst.activation[nid]
    gen = rec.generation
    iid = inst.record.instance_id
    cid = f"{iid}:{nid}:{gen}"
    now = clock.now()
    cred = CredentialRecord(credential_id=cid, instance_id=iid, node_id=nid, generation=gen)
    inst.credentials[cid] = CredentialState(record=cred, status="issued")
    inst.deadlines[cid] = now + sla_seconds(inst, inst.nodes[nid]) * 1000
    inst.node_state[nid] = "susp"
    await store.append_log(
        iid, LogEntry(LogKind.NODE_SUSPENDED, nid, {"credential_id": cid}, now)
    )
    await store.append_log(
        iid,
        LogEntry(
            LogKind.CREDENTIAL_ISSUED,
            nid,
            {"credential_id": cid, "generation": gen},
            now,
        ),
    )
    await store.save_credential(cred)


async def handle_failed(
    store: Store,
    clock: Clock,
    inst: Instance,
    nid: str,
    code: FailureCode,
    message: str,
) -> None:
    """失败落地：失败日志 + on_failure 跳转（error 上下文随激活记录交付）。

    出口节点发送耗尽且未声明 on_failure → 失败终态（设计 §8 缺省）。
    """
    now = clock.now()
    iid = inst.record.instance_id
    inst.node_state[nid] = "fail"
    await store.append_log(
        iid, LogEntry(LogKind.NODE_FAILED, nid, {"code": code, "message": message}, now)
    )
    node = inst.nodes[nid]
    if node.on_failure is None:
        await finalize_instance(store, clock, inst, "failure")
        return
    error = ErrorContext(failed_node_id=nid, code=code, message=message, occurred_at=now)
    await jump(store, clock, inst, nid, node.on_failure, error)


async def land_submission(
    store: Store,
    registry: ExecutorRegistry,
    clock: Clock,
    inst: Instance,
    cred: CredentialState,
    payload: Mapping[str, JsonValue],
) -> SubmitOutcome:
    """回填落地：挂载对应性前置 → 凭证立即作废、payload 按挂载语义写
    黑板、节点完成、续调度。

    挂载对应性前置（设计 §6.8：引擎只接受过 schema 的合规回填）——
    回填顶层键 ⊆ writes 挂载路径才落地；不对应返回 ``Rejected(
    "schema_mismatch")``：凭证保持有效（提交者可修正重提）、节点状态
    不动、不触发失败跳转（旧实现失败跳转却向渠道回报 Accepted，构成
    "报成功实际失败"缝隙）。校验为纯内存同步判定（无 await 点），置于
    凭证作废之前不破坏原子裁决语义（§2.4.3(f)）。

    内存迁移（凭证落地作废）在事件处理内同步完成（无 await 点）——回填
    与重派/超时的原子裁决基础：先落地者胜出（§2.4.3(f)）。决定留痕
    （何时、填了什么）随 credential_landed 日志落盘；提交者身份由渠道
    认证上下文补充（M4c）。
    """
    now = clock.now()
    iid = inst.record.instance_id
    cid = cred.record.credential_id
    nid = cred.record.node_id
    node = inst.nodes[nid]
    if any(key not in node.writes for key in payload):
        return Rejected("schema_mismatch")
    inst.credentials[cid] = replace(cred, status="invalidated", reason="landed")
    inst.deadlines.pop(cid, None)
    decision: dict[str, JsonValue] = {"at": now, "payload": dict(payload)}
    await store.append_log(
        iid,
        LogEntry(
            LogKind.CREDENTIAL_LANDED,
            nid,
            {"credential_id": cid, "decision": decision},
            now,
        ),
    )
    await store.append_log(
        iid,
        LogEntry(
            LogKind.CREDENTIAL_INVALIDATED,
            nid,
            {"credential_id": cid, "reason": "landed"},
            now,
        ),
    )
    await store.invalidate_credential(cid)
    writes: list[WriteOp] = []
    for key in sorted(payload):
        writes.append(WriteOp(path=key, value=payload[key]))
    for w in writes:
        set_path(inst.blackboard, w.path, w.value)
        inst.written.add(w.path)
        # 同上：写入表记录 writes 声明区域（叶子与声明双记）
        for declared in node.writes:
            if is_ancestor(declared, w.path):
                inst.written.add(declared)
    inst.node_state[nid] = "done"
    if writes:
        await store.write_blackboard(iid, tuple(writes))
        for w in writes:
            await store.append_log(
                iid, LogEntry(LogKind.WRITE_EVENT, nid, {"path": w.path}, now)
            )
    await store.append_log(
        iid,
        LogEntry(LogKind.NODE_COMPLETED, nid, {"writes": [w.path for w in writes]}, now),
    )
    for declared in node.writes:
        propagate_write(inst, nid, declared)
    await run(store, registry, clock, inst)
    return Accepted()
