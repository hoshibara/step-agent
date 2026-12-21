"""凭证代际去重与实例终止拒收测试（任务 11.2；REQ-CHN-002/003/004）。

拒收断言双保险：origin=dedup（渠道层拒收）+ spy 引擎触碰计数；真引擎
链路（FixedClock + ScriptedExecutor + MemoryStore，无随机无真实时钟）。
gate 单元覆盖代际刷新/重放不回退/判定序优先级。
"""

from __future__ import annotations

from tests.support.channel_harness import EngineSpy, make_engine, wait_flow
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.channel.api import DefaultChannel, SubmissionOutcome
from stepagent.channel.dedup import DedupGate
from stepagent.channel.guard import SchemaGuard
from stepagent.engine.api import Accepted, Engine, TriggerEvent
from stepagent.executors.io_port import TaskPayload
from stepagent.persistence.records import InstanceId

_SCHEMAS: dict[str, JsonValue] = {
    "rep": {
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
    },
}


async def _suspended() -> tuple[
    DefaultChannel, DedupGate, EngineSpy, MemoryStore, Engine, InstanceId
]:
    """IO_WAIT 挂起实例（gen1 凭证已签发）：全套装配。"""
    engine, store = make_engine()
    spy = EngineSpy(engine)
    gate = DedupGate()
    channel = DefaultChannel(spy, SchemaGuard(_SCHEMAS), gate)
    instance_id = await engine.start(wait_flow(), TriggerEvent(endpoint="ingress"))
    return channel, gate, spy, store, engine, instance_id


# ---- 渠道层拒收（真引擎链路）----


async def test_stale_generation_rejected_at_channel_without_engine_touch() -> None:
    channel, _gate, spy, _store, _engine, instance_id = await _suspended()
    stale = f"{instance_id}:w:1"
    await channel.dispatch(
        TaskPayload(
            credential_id=f"{instance_id}:w:2", node_id="w", title="重派", materials={}
        )
    )
    outcome = await channel.submit_reply(
        stale, "schema://rep", {"text": "late"}, mount="reply"
    )
    assert outcome == SubmissionOutcome("rejected", "dedup", "generation_stale")
    assert spy.submit_calls == []


async def test_landed_credential_rejected_after_normal_completion() -> None:
    channel, _gate, spy, store, _engine, instance_id = await _suspended()
    credential_id = f"{instance_id}:w:1"
    first = await channel.submit_reply(
        credential_id, "schema://rep", {"text": "hi"}, mount="reply"
    )
    assert first == SubmissionOutcome("accepted", "engine", None)
    assert spy.submit_calls == [credential_id]
    board = await store.load_blackboard(instance_id)
    assert board["reply"] == {"text": "hi"}
    second = await channel.submit_reply(
        credential_id, "schema://rep", {"text": "hi"}, mount="reply"
    )
    assert second == SubmissionOutcome("rejected", "dedup", "credential_invalid")
    assert spy.submit_calls == [credential_id]


async def test_terminated_instance_rejected_after_host_sync() -> None:
    channel, gate, spy, _store, engine, instance_id = await _suspended()
    await engine.cancel(instance_id)
    gate.mark_terminated(instance_id)
    outcome = await channel.submit_reply(
        f"{instance_id}:w:1", "schema://rep", {"text": "late"}, mount="reply"
    )
    assert outcome == SubmissionOutcome("rejected", "dedup", "instance_terminated")
    assert spy.submit_calls == []


async def test_termination_learned_from_engine_rejection() -> None:
    channel, _gate, spy, _store, engine, instance_id = await _suspended()
    credential_id = f"{instance_id}:w:1"
    await engine.cancel(instance_id)
    first = await channel.submit_reply(
        credential_id, "schema://rep", {"text": "late"}, mount="reply"
    )
    assert first == SubmissionOutcome("rejected", "engine", "instance_terminated")
    assert spy.submit_calls == [credential_id]
    second = await channel.submit_reply(
        credential_id, "schema://rep", {"text": "late"}, mount="reply"
    )
    assert second == SubmissionOutcome("rejected", "dedup", "instance_terminated")
    assert len(spy.submit_calls) == 1


async def test_malformed_credential_rejected_without_engine_touch() -> None:
    channel, _gate, spy, _store, _engine, _instance = await _suspended()
    outcome = await channel.submit_reply(
        "no-generation-segment", "schema://rep", {"text": "x"}, mount="reply"
    )
    assert outcome == SubmissionOutcome("rejected", "dedup", "credential_invalid")
    assert spy.submit_calls == []


async def test_engine_mount_mismatch_rejected_and_retryable() -> None:
    """引擎侧挂载不对应拒收透传渠道（rejected/engine），凭证不被 gate
    封闭——修正挂载形态后重提可达引擎并落地（A4 缝隙闭合：旧实现
    引擎失败跳转却回报 Accepted，提交者收到成功回执而节点已失败）。"""
    schemas: dict[str, JsonValue] = dict(_SCHEMAS)
    schemas["raw"] = {"type": "object"}
    engine, store = make_engine()
    spy = EngineSpy(engine)
    gate = DedupGate()
    channel = DefaultChannel(spy, SchemaGuard(schemas), gate)
    instance_id = await engine.start(wait_flow(), TriggerEvent(endpoint="ingress"))
    credential_id = f"{instance_id}:w:1"
    first = await channel.submit_reply(credential_id, "schema://raw", {"ghost": 1})
    assert first == SubmissionOutcome("rejected", "engine", "schema_mismatch")
    assert engine.state(instance_id).status == "running"
    second = await channel.submit_reply(
        credential_id, "schema://rep", {"text": "hi"}, mount="reply"
    )
    assert second == SubmissionOutcome("accepted", "engine", None)
    board = await store.load_blackboard(instance_id)
    assert board["reply"] == {"text": "hi"}


# ---- gate 单元（代际刷新 / 重放 / 判定序）----


def test_gate_dispatch_refreshes_active_generation() -> None:
    gate = DedupGate()
    gate.observe_dispatch("i:w:3")
    gate.observe_dispatch("i:w:7")
    assert gate.check("i:w:7") is None
    assert gate.check("i:w:3") == "generation_stale"


def test_gate_dispatch_replay_does_not_downgrade() -> None:
    gate = DedupGate()
    gate.observe_dispatch("i:w:7")
    gate.observe_dispatch("i:w:2")
    assert gate.check("i:w:7") is None
    assert gate.check("i:w:2") == "generation_stale"


def test_gate_mark_invalidated_rejects_same_generation() -> None:
    gate = DedupGate()
    gate.observe_dispatch("i:w:1")
    gate.mark_invalidated("i:w:1")
    assert gate.check("i:w:1") == "credential_invalid"


def test_gate_termination_takes_precedence_over_generation() -> None:
    gate = DedupGate()
    gate.observe_dispatch("i:w:2")
    gate.mark_terminated("i")
    assert gate.check("i:w:2") == "instance_terminated"


def test_gate_landed_then_redispatched_stale_wins() -> None:
    """gen1 落地后重派 gen2：旧代提交按代际拒收（重派语义，设计 §3.1）。"""
    gate = DedupGate()
    gate.observe_dispatch("i:w:1")
    gate.observe_submission("i:w:1", Accepted())
    gate.observe_dispatch("i:w:2")
    assert gate.check("i:w:1") == "generation_stale"
    assert gate.check("i:w:2") is None


def test_gate_dispatch_ignores_malformed_id_but_check_rejects() -> None:
    gate = DedupGate()
    gate.observe_dispatch("malformed")
    assert gate.check("malformed") == "credential_invalid"
