"""Guard 三通径拦截测试（任务 11.1；REQ-CHN-001、REQ-EXE-010 后半）。

不合规提交的断言双保险：返回 rejected + spy 引擎触碰计数为零（引擎未
收到/流程未启动）；合规提交正向走通（真引擎 + MemoryStore + FixedClock，
无随机、无真实时钟、无真实网络）。
"""

from __future__ import annotations

from dataclasses import replace

from tests.support.builders import mk_egress, mk_flow, mk_ingress
from tests.support.channel_harness import EngineSpy, human_flow, make_engine, wait_flow
from tests.support.memory_store import MemoryStore

from stepagent import JsonValue
from stepagent.channel.api import DefaultChannel, SubmissionOutcome, ingress_route
from stepagent.channel.dedup import DedupGate
from stepagent.channel.guard import SchemaGuard
from stepagent.engine.api import TriggerEvent
from stepagent.executors.io_port import Channel, GuardResult, RawEvent
from stepagent.persistence.records import InstanceId

_SCHEMAS: dict[str, JsonValue] = {
    "in": {
        "type": "object",
        "properties": {
            "msg": {
                "type": "object",
                "properties": {"body": {"type": "string"}},
                "required": ["body"],
            }
        },
        "required": ["msg"],
    },
    "rep": {
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
    },
    "d": {
        "type": "object",
        "properties": {"ok": {"type": "boolean"}},
        "required": ["ok"],
    },
}


def _ingress_channel(
    endpoint: str = "ep", dedup_key: str | None = None
) -> tuple[DefaultChannel, EngineSpy]:
    engine, _store = make_engine()
    spy = EngineSpy(engine)
    flow = mk_flow(mk_ingress(), mk_egress("out", reads=("request",)))
    route = replace(ingress_route(flow, "ingress"), dedup_key=dedup_key)
    channel = DefaultChannel(
        spy, SchemaGuard(_SCHEMAS), DedupGate(), routes={endpoint: route}
    )
    return channel, spy


async def _suspended_wait_channel(
) -> tuple[DefaultChannel, EngineSpy, MemoryStore, str, InstanceId]:
    """ingress → IO_WAIT 挂起实例：返回 (渠道, spy, store, 凭证 id, 实例 id)。"""
    engine, store = make_engine()
    spy = EngineSpy(engine)
    instance_id = await engine.start(wait_flow(), TriggerEvent(endpoint="ingress"))
    channel = DefaultChannel(spy, SchemaGuard(_SCHEMAS), DedupGate())
    return channel, spy, store, f"{instance_id}:w:1", instance_id


async def _suspended_human_channel() -> tuple[DefaultChannel, EngineSpy, str]:
    """JUDGE(human) 挂起实例：返回 (渠道, spy, 凭证 id)。"""
    engine, _store = make_engine()
    spy = EngineSpy(engine)
    instance_id = await engine.start(human_flow(), TriggerEvent(endpoint="ingress"))
    channel = DefaultChannel(spy, SchemaGuard(_SCHEMAS), DedupGate())
    return channel, spy, f"{instance_id}:h:1"


# ---- ingress 通径（input_schema 拦截；REQ-EXE-010 后半）----


async def test_ingress_rejects_input_schema_violation_without_start() -> None:
    channel, spy = _ingress_channel()
    outcome = await channel.ingress(RawEvent("ep", {"msg": {}}))
    assert outcome.outcome == "rejected"
    assert outcome.instance_id is None
    assert outcome.reason is not None
    assert outcome.reason.startswith("ingress.rejected/schema_violation")
    assert spy.start_calls == []
    assert len(channel.ingress_events) == 1


async def test_ingress_accepts_compliant_event_and_starts_flow() -> None:
    channel, spy = _ingress_channel()
    outcome = await channel.ingress(RawEvent("ep", {"msg": {"body": "hi"}}))
    assert outcome.outcome == "accepted"
    assert outcome.instance_id is not None
    assert spy.start_calls == ["ingress"]


async def test_ingress_dedup_key_rejects_duplicate_event() -> None:
    channel, spy = _ingress_channel(dedup_key="msg.body")
    first = await channel.ingress(RawEvent("ep", {"msg": {"body": "m1"}}))
    second = await channel.ingress(RawEvent("ep", {"msg": {"body": "m1"}}))
    assert first.outcome == "accepted"
    assert second.outcome == "rejected"
    assert second.reason is not None
    assert second.reason.startswith("ingress.rejected/duplicate_event")
    assert spy.start_calls == ["ingress"]


async def test_ingress_missing_dedup_key_value_rejected() -> None:
    channel, spy = _ingress_channel(dedup_key="msg.id")
    outcome = await channel.ingress(RawEvent("ep", {"msg": {"body": "hi"}}))
    assert outcome.outcome == "rejected"
    assert outcome.reason is not None
    assert outcome.reason.startswith("ingress.rejected/dedup_key_missing")
    assert spy.start_calls == []


async def test_ingress_dedup_key_type_dimension_distinct() -> None:
    """数字 1 与字符串 "1" 为不同去重键（JSON 量纲规范化，不误杀）。"""
    channel, spy = _ingress_channel(dedup_key="msg.id")
    first = await channel.ingress(RawEvent("ep", {"msg": {"body": "ok", "id": 1}}))
    second = await channel.ingress(RawEvent("ep", {"msg": {"body": "ok", "id": "1"}}))
    assert first.outcome == "accepted"
    assert second.outcome == "accepted"
    assert spy.start_calls == ["ingress", "ingress"]


async def test_ingress_unknown_endpoint_rejected() -> None:
    channel, spy = _ingress_channel()
    outcome = await channel.ingress(RawEvent("ghost", {}))
    assert outcome.outcome == "rejected"
    assert outcome.reason is not None
    assert outcome.reason.startswith("ingress.rejected/no_route")
    assert spy.start_calls == []


# ---- 回复通径（reply_schema / decision_schema 拦截；REQ-CHN-001）----


async def test_reply_schema_violation_rejected_without_engine_touch() -> None:
    channel, spy, _store, credential_id, _instance = await _suspended_wait_channel()
    outcome = await channel.submit_reply(
        credential_id, "schema://rep", {"text": 123}, mount="reply"
    )
    assert outcome.outcome == "rejected"
    assert outcome.origin == "guard"
    assert outcome.reason is not None
    assert outcome.reason.startswith("guard.rejected/schema_violation")
    assert spy.submit_calls == []


async def test_reply_compliant_lands_blackboard() -> None:
    channel, spy, store, credential_id, instance = await _suspended_wait_channel()
    outcome = await channel.submit_reply(
        credential_id, "schema://rep", {"text": "hi"}, mount="reply"
    )
    assert outcome == SubmissionOutcome("accepted", "engine", None)
    assert spy.submit_calls == [credential_id]
    assert spy.submit_payloads == [{"reply": {"text": "hi"}}]
    board = await store.load_blackboard(instance)
    assert board["reply"] == {"text": "hi"}


async def test_decision_schema_violation_rejected_without_engine_touch() -> None:
    channel, spy, credential_id = await _suspended_human_channel()
    outcome = await channel.submit_reply(
        credential_id, "schema://d", {"ok": "yes"}, mount="verdict"
    )
    assert outcome.outcome == "rejected"
    assert outcome.origin == "guard"
    assert outcome.reason is not None
    assert outcome.reason.startswith("guard.rejected/schema_violation")
    assert spy.submit_calls == []


async def test_decision_compliant_reaches_engine() -> None:
    channel, spy, credential_id = await _suspended_human_channel()
    outcome = await channel.submit_reply(
        credential_id, "schema://d", {"ok": True}, mount="verdict"
    )
    assert outcome == SubmissionOutcome("accepted", "engine", None)
    assert spy.submit_calls == [credential_id]


# ---- Guard 单元（引用解析与保守拒收）----


def test_guard_rejects_non_schema_ref() -> None:
    verdict = SchemaGuard(_SCHEMAS).check("template://t", {})
    assert verdict.outcome == "rejected"
    assert verdict.reason is not None
    assert verdict.reason.startswith("guard.rejected/schema_ref_invalid")


def test_guard_rejects_unknown_schema() -> None:
    verdict = SchemaGuard(_SCHEMAS).check("schema://ghost", {})
    assert verdict.outcome == "rejected"
    assert verdict.reason is not None
    assert verdict.reason.startswith("guard.rejected/schema_unknown")


def test_guard_rejects_invalid_schema_itself() -> None:
    verdict = SchemaGuard({"bad": {"type": "not-a-type"}}).check("schema://bad", {})
    assert verdict.outcome == "rejected"
    assert verdict.reason is not None
    assert verdict.reason.startswith("guard.rejected/schema_invalid")


def test_guard_accepts_compliant_payload() -> None:
    verdict = SchemaGuard(_SCHEMAS).check("schema://rep", {"text": "ok"})
    assert isinstance(verdict, GuardResult)
    assert verdict.outcome == "accepted"
    assert verdict.reason is None


async def test_reply_mountless_payload_passthrough_for_multi_writes() -> None:
    """多 writes（规则 9 顶层拆解）：挂载形态 payload 原样直通引擎。"""
    engine, _store = make_engine()
    spy = EngineSpy(engine)
    multi: dict[str, JsonValue] = {
        "multi": {
            "type": "object",
            "properties": {
                "part_a": {"type": "integer"},
                "part_b": {"type": "string"},
            },
            "required": ["part_a", "part_b"],
        }
    }
    channel = DefaultChannel(spy, SchemaGuard(multi), DedupGate())
    outcome = await channel.submit_reply(
        "iid:h:1", "schema://multi", {"part_a": 1, "part_b": "x"}
    )
    assert outcome == SubmissionOutcome("rejected", "engine", "credential_invalid")
    assert spy.submit_calls == ["iid:h:1"]
    assert spy.submit_payloads == [{"part_a": 1, "part_b": "x"}]


def test_default_channel_satisfies_channel_protocol() -> None:
    engine, _store = make_engine()
    channel: Channel = DefaultChannel(
        EngineSpy(engine), SchemaGuard(_SCHEMAS), DedupGate()
    )
    assert channel is not None
