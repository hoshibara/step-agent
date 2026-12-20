"""memory/cron/webhook 适配器测试（任务 11.3；REQ-EXE-012；设计 §6.2/6.3）。

memory 收发记录断言（M2 fake 端口正式化承接）、cron 事件体全通径
（同样过 input_schema + dedup_key 去重）、webhook 出站端口注入
（fake 不联网；HttpxWebhook 经 httpx.MockTransport 验证状态映射与
网络故障归一，无真实网络）。全部注入 sleeper（无真实时钟）。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace

import httpx
from tests.support.builders import mk_egress, mk_flow, mk_ingress
from tests.support.channel_harness import EngineSpy, RecordingSleeper, make_engine

from stepagent import JsonValue
from stepagent.channel.adapters.cron import CronDeclaration, CronSource
from stepagent.channel.adapters.memory import MemoryChannel
from stepagent.channel.adapters.webhook import HttpxWebhook, WebhookChannel, WebhookOutbound
from stepagent.channel.api import DefaultChannel, ingress_route
from stepagent.channel.dedup import DedupGate
from stepagent.channel.guard import SchemaGuard
from stepagent.executors.io_port import (
    Channel,
    IngressOutcome,
    OutboundMessage,
    RawEvent,
    SendResult,
    TaskPayload,
)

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
}


class _FakeOutbound:
    """fake 出站端口（不真实联网）：结果脚本 + 调用记录。"""

    def __init__(self, results: Sequence[bool]) -> None:
        self._results = list(results)
        self.posts: list[tuple[str, str]] = []

    async def post(self, target: str, body: str) -> bool:
        self.posts.append((target, body))
        if self._results:
            return self._results.pop(0)
        return True


def _cron_channel(
    dedup_key: str | None = None,
) -> tuple[DefaultChannel, EngineSpy]:
    engine, _store = make_engine()
    spy = EngineSpy(engine)
    flow = mk_flow(mk_ingress(), mk_egress("out", reads=("request",)))
    route = replace(ingress_route(flow, "ingress"), dedup_key=dedup_key)
    channel = DefaultChannel(
        spy, SchemaGuard(_SCHEMAS), DedupGate(), routes={"cron": route}
    )
    return channel, spy


# ---- memory 适配器（收发记录可断言）----


async def test_memory_channel_records_inbound_dispatch_and_outbound() -> None:
    engine, _store = make_engine()
    gate = DedupGate()
    mem = MemoryChannel(EngineSpy(engine), SchemaGuard(_SCHEMAS), gate)
    protocol_check: Channel = mem
    ingress = await mem.ingress(RawEvent("ghost", {}))
    await mem.dispatch(
        TaskPayload(credential_id="i:w:1", node_id="w", title="t", materials={})
    )
    result = await mem.send(OutboundMessage(target="u1", body="done"))
    assert ingress.outcome == "rejected"
    assert result == "delivered"
    assert len(mem.ingress_events) == 1
    assert mem.dispatched_tasks == (
        TaskPayload(credential_id="i:w:1", node_id="w", title="t", materials={}),
    )
    assert mem.sent_messages == (OutboundMessage(target="u1", body="done"),)
    assert gate.check("i:w:1") is None
    assert protocol_check is not None


async def test_memory_channel_scripted_deliveries_exhaust() -> None:
    engine, _store = make_engine()
    mem = MemoryChannel(
        EngineSpy(engine),
        SchemaGuard(_SCHEMAS),
        DedupGate(),
        deliveries=(False, False, False),
        sleep=RecordingSleeper(),
    )
    exhausted: SendResult = await mem.send(OutboundMessage(target="u1", body="x"))
    assert exhausted == "exhausted"
    delivered: SendResult = await mem.send(OutboundMessage(target="u1", body="y"))
    assert delivered == "delivered"


async def test_memory_channel_unsupported_dedup_declaration() -> None:
    engine, _store = make_engine()
    mem = MemoryChannel(
        EngineSpy(engine), SchemaGuard(_SCHEMAS), DedupGate(), supports_dedup=False
    )
    result = await mem.send(OutboundMessage(target="u1", body="x"))
    assert result == "unsupported_dedup"
    assert mem.sent_messages == ()


# ---- cron 构造器（按声明构造事件体，同样过 input_schema）----


async def test_cron_source_fires_event_through_ingress() -> None:
    channel, spy = _cron_channel()
    cron = CronSource(channel, CronDeclaration("cron", {"msg": {"body": "daily"}}))
    first = await cron.fire()
    second = await cron.fire()
    assert first.outcome == "accepted"
    assert second.outcome == "accepted"
    assert first.instance_id is not None
    assert second.instance_id is not None
    assert spy.start_calls == ["ingress", "ingress"]
    assert cron.fired == 2


async def test_cron_sequence_field_distinguishes_triggers() -> None:
    channel, spy = _cron_channel(dedup_key="seq")
    cron = CronSource(
        channel,
        CronDeclaration("cron", {"msg": {"body": "daily"}}, sequence_field="seq"),
    )
    first = await cron.fire()
    second = await cron.fire()
    assert first.outcome == "accepted"
    assert second.outcome == "accepted"
    assert spy.start_calls == ["ingress", "ingress"]


async def test_cron_replayed_body_deduplicated() -> None:
    channel, spy = _cron_channel(dedup_key="msg.body")
    cron = CronSource(channel, CronDeclaration("cron", {"msg": {"body": "daily"}}))
    first = await cron.fire()
    replay = await cron.fire()
    assert first.outcome == "accepted"
    assert replay.outcome == "rejected"
    assert replay.reason is not None
    assert replay.reason.startswith("ingress.rejected/duplicate_event")
    assert spy.start_calls == ["ingress"]


async def test_cron_event_body_still_passes_input_schema() -> None:
    channel, spy = _cron_channel()
    cron = CronSource(channel, CronDeclaration("cron", {"msg": {}}))
    outcome = await cron.fire()
    assert outcome.outcome == "rejected"
    assert outcome.reason is not None
    assert outcome.reason.startswith("ingress.rejected/schema_violation")
    assert spy.start_calls == []


def test_cron_declaration_is_frozen_with_view_payload() -> None:
    declaration = CronDeclaration("cron", {"msg": {"body": "x"}})
    payload = declaration.payload
    try:
        payload["injected"] = "leak"  # type: ignore[index]
    except TypeError:
        pass
    assert "injected" not in declaration.payload


# ---- webhook 适配器骨架（出站端口注入，不真实联网）----


def test_fake_outbound_satisfies_webhook_outbound_protocol() -> None:
    outbound: WebhookOutbound = _FakeOutbound(())
    assert outbound is not None


async def test_webhook_channel_delivers_via_outbound_port() -> None:
    engine, _store = make_engine()
    outbound = _FakeOutbound((True,))
    channel = WebhookChannel(
        EngineSpy(engine), SchemaGuard({}), DedupGate(), outbound=outbound
    )
    result = await channel.send(
        OutboundMessage(target="http://svc/notify", body="done")
    )
    assert result == "delivered"
    assert outbound.posts == [("http://svc/notify", "done")]


async def test_webhook_channel_exhausts_after_failures() -> None:
    engine, _store = make_engine()
    outbound = _FakeOutbound((False, False, False))
    channel = WebhookChannel(
        EngineSpy(engine),
        SchemaGuard({}),
        DedupGate(),
        outbound=outbound,
        sleep=RecordingSleeper(),
    )
    result = await channel.send(OutboundMessage(target="u1", body="done"))
    assert result == "exhausted"
    assert len(outbound.posts) == 3


async def test_httpx_webhook_maps_status_codes() -> None:
    def _ok(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    def _created(request: httpx.Request) -> httpx.Response:
        return httpx.Response(201)

    def _fail(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    hook = HttpxWebhook()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_ok)) as client:
        assert await HttpxWebhook(client).post("http://test/notify", "body") is True
    async with httpx.AsyncClient(transport=httpx.MockTransport(_created)) as client:
        assert await HttpxWebhook(client).post("http://test/notify", "body") is True
    async with httpx.AsyncClient(transport=httpx.MockTransport(_fail)) as client:
        assert await HttpxWebhook(client).post("http://test/notify", "body") is False
    assert hook is not None


async def test_httpx_webhook_maps_network_failure() -> None:
    def _down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_down)) as client:
        result = await HttpxWebhook(client).post("http://test/notify", "body")
    assert result is False


def test_ingress_outcome_view() -> None:
    outcome = IngressOutcome("accepted", "iid", None)
    assert outcome.instance_id == "iid"
