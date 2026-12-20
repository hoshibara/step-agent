"""发送内部重试与 SendResult 三态测试（任务 11.3；REQ-CHN-005；设计 §6.3）。

覆盖：delivered（首投成功）、失败后重试成功（退避序列断言）、重试耗尽
（尝试次数 = max_attempts）、渠道故障（异常映射失败不抛异常）、
unsupported_dedup（零投递零记录）、max_attempts=1 无退避、退避表封顶。
全部经注入 transport 与注入 sleeper（无真实时钟、无真实网络）。
"""

from __future__ import annotations

from collections.abc import Sequence

from tests.support.channel_harness import EngineSpy, make_engine

from stepagent.channel.api import DefaultChannel, SendTransport
from stepagent.channel.dedup import DedupGate
from stepagent.channel.guard import SchemaGuard
from stepagent.executors.io_port import OutboundMessage


class _ScriptedTransport:
    """脚本化投递通道：结果按序消费，耗尽后默认成功；Exception 步骤抛出。"""

    def __init__(self, script: Sequence[bool | Exception]) -> None:
        self._script = list(script)
        self._index = 0
        self.deliver_calls: list[str] = []

    async def deliver(self, message: OutboundMessage) -> bool:
        self.deliver_calls.append(message.target)
        step: bool | Exception
        step = self._script[self._index] if self._index < len(self._script) else True
        self._index += 1
        if isinstance(step, Exception):
            raise step
        return step


class _RecordingSleeper:
    """注入 sleeper：记录退避等待序列（测试编排，无真实时钟）。"""

    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


def _channel(
    script: Sequence[bool | Exception] = (),
    *,
    supports_dedup: bool = True,
    max_attempts: int = 3,
) -> tuple[DefaultChannel, EngineSpy, _ScriptedTransport, _RecordingSleeper]:
    engine, _store = make_engine()
    spy = EngineSpy(engine)
    transport = _ScriptedTransport(script)
    sleeper = _RecordingSleeper()
    channel = DefaultChannel(
        spy,
        SchemaGuard({}),
        DedupGate(),
        transport=transport,
        send_max_attempts=max_attempts,
        sleep=sleeper,
        supports_dedup=supports_dedup,
    )
    return channel, spy, transport, sleeper


async def test_send_delivered_on_first_attempt() -> None:
    channel, _spy, transport, sleeper = _channel(script=(True,))
    result = await channel.send(OutboundMessage(target="u1", body="done"))
    assert result == "delivered"
    assert transport.deliver_calls == ["u1"]
    assert sleeper.calls == []
    assert channel.sent_messages == (OutboundMessage(target="u1", body="done"),)


async def test_send_retries_after_failure_then_delivers() -> None:
    channel, _spy, transport, sleeper = _channel(script=(False, True))
    result = await channel.send(OutboundMessage(target="u1", body="done"))
    assert result == "delivered"
    assert transport.deliver_calls == ["u1", "u1"]
    assert sleeper.calls == [0.1]
    assert len(channel.sent_messages) == 1


async def test_send_exhausted_after_max_attempts() -> None:
    channel, _spy, transport, sleeper = _channel(script=(False, False, False))
    result = await channel.send(OutboundMessage(target="u1", body="done"))
    assert result == "exhausted"
    assert len(transport.deliver_calls) == 3
    assert sleeper.calls == [0.1, 0.5]


async def test_send_exception_mapped_to_retry() -> None:
    channel, _spy, transport, _sleeper = _channel(
        script=(Exception("boom"), Exception("again"), True)
    )
    result = await channel.send(OutboundMessage(target="u1", body="done"))
    assert result == "delivered"
    assert len(transport.deliver_calls) == 3


async def test_send_all_exceptions_exhausted() -> None:
    channel, _spy, _transport, _sleeper = _channel(
        script=(Exception("a"), Exception("b"), Exception("c"))
    )
    result = await channel.send(OutboundMessage(target="u1", body="done"))
    assert result == "exhausted"


async def test_send_unsupported_dedup_short_circuits() -> None:
    channel, _spy, transport, _sleeper = _channel(supports_dedup=False)
    result = await channel.send(OutboundMessage(target="u1", body="done"))
    assert result == "unsupported_dedup"
    assert transport.deliver_calls == []
    assert channel.sent_messages == ()


async def test_send_single_attempt_has_no_backoff() -> None:
    channel, _spy, transport, sleeper = _channel(script=(False,), max_attempts=1)
    result = await channel.send(OutboundMessage(target="u1", body="done"))
    assert result == "exhausted"
    assert len(transport.deliver_calls) == 1
    assert sleeper.calls == []


async def test_send_backoff_caps_at_last_entry() -> None:
    channel, _spy, _transport, sleeper = _channel((False,) * 6, max_attempts=6)
    result = await channel.send(OutboundMessage(target="u1", body="done"))
    assert result == "exhausted"
    assert sleeper.calls == [0.1, 0.5, 2.0, 2.0, 2.0]


def test_scripted_transport_satisfies_send_transport_protocol() -> None:
    transport: SendTransport = _ScriptedTransport((True,))
    assert transport is not None
