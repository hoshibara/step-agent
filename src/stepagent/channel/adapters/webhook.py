"""webhook 适配器骨架（M4c 任务 11.3；出站 httpx 可注入，测试不真实联网）。

M4c 交付边界不含真实外部渠道对接（wecom 等为 M5 后续工作）：本骨架
交付出站端口协议与 httpx 默认实现——POST 正文出站，2xx 视为投递成功，
网络故障映射投递失败交重试层（渠道故障 → exhausted，不抛异常）。
真实联网仅在组合根注入缺省 ``HttpxWebhook`` 时发生；测试注入
``WebhookOutbound`` fake（依赖倒置）。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from typing import Protocol

import httpx

from stepagent.channel.api import DefaultChannel, IngressRoute, SubmittingEngine
from stepagent.channel.dedup import DedupGate
from stepagent.executors.io_port import Guard, OutboundMessage


class WebhookOutbound(Protocol):
    """出站端口（依赖倒置——测试注入 fake，不真实联网）。"""

    async def post(self, target: str, body: str) -> bool: ...


class _WebhookDelivery:
    """WebhookOutbound → SendTransport 适配。"""

    def __init__(self, outbound: WebhookOutbound) -> None:
        self._outbound = outbound

    async def deliver(self, message: OutboundMessage) -> bool:
        return await self._outbound.post(message.target, message.body)


class HttpxWebhook:
    """httpx 出站默认实现（骨架）：POST 正文出站，2xx 成功、HTTPError 失败。

    client 缺省时按调用即建即关（骨架行为）；生产经组合根注入共享 client。
    """

    def __init__(self, client: httpx.AsyncClient | None = None) -> None:
        self._client = client

    async def post(self, target: str, body: str) -> bool:
        if self._client is not None:
            return await self._post(self._client, target, body)
        async with httpx.AsyncClient() as client:
            return await self._post(client, target, body)

    async def _post(self, client: httpx.AsyncClient, target: str, body: str) -> bool:
        try:
            response = await client.post(target, content=body)
        except httpx.HTTPError:
            return False
        return 200 <= response.status_code < 300


class WebhookChannel(DefaultChannel):
    """webhook 渠道：出站经注入端口（缺省 HttpxWebhook 骨架）。"""

    def __init__(
        self,
        engine: SubmittingEngine,
        guard: Guard,
        gate: DedupGate,
        *,
        outbound: WebhookOutbound | None = None,
        routes: Mapping[str, IngressRoute] | None = None,
        supports_dedup: bool = True,
        send_max_attempts: int = 3,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__(
            engine,
            guard,
            gate,
            routes=routes,
            transport=_WebhookDelivery(outbound if outbound is not None else HttpxWebhook()),
            send_max_attempts=send_max_attempts,
            sleep=sleep,
            supports_dedup=supports_dedup,
        )
