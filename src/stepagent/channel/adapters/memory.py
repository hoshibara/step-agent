"""memory 适配器——测试用内存渠道（M4c 任务 11.3；REQ-EXE-012）。

DefaultChannel 基座已承载通径编排与收发记录（ingress_events/
dispatched_tasks/sent_messages 可断言）——M2 场景集 fake 端口的正式化
承接；本适配器补脚本化投递序列（send 失败注入，重试/耗尽可测）与
渠道去重能力声明（SendResult 三态可测）。无外部副作用，测试不联网。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence

from stepagent.channel.api import DefaultChannel, IngressRoute, SubmittingEngine
from stepagent.channel.dedup import DedupGate
from stepagent.executors.io_port import Guard, OutboundMessage


class _ScriptedDelivery:
    """脚本化投递通道：结果按序消费，耗尽后默认成功。"""

    def __init__(self, results: Sequence[bool]) -> None:
        self._results = list(results)
        self._index = 0

    async def deliver(self, message: OutboundMessage) -> bool:
        if self._index < len(self._results):
            result = self._results[self._index]
            self._index += 1
            return result
        return True


class MemoryChannel(DefaultChannel):
    """测试用内存渠道：收发记录可断言（基座承载）+ 脚本化投递。"""

    def __init__(
        self,
        engine: SubmittingEngine,
        guard: Guard,
        gate: DedupGate,
        *,
        routes: Mapping[str, IngressRoute] | None = None,
        deliveries: Sequence[bool] = (),
        supports_dedup: bool = True,
        send_max_attempts: int = 3,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__(
            engine,
            guard,
            gate,
            routes=routes,
            transport=_ScriptedDelivery(deliveries),
            send_max_attempts=send_max_attempts,
            sleep=sleep,
            supports_dedup=supports_dedup,
        )
