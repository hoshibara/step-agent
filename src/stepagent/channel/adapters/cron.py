"""cron 构造器——按声明构造触发事件体（M4c 任务 11.3；REQ-EXE-012；设计 §6.2）。

cron 端点（``cron://daily``）无外部事件源：事件体由本构造器按声明生成，
同样经 ``channel.ingress`` 全通径（input_schema 校验 + dedup_key 去重）——
不合规事件体流程不启动（收不到 = 流程不启动，不存在执行失败）。声明可
携带 sequence_field（每次触发注入自增序号）供 dedup_key 取值区分触发；
不带序号时同一事件体的重放按渠道去重拒收（duplicate_event）。

调度节拍（cron 表达式解析/定时）由宿主编排：本构造器只负责"按声明
构造事件体"这一事件源职责，fire() 由宿主或测试按节拍调用。

自增序号为进程内状态（不持久化）：宿主重启后归零——配合渠道去重键
使用时，重启后早期触发可能与重启前的键重合而被拒收；跨重启场景宿主
应改用声明式唯一键（如事件体自带时间戳字段），或将 sequence_field
置空并自行维护持久化序号。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Protocol

from stepagent import JsonValue
from stepagent.executors.io_port import IngressOutcome, RawEvent


class IngressPort(Protocol):
    """cron 构造器消费的 ingress 通径面（结构协议——DefaultChannel 满足）。"""

    async def ingress(self, raw: RawEvent) -> IngressOutcome: ...


@dataclass(frozen=True)
class CronDeclaration:
    """cron 事件体声明（endpoint 为注册路由键；payload 为事件体模板）。"""

    endpoint: str
    payload: Mapping[str, JsonValue] = field(default_factory=dict)
    sequence_field: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "payload", MappingProxyType(dict(self.payload)))


class CronSource:
    """cron 触发构造器：fire() 按声明生成事件体并走 ingress 全通径。"""

    def __init__(self, channel: IngressPort, declaration: CronDeclaration) -> None:
        self._channel = channel
        self._declaration = declaration
        self._seq = 0

    async def fire(self) -> IngressOutcome:
        """构造本次触发的事件体（声明模板 + 可选自增序号）并提交 ingress。"""
        self._seq += 1
        payload: dict[str, JsonValue] = dict(self._declaration.payload)
        if self._declaration.sequence_field is not None:
            payload[self._declaration.sequence_field] = self._seq
        return await self._channel.ingress(RawEvent(self._declaration.endpoint, payload))

    @property
    def fired(self) -> int:
        """累计触发次数（观测）。"""
        return self._seq
