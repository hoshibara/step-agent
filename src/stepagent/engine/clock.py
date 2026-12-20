"""时钟注入（REQ-DFX-004；Tech-Design §2.9 确定性约定 1）。

全部时间取值经注入时钟：测试用 FixedClock（时间由测试编排），
生产用 SystemClock——与脚本纯度约束同构。时间戳单位为毫秒
（Timestamp = int，Unix 纪元起算）。
"""

from __future__ import annotations

import time
from typing import Protocol

from stepagent.persistence.records import Timestamp


class Clock(Protocol):
    """时间注入协议：引擎内一切时间取值的唯一来源。"""

    def now(self) -> Timestamp: ...


class FixedClock:
    """测试时钟：advance 推进毫秒，编排由测试控制。"""

    def __init__(self, start: Timestamp = 0) -> None:
        self._now = start

    def now(self) -> Timestamp:
        return self._now

    def advance(self, milliseconds: Timestamp) -> None:
        self._now += milliseconds


class SystemClock:
    """生产时钟：Unix 纪元毫秒。"""

    def now(self) -> Timestamp:
        return time.time_ns() // 1_000_000
