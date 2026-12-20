"""全局测试纪律（REQ-DFX-004；Tech-Design §2.9 确定性约定 2）。

全部测试禁随机：monkeypatch 毒化 random——确定性由注入时钟
（FixedClock）与脚本化执行器保证，与脚本纯度约束同构。
"""

from __future__ import annotations

from collections.abc import Callable

import pytest


def _poison(*_args: object, **_kwargs: object) -> object:
    raise AssertionError("测试禁随机（REQ-DFX-004）")


@pytest.fixture(autouse=True)
def _no_random(monkeypatch: pytest.MonkeyPatch) -> None:
    poison: Callable[..., object] = _poison
    monkeypatch.setattr("random.random", poison)
    monkeypatch.setattr("random.randint", poison)
    monkeypatch.setattr("random.choice", poison)
    monkeypatch.setattr("random.shuffle", poison)
    monkeypatch.setattr("random.sample", poison)
    monkeypatch.setattr("random.uniform", poison)
    monkeypatch.setattr("random.randrange", poison)
    monkeypatch.setattr("random.randbytes", poison)
