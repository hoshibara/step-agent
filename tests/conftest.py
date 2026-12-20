"""tests 全局 fixture：测试纪律与内容源隔离。

- 禁随机（REQ-DFX-004；Tech-Design §2.9 确定性约定 2）：monkeypatch 毒化
  random——确定性由注入时钟（FixedClock）与脚本化执行器保证。
- 内容源隔离（validator 内容级校验的测试卫生）：每个测试前后清空。
"""

from __future__ import annotations

from collections.abc import Callable, Iterator

import pytest

from stepagent.validator.content import clear_content_source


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


@pytest.fixture(autouse=True)
def _isolated_content_source() -> Iterator[None]:
    """每个测试前后清空内容源——内容级校验默认按"内容不可得"保守处理。"""
    clear_content_source()
    yield
    clear_content_source()
