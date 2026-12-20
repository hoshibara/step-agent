"""tests 全局 fixture：内容源隔离（validator 模块级单例的测试卫生）。"""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from stepagent.validator.content import clear_content_source


@pytest.fixture(autouse=True)
def _isolated_content_source() -> Iterator[None]:
    """每个测试前后清空内容源——内容级校验默认按"内容不可得"保守处理。"""
    clear_content_source()
    yield
    clear_content_source()
