"""包级冒烟测试：骨架阶段验证包可导入（任务 1.3，REQ-COL-022）。"""

import stepagent
from stepagent import canvas, channel, dsl, engine, executors, persistence, validator


def test_package_importable() -> None:
    """全部七模块可导入——目录骨架完整性。"""
    assert stepagent is not None
    for module in (dsl, validator, engine, executors, channel, persistence, canvas):
        assert module is not None
