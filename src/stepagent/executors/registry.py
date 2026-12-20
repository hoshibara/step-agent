"""执行器注册表工厂（REQ-EXE-002/003；Tech-Design §2.5.2(4)）。

``default_registry`` 是组合根第二层注入点：channel 实例注入 IO 执行器
（JUDGE(human)/IO_WAIT/IO_EGRESS 经 io_port.Channel 协议出站——executors
不 import channel 实现包，依赖倒置 §2.7）；资产表（schema/模板/prompt
内容）与脚本根目录注入内容类执行器。engine 不持有 channel 引用，channel
实例的生命周期归组合根/宿主管理。

绑定表按节点类型装配（八类型一一对应）；JUDGE 类型按 impl.backend 在
执行器内分派（model/human 在引擎眼里同构——差异收敛在 impl 配置）。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from stepagent import JsonValue
from stepagent.engine.protocol import ExecutorRegistry
from stepagent.executors.io_port import Channel
from stepagent.executors.template import TemplateExecutor


@dataclass(frozen=True)
class ExecutorAssets:
    """内容资产表（组合根注入；引用名 → 具体内容）。

    键为 dsl 引用名（refs.parse_ref 的 name 段）：``schema://verdict`` →
    ``"verdict"``、``template://ticket.md`` → ``"ticket.md"``、
    ``prompt://judge-root-cause`` → ``"judge-root-cause"``。内容不可得时
    消费执行器按各自契约失败（资产缺失属部署错误，不静默）。
    """

    schemas: Mapping[str, JsonValue] = field(default_factory=dict)
    templates: Mapping[str, str] = field(default_factory=dict)
    prompts: Mapping[str, str] = field(default_factory=dict)


def default_registry(
    channel: Channel,
    *,
    assets: ExecutorAssets | None = None,
    scripts_root: Path | None = None,
    endpoint_urls: Mapping[str, str] | None = None,
    model_client: object | None = None,
) -> ExecutorRegistry:
    """装配八类型执行器绑定表（M4b 交付过程中的增量装配点）。

    channel 为必注入项（JUDGE(human)/IO_WAIT/IO_EGRESS 派发与发送依赖）；
    scripts_root/endpoint_urls/model_client 由对应执行器的绑定 commit
    逐步接线——未绑定的类型在 engine dispatch 侧统一映射 infra_failure。
    """
    asset_table = assets if assets is not None else ExecutorAssets()
    del channel, scripts_root, endpoint_urls, model_client
    registry = ExecutorRegistry()
    registry.bind("TEMPLATE", TemplateExecutor(asset_table.templates))
    return registry
