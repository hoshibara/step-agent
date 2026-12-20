"""执行器注册表工厂（REQ-EXE-002/003；Tech-Design §2.5.2(4)）。

``default_registry`` 是组合根第二层注入点：channel 实例注入 IO 执行器
（JUDGE(human)/IO_WAIT/IO_EGRESS 经 io_port.Channel 协议出站——executors
不 import channel 实现包，依赖倒置 §2.7）；资产表（schema/模板/prompt
内容）、脚本根目录、HTTP 客户端与模型客户端注入内容类执行器。engine
不持有 channel 引用，channel 实例的生命周期归组合根/宿主管理。

绑定表按节点类型一一装配（八类型全覆盖）：
- IO 执行器（IO_INGRESS/IO_EGRESS/IO_WAIT/SCRIPT）为无状态单例；
- JUDGE 按节点类型绑定门面（impl.backend 在执行器内分派 model/human
  ——引擎眼里同构，差异收敛在 impl 配置）；model_client 未注入时
  JUDGE(model) 在采样阶段即失败（infra_failure 语义——部署缺陷不静默，
  由组合根显式装配后恢复）；
- http_client 未注入时以默认 httpx.AsyncClient 兜底创建（组合根宜
  显式注入以统一连接池与超时配置）。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from stepagent import JsonValue
from stepagent.engine.protocol import ExecutorRegistry
from stepagent.executors.api_client import ApiExecutor
from stepagent.executors.io_egress import EgressExecutor
from stepagent.executors.io_ingress import IngressExecutor
from stepagent.executors.io_port import Channel
from stepagent.executors.io_wait import IoWaitExecutor
from stepagent.executors.judge import JudgeExecutor
from stepagent.executors.judge_human import JudgeHumanExecutor
from stepagent.executors.judge_model import (
    JudgeModelExecutor,
    ModelClient,
    ModelRequest,
    ModelResponse,
)
from stepagent.executors.router import RouterExecutor
from stepagent.executors.script_executor import ScriptExecutor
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


class _UnconfiguredModelClient:
    """模型客户端哨兵：组合根未注入 model_client 时 JUDGE(model) 即失败。

    采样异常被执行器按可重试失败处理——重试耗尽映射 model_error（部署
    缺陷不静默，也不以任何方式放松为"跳过执行"）。
    """

    async def complete(self, request: ModelRequest) -> ModelResponse:
        raise RuntimeError("模型客户端未装配（组合根未注入 model_client）")


def default_registry(
    channel: Channel,
    *,
    assets: ExecutorAssets | None = None,
    scripts_root: Path | None = None,
    endpoint_urls: Mapping[str, str] | None = None,
    model_client: ModelClient | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> ExecutorRegistry:
    """装配八类型执行器绑定表（M4b 最终装配点）。

    channel 必注（JUDGE(human)/IO_WAIT 派发与 IO_EGRESS 发送依赖）；
    其余注入项缺省时按各执行器契约失败（资产缺失/客户端未装配均属
    部署缺陷，不静默）。SCRIPT 的沙箱探测在执行器构造时完成（探测
    不可用即 fail-closed——沙箱约束不静默放松）。
    """
    asset_table = assets if assets is not None else ExecutorAssets()
    registry = ExecutorRegistry()
    registry.bind("IO_INGRESS", IngressExecutor())
    registry.bind("IO_EGRESS", EgressExecutor(channel, asset_table.templates))
    registry.bind("IO_WAIT", IoWaitExecutor(channel))
    registry.bind(
        "API",
        ApiExecutor(
            endpoint_urls or {},
            http_client
            if http_client is not None
            else httpx.AsyncClient(trust_env=False),  # 不读环境代理（部署确定性）
            asset_table.schemas,
        ),
    )
    registry.bind("SCRIPT", ScriptExecutor(scripts_root or Path("scripts")))
    registry.bind("TEMPLATE", TemplateExecutor(asset_table.templates))
    registry.bind(
        "JUDGE",
        JudgeExecutor(
            model=JudgeModelExecutor(
                model_client if model_client is not None else _UnconfiguredModelClient(),
                asset_table.prompts,
                asset_table.schemas,
            ),
            human=JudgeHumanExecutor(channel),
        ),
    )
    registry.bind("ROUTER", RouterExecutor())
    return registry
