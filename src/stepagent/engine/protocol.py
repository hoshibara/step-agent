"""Executor 协议与执行上下文（Tech-Design §2.5.2(4)；§2.7 依赖倒置）。

协议归属消费方：定义于 engine，executors 模块实现并反向依赖 engine。
本模块承载纯协议类型（无编排逻辑），供 api 门面与调度内核共同消费
（避免 api 与 scheduler 的循环依赖）；对外导入面经 api.py 再导出，
保持 §2.5.2(3)(4) 的冻结导入路径不变。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal, Protocol, TypeAlias

from stepagent import JsonValue
from stepagent.dsl.flow import Node
from stepagent.engine.activation import FailureCode
from stepagent.engine.clock import Clock
from stepagent.persistence.records import WriteOp


@dataclass(frozen=True)
class TriggerEvent:
    """触发事件（§2.5.2(4b)）：渠道 ingress 过 Guard 后调用 start 携带。"""

    endpoint: str
    payload: Mapping[str, JsonValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "payload", MappingProxyType(dict(self.payload)))


@dataclass(frozen=True)
class ExecutionContext:
    """执行器上下文：reads 快照（只含声明字段，不可变）+ 注入时钟。

    error 上下文已按激活记录注入（reads 引用 error 的节点，设计 §8）。
    instance_id 与 generation 供挂起执行器构造确定性凭证 id（
    ``{instance_id}:{node_id}:{generation}``，与 handle_suspended 签发
    同源——channel.dispatch 派发材料携带凭证地址，渠道回复经
    ``Engine.submit`` 凭证路由；引擎维护代际并同步渠道，REQ-EXE-075）。
    """

    node: Node
    snapshot: Mapping[str, JsonValue]
    clock: Clock
    instance_id: str = ""
    generation: int = 1

    def __post_init__(self) -> None:
        object.__setattr__(self, "snapshot", MappingProxyType(dict(self.snapshot)))


@dataclass(frozen=True)
class Produced:
    """产出（待契约把守后由 engine 写黑板；执行器不直接写黑板）。"""

    writes: tuple[WriteOp, ...] = ()


@dataclass(frozen=True)
class Routed:
    """选边结果（目标节点 id）。"""

    to: str


@dataclass(frozen=True)
class Suspended:
    """挂起请求（request 为派发材料；engine 签发凭证并等待外部回复）。"""

    request: Mapping[str, JsonValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request", MappingProxyType(dict(self.request)))


@dataclass(frozen=True)
class Failed:
    """失败（走 on_failure 通道；code 枚举见 §2.5.2(4)）。"""

    code: FailureCode
    message: str = ""


ExecutorOutcome: TypeAlias = Produced | Routed | Suspended | Failed


class Executor(Protocol):
    """八种执行器的统一协议：快照进、四种结果出（REQ-EXE-001/002/003）。"""

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome: ...


class ExecutorRegistry:
    """节点类型 → 执行器绑定表（组合根第二层注入的载体）。"""

    def __init__(self, bindings: Mapping[str, Executor] | None = None) -> None:
        self._bindings: dict[str, Executor] = dict(bindings or {})

    def bind(self, node_type: str, executor: Executor) -> None:
        self._bindings[node_type] = executor

    def get(self, node_type: str) -> Executor | None:
        return self._bindings.get(node_type)


RejectReason = Literal[
    "credential_invalid", "generation_stale", "instance_terminated", "schema_mismatch"
]


@dataclass(frozen=True)
class Accepted:
    """回填被接受（已按挂载语义写黑板）。"""


@dataclass(frozen=True)
class Rejected:
    """回填拒收。渠道 Guard 拦截为主防线（不合规提交不触碰引擎）；
    schema_mismatch 为引擎侧兜底——回填顶层键与 writes 挂载不对应时
    拒收本次提交（凭证保持有效可修正重提，节点状态不动），闭合
    "报成功实际失败"缝隙（设计 §6.8：引擎只接受过 schema 的合规回填）。"""

    reason: RejectReason


SubmitOutcome: TypeAlias = Accepted | Rejected
