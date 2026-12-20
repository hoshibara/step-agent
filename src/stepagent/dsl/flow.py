"""Flow/Node 领域模型（REQ-DSL-004/007/008；设计 §3.1/§3.2/§6.1–6.9）。

全部 frozen dataclass——与"字段写入 = 事实确立、无覆盖、无版本竞态"的
领域语义同构（Tech-Design §2.6.1 不可变优先）。annotations 为开放字典
（引擎零依赖，stage 只是预置键之一）；八种 impl 变体字段表对照设计
§6.2–6.9 逐字段落地；结构层面允许多 IO_INGRESS 端点（REQ-DSL-008）。
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Generic, Literal, TypeAlias, TypeVar

from stepagent import JsonValue
from stepagent.dsl.errors import Severity

NodeType = Literal[
    "IO_INGRESS", "IO_EGRESS", "IO_WAIT", "API", "SCRIPT", "TEMPLATE", "JUDGE", "ROUTER"
]
Runtime = Literal["python", "shell", "node"]
HttpMethod = Literal["GET", "POST", "PUT", "DELETE"]

T = TypeVar("T")


@dataclass(frozen=True)
class PolicySetting(Generic[T]):
    """单项策略：值 + severity（Tech-Design §2.2.2 标量/对象双形态的解析产物）。"""

    value: T
    severity: Severity


@dataclass(frozen=True)
class Policy:
    """策略层三键（设计 §5）——severity 随值同行，消费点为 validator 硬校验与 lint。"""

    ai_nodes_max: PolicySetting[int]
    stage_lint: PolicySetting[str]
    human_sla_default: PolicySetting[int]


@dataclass(frozen=True)
class Branch:
    """ROUTER 分支项（设计 §6.9）：when 为条件表达式文本，to 为目标节点 id。"""

    when: str
    to: str


@dataclass(frozen=True)
class IngressImpl:
    """IO_INGRESS 专属字段（设计 §6.2）。"""

    channel: str
    input_schema: str
    mapping: Mapping[str, str]
    dedup_key: str | None = None


@dataclass(frozen=True)
class EgressImpl:
    """IO_EGRESS 专属字段（设计 §6.3）。"""

    channel: str
    template: str
    target: str


@dataclass(frozen=True)
class WaitImpl:
    """IO_WAIT 专属字段（设计 §6.4）——挂起类型，等待时限由 sla_seconds 承担。"""

    channel: str
    question_schema: str
    reply_schema: str
    sla_seconds: int
    on_timeout: str


@dataclass(frozen=True)
class ApiImpl:
    """API 专属字段（设计 §6.5）——idempotency_key 的条件必填归 validator 规则 6。"""

    endpoint: str
    method: HttpMethod
    response_schema: str
    response_mapping: Mapping[str, str]
    params: Mapping[str, str] = field(default_factory=dict)
    idempotency_key: str | None = None


@dataclass(frozen=True)
class ScriptImpl:
    """SCRIPT 专属字段（设计 §6.6）——纯档：沙箱禁网络禁文件系统。"""

    runtime: Runtime
    entry: str
    args: Mapping[str, str] = field(default_factory=dict)
    env_whitelist: tuple[str, ...] = ()


@dataclass(frozen=True)
class TemplateImpl:
    """TEMPLATE 专属字段（设计 §6.7）——strict 缺省 true 由 loader 填充。"""

    template: str
    engine: str
    strict: bool | None = None


@dataclass(frozen=True)
class JudgeModelImpl:
    """JUDGE(backend=model) 专属字段（设计 §6.8）——非确定性转换，输出过 output_schema。"""

    backend: Literal["model"]
    prompt: str
    model: str
    output_schema: str
    temperature: int | float | None = None
    max_tokens: int | None = None


@dataclass(frozen=True)
class JudgeHumanImpl:
    """JUDGE(backend=human) 专属字段（设计 §6.8）——挂起类型，等待时限由 sla_seconds 承担。"""

    backend: Literal["human"]
    assignee: str
    task_schema: str
    decision_schema: str
    on_timeout: str
    sla_seconds: int | None = None


Impl: TypeAlias = (
    IngressImpl
    | EgressImpl
    | WaitImpl
    | ApiImpl
    | ScriptImpl
    | TemplateImpl
    | JudgeModelImpl
    | JudgeHumanImpl
)


@dataclass(frozen=True)
class Node:
    """NodeBase 全字段（设计 §6.1）+ ROUTER 顶层控制字段（设计 §6.9）。

    impl 条件必填：非 ROUTER 类型必有（loader 校验），ROUTER 恒 None。
    annotations 开放字典（REQ-DSL-007）：引擎零依赖，未知标注透传。
    """

    id: str
    type: NodeType
    title: str
    stage: str | None = None
    reads: tuple[str, ...] = ()
    writes: tuple[str, ...] = ()
    impl: Impl | None = None
    timeout: int | None = None
    retry: int | None = None
    idempotent: bool | None = None
    on_failure: str | None = None
    branches: tuple[Branch, ...] = ()
    default_to: str | None = None
    annotations: Mapping[str, JsonValue] = field(default_factory=dict)


@dataclass(frozen=True)
class Flow:
    """Flow = (nodes[], meta?)（设计 §3.1）——不可变流程定义。

    meta 为开放字典（未识别键透传不校验，为配方层预留）；policy 为
    meta.policy 解析合并后的产物；canonical_json 为规范化 JSON 文本
    （sort_keys + 紧凑分隔符），version() 基于它做内容寻址。
    """

    nodes: tuple[Node, ...]
    policy: Policy
    meta: Mapping[str, JsonValue] = field(default_factory=dict)
    canonical_json: str = ""

    def version(self) -> str:
        """内容寻址版本（Tech-Design §2.2.1）：sha256(canonical_json)。"""
        return hashlib.sha256(self.canonical_json.encode("utf-8")).hexdigest()
