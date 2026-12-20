"""激活记录与凭证状态（Tech-Design §2.4.3(d)(f)）。

激活集是事件驱动的：控制跳转把目标加入激活集，写入事件使数据流下游
加入激活集——激活不预传播（写入事件发生前不存在已激活的等待者）。
激活记录携带来源标记（数据/控制）、error 上下文与凭证代际；跳转隔离
的撤销按字段依赖精确判定（§2.4.3(e)），来源标记使控制激活（许可）
与数据激活（等待）可区分。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from stepagent.persistence.records import CredentialRecord, Timestamp

FailureCode = Literal["timeout", "infra_failure", "schema_mismatch", "model_error"]

ActivationKind = Literal["data", "control"]


@dataclass(frozen=True)
class ErrorContext:
    """跳转上下文（设计 §8）：随激活记录交付、执行时注入、不进黑板。"""

    failed_node_id: str
    code: FailureCode
    message: str
    occurred_at: Timestamp


@dataclass(frozen=True)
class ActivationRecord:
    """激活记录：来源标记 + error 上下文 + 凭证代际（§2.4.3(d)）。

    writer 为数据激活的触发写者（来源留痕）；隔离撤销按字段依赖执行
    （跳转源写入区域覆盖本记录节点的未满足 reads 字段即撤销）。
    generation 为下一次挂起凭证代际（同 key 刷新 +1，§2.4.3(f)）。
    """

    kind: ActivationKind
    writer: str | None = None
    error: ErrorContext | None = None
    generation: int = 1


@dataclass(frozen=True)
class CredentialState:
    """凭证运行时状态（内存裁决依据；持久化由日志与凭证表承载）。"""

    record: CredentialRecord
    status: Literal["issued", "invalidated"] = "issued"
    reason: str | None = None


@dataclass(frozen=True)
class DroppedActivation:
    """静默失效的跳转激活告警（至多一次执行；携带被丢弃的 error 上下文）。"""

    node_id: str
    error: ErrorContext | None
