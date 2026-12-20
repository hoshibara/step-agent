"""channel 交互适配层（M4c；对外导入面——Tech-Design §2.5.2(5)）。"""

from stepagent.channel.api import (
    DefaultChannel,
    IngressRoute,
    SendTransport,
    SubmissionOutcome,
    SubmittingEngine,
    ingress_route,
)
from stepagent.channel.dedup import DedupGate
from stepagent.channel.guard import SchemaGuard

__all__ = [
    "DedupGate",
    "DefaultChannel",
    "IngressRoute",
    "SchemaGuard",
    "SendTransport",
    "SubmissionOutcome",
    "SubmittingEngine",
    "ingress_route",
]
