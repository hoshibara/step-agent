"""channel 交互适配层（M4c；对外导入面——Tech-Design §2.5.2(5)）。"""

from stepagent.channel.adapters.cron import CronDeclaration, CronSource
from stepagent.channel.adapters.memory import MemoryChannel
from stepagent.channel.adapters.webhook import HttpxWebhook, WebhookChannel, WebhookOutbound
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
    "CronDeclaration",
    "CronSource",
    "DedupGate",
    "DefaultChannel",
    "HttpxWebhook",
    "IngressRoute",
    "MemoryChannel",
    "SchemaGuard",
    "SendTransport",
    "SubmissionOutcome",
    "SubmittingEngine",
    "WebhookChannel",
    "WebhookOutbound",
    "ingress_route",
]
