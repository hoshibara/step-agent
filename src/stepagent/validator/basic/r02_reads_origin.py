"""规则 2：reads 字段上游来源（REQ-VAL-003；设计 §12 规则 2）。

每个 reads 字段有上游 writes 来源——"上游来源" = 某节点 writes 路径与
reads 路径相同或为其祖先（前缀匹配，设计 §3.1 字段路径规范）。豁免：
IO_INGRESS（reads 恒空，非空由规则 4 报）；error 上下文（随激活记录
交付、不来自黑板写入，合法性由规则 13 管）。写者排除自身——自读自写
构成数据自环，不是"上游"。
"""

from __future__ import annotations

from stepagent.dsl.flow import Flow
from stepagent.dsl.path import is_ancestor
from stepagent.validator.api import ValidationError, register_rule


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 2 检查：悬空 reads（无上游写入来源）。"""
    errors: list[ValidationError] = []
    for node in flow.nodes:
        if node.type == "IO_INGRESS":
            continue
        for read in node.reads:
            if is_ancestor("error", read):
                continue
            has_origin = any(
                is_ancestor(written, read)
                for writer in flow.nodes
                if writer.id != node.id
                for written in writer.writes
            )
            if not has_origin:
                errors.append(
                    ValidationError(
                        rule=2,
                        message=f"reads 字段 {read!r} 无上游 writes 来源",
                        node_id=node.id,
                    )
                )
    return tuple(errors)


register_rule(check)
