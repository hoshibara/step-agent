"""规则 6：写入类 API 幂等键必填（REQ-VAL-012；设计 §12 规则 6）。

method 为 POST/PUT/DELETE 的 API 必有 idempotency_key——写入类动作
的幂等承诺以 key 为佐证（设计 §8：声明 idempotent=true 的 key 即为
佐证）；查询类（GET）天然幂等不要求。
"""

from __future__ import annotations

from stepagent.dsl.flow import ApiImpl, Flow
from stepagent.validator.api import ValidationError, register_rule

_WRITE_METHODS: frozenset[str] = frozenset({"POST", "PUT", "DELETE"})


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 6 检查：写入类 API 缺 idempotency_key 即拒。"""
    errors: list[ValidationError] = []
    for node in flow.nodes:
        impl = node.impl
        if not isinstance(impl, ApiImpl):
            continue
        if impl.method in _WRITE_METHODS and not impl.idempotency_key:
            errors.append(
                ValidationError(
                    rule=6,
                    message=f"method 为 {impl.method} 的 API 必有 idempotency_key（幂等承诺佐证）",
                    node_id=node.id,
                )
            )
    return tuple(errors)


register_rule(check)
