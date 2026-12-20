"""规则 7：ROUTER default_to 与表达式字段（REQ-VAL-013；设计 §12 规则 7）。

ROUTER 必有 default_to（结构装载已查，防御性复检使规则独立可测）；
branches[].when 表达式经 dsl 表达式语言静态校验（parse + check）——
引用字段 ⊆ reads（前缀匹配）、optional 子路径必须经 exists 守卫
（REQ-EXE-082 同源判据）；表达式在加载期静态校验，运行期不存在分支
失败（设计 §6.9）。错误归属规则 7 通道。
"""

from __future__ import annotations

from stepagent.dsl.errors import ValidationError as DslError
from stepagent.dsl.expr.check import check_expr
from stepagent.dsl.expr.parse import parse_expr
from stepagent.dsl.flow import Flow
from stepagent.validator.api import ValidationError, register_rule
from stepagent.validator.content import build_schema_set


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 7 检查：default_to 缺失与表达式静态校验失败。"""
    errors: list[ValidationError] = []
    if not any(node.type == "ROUTER" for node in flow.nodes):
        return ()
    schema_set = build_schema_set(flow)
    for node in flow.nodes:
        if node.type != "ROUTER":
            continue
        if node.default_to is None:
            errors.append(
                ValidationError(
                    rule=7,
                    message="ROUTER 必有 default_to（默认分支必填）",
                    node_id=node.id,
                )
            )
        for branch in node.branches:
            try:
                ast = parse_expr(branch.when)
            except DslError as exc:
                errors.append(
                    ValidationError(
                        rule=7,
                        message=f"分支表达式语法错误: {exc.message}（when: {branch.when!r}）",
                        node_id=node.id,
                    )
                )
                continue
            for err in check_expr(ast, node.reads, schema_set):
                errors.append(
                    ValidationError(
                        rule=7,
                        message=f"分支表达式校验失败: {err.message}（when: {branch.when!r}）",
                        node_id=node.id,
                    )
                )
    return tuple(errors)


register_rule(check)
