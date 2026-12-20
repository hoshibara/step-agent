"""规则 9：挂载语义（REQ-VAL-015；设计 §12 规则 9）。

JUDGE(human) decision_schema、IO_WAIT reply_schema、JUDGE(model)
output_schema 均为挂载式——schema 描述对应 writes 路径下的内容结构：
单 writes 路径时 schema 直接描述该路径内容（任意类型合法）；多 writes
路径时 schema 顶层字段名与 writes 路径一一对应挂载（双向——缺挂载点
或多余字段均拒）。挂起 schema 无 writes 挂载点、schema 内容不可得均
拒绝（无法静态校验即拒绝，保守方向，规范 §5.2）。提交数据的逐字段
校验属 channel Guard（运行期，M4c——不在本规则范围）。
"""

from __future__ import annotations

from stepagent.dsl.flow import Flow, JudgeHumanImpl, JudgeModelImpl, Node, WaitImpl
from stepagent.validator.api import ValidationError, register_rule
from stepagent.validator.content import content_source, ref_name


def _mount_schema_uri(node: Node) -> str | None:
    """挂载式 schema 的 impl 引用（仅三类节点有挂载语义）。"""
    impl = node.impl
    if isinstance(impl, JudgeModelImpl):
        return impl.output_schema
    if isinstance(impl, JudgeHumanImpl):
        return impl.decision_schema
    if isinstance(impl, WaitImpl):
        return impl.reply_schema
    return None


def check(flow: Flow) -> tuple[ValidationError, ...]:
    """规则 9 检查：挂载点存在、内容可得、多路径一一对应。"""
    errors: list[ValidationError] = []
    source = content_source()
    for node in flow.nodes:
        schema_uri = _mount_schema_uri(node)
        if schema_uri is None:
            continue
        if not node.writes:
            errors.append(
                ValidationError(
                    rule=9,
                    message=(
                        f"挂载 schema {schema_uri!r} 无 writes 挂载点"
                        "（声明 writes 后 schema 才有描述对象）"
                    ),
                    node_id=node.id,
                )
            )
            continue
        content = source.schemas.get(ref_name(schema_uri))
        if content is None:
            errors.append(
                ValidationError(
                    rule=9,
                    message=f"挂载 schema 内容不可得: {schema_uri!r}（无法校验顶层字段对应）",
                    node_id=node.id,
                )
            )
            continue
        if len(node.writes) == 1:
            continue
        if not isinstance(content, dict):
            errors.append(
                ValidationError(
                    rule=9,
                    message=(
                        f"多 writes 路径要求挂载 schema 为 object（顶层字段名与 writes"
                        f" 路径一一对应），得到 {type(content).__name__}"
                    ),
                    node_id=node.id,
                )
            )
            continue
        props = content.get("properties")
        if not isinstance(props, dict) or not props:
            errors.append(
                ValidationError(
                    rule=9,
                    message="多 writes 路径要求挂载 schema 顶层 properties 非空（一一对应挂载）",
                    node_id=node.id,
                )
            )
            continue
        writes_set = set(node.writes)
        props_set = set(props.keys())
        missing = sorted(writes_set - props_set)
        extra = sorted(props_set - writes_set)
        if missing or extra:
            detail = []
            if missing:
                detail.append(f"writes 路径缺挂载字段 {missing}")
            if extra:
                detail.append(f"schema 顶层字段无对应 writes 路径 {extra}")
            errors.append(
                ValidationError(
                    rule=9,
                    message=f"挂载 schema 顶层字段与 writes 路径未一一对应: {'；'.join(detail)}",
                    node_id=node.id,
                )
            )
    return tuple(errors)


register_rule(check)
