"""校验内容源与 SchemaSet 组装（规则 7/8/9/14 的内容级基座）。

validator 的内容级校验（optional 守卫判定、模板/prompt 变量提取）需要
impl 引用的具体内容；dsl 不持有注册表（refs.py 契约——索引由宿主/
validator 组装）。模块级单例 + set/clear：宿主装载流程时注册一次，
引擎启动强制校验时不感知内容源。内容不可得时消费方按保守方向处理
（判不出即拒绝，规范 §5.2）。约定：装载期单线程注册（宿主启动装配
阶段完成 set，校验阶段只读），不加锁。

SchemaSet 组装（挂载语义，设计规则 9）：键为黑板挂载路径，值为该路径
挂载 schema 集的并集——JUDGE(model) output_schema / JUDGE(human)
decision_schema / IO_WAIT reply_schema 按 writes 挂载（单路径直接挂、
多路径顶层字段名一一对应拆解，对应性校验归规则 9）；API
response_mapping / IO_INGRESS mapping 按映射目标路径挂载。
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from stepagent import JsonValue
from stepagent.dsl.errors import ValidationError as DslError
from stepagent.dsl.flow import (
    ApiImpl,
    Flow,
    IngressImpl,
    JudgeHumanImpl,
    JudgeModelImpl,
    WaitImpl,
)
from stepagent.dsl.path import parse_path
from stepagent.dsl.refs import parse_ref


@dataclass(frozen=True)
class ContentSource:
    """内容源：schema/模板/prompt 引用名 → 具体内容（宿主组装）。"""

    schemas: Mapping[str, JsonValue]
    templates: Mapping[str, str]
    prompts: Mapping[str, str]


EMPTY_SOURCE: ContentSource = ContentSource({}, {}, {})

_source: ContentSource = EMPTY_SOURCE


def set_content_source(source: ContentSource) -> None:
    """注册内容源（模块级单例；测试与宿主用，配对调用 clear）。"""
    global _source
    _source = source


def clear_content_source() -> None:
    """恢复空内容源（内容不可得 → 消费方保守拒绝）。"""
    global _source
    _source = EMPTY_SOURCE


def content_source() -> ContentSource:
    """当前内容源。"""
    return _source


def load_content_source(
    schemas_dir: Path, templates_dir: Path, prompts_dir: Path
) -> ContentSource:
    """从目录装载：schemas/<name>.json → schemas[name]；templates/ 下
    文件名（含扩展名，与 template://xxx.md 引用名一致）→ 文本；
    prompts/ 下文件名去扩展名（与 prompt://xxx 引用名一致）→ 文本。
    目录不存在视为空。"""
    schemas: dict[str, JsonValue] = {}
    if schemas_dir.is_dir():
        for path in sorted(schemas_dir.glob("*.json")):
            schemas[path.stem] = json.loads(path.read_text(encoding="utf-8"))
    templates: dict[str, str] = {}
    if templates_dir.is_dir():
        for path in sorted(templates_dir.iterdir()):
            if path.is_file():
                templates[path.name] = path.read_text(encoding="utf-8")
    prompts: dict[str, str] = {}
    if prompts_dir.is_dir():
        for path in sorted(prompts_dir.iterdir()):
            if path.is_file():
                prompts[path.stem] = path.read_text(encoding="utf-8")
    return ContentSource(schemas, templates, prompts)


def ref_name(uri: str) -> str:
    try:
        return parse_ref(uri).name
    except DslError:
        return uri


def _navigate(schema: JsonValue, segments: tuple[str, ...]) -> JsonValue | None:
    """沿 properties 下钻导航；路径不可解析（非 object/无字段）返回 None。"""
    current: JsonValue = schema
    for seg in segments:
        if not isinstance(current, dict):
            return None
        props = current.get("properties")
        if not isinstance(props, dict) or seg not in props:
            return None
        current = props[seg]
    return current


def _mount(
    acc: dict[str, list[JsonValue]],
    mounted: dict[str, set[str]],
    node_id: str,
    writes: tuple[str, ...],
    schema: JsonValue,
) -> None:
    """按挂载语义把 schema 内容挂到 writes 路径（单路径直接挂、多路径
    顶层字段名与 writes 路径一一对应拆解；拆解不出则跳过——保守）。"""
    if not writes:
        return
    if len(writes) == 1:
        acc.setdefault(writes[0], []).append(schema)
        mounted.setdefault(node_id, set()).add(writes[0])
        return
    if not isinstance(schema, dict):
        return
    props = schema.get("properties")
    if not isinstance(props, dict):
        return
    for path in writes:
        if path in props:
            acc.setdefault(path, []).append(props[path])
            mounted.setdefault(node_id, set()).add(path)


_TOP_LEVEL: JsonValue = {}


def build_schema_set(flow: Flow) -> dict[str, tuple[JsonValue, ...]]:
    """组装 SchemaSet：挂载路径 → 该路径全部来源 schema 的并集。

    供 check_expr 的 optional 保守判定与模板变量守卫检查消费。两层：
    ①内容挂载——JUDGE(model) output_schema / JUDGE(human)
    decision_schema / IO_WAIT reply_schema 按 writes 挂载（单路径直接
    挂、多路径顶层拆解）、API response_mapping / IO_INGRESS mapping 按
    映射目标挂载（内容不可得不挂）；②顶层承诺兜底——**按节点**判定，
    该节点未向其某 writes 路径挂载内容时补空 schema 进并集（顶层必写
    由 writes 声明承诺、子结构未知——保守要求下游守卫；互斥多写者
    场景全部来源进并集，任一来源形态未知即该路径 optional，设计
    §6.9"全部来源 schema 并集"保守判定）。判不出即拒绝（规范 §5.2）。
    """
    source = content_source()
    acc: dict[str, list[JsonValue]] = {}
    mounted: dict[str, set[str]] = {}
    for node in flow.nodes:
        impl = node.impl
        if isinstance(impl, JudgeModelImpl):
            content = source.schemas.get(ref_name(impl.output_schema))
            if content is not None:
                _mount(acc, mounted, node.id, node.writes, content)
        elif isinstance(impl, JudgeHumanImpl):
            content = source.schemas.get(ref_name(impl.decision_schema))
            if content is not None:
                _mount(acc, mounted, node.id, node.writes, content)
        elif isinstance(impl, WaitImpl):
            content = source.schemas.get(ref_name(impl.reply_schema))
            if content is not None:
                _mount(acc, mounted, node.id, node.writes, content)
        elif isinstance(impl, ApiImpl):
            resp = source.schemas.get(ref_name(impl.response_schema))
            if resp is not None:
                for resp_field, board_path in impl.response_mapping.items():
                    try:
                        segments = parse_path(resp_field)
                        parse_path(board_path)
                    except ValueError:
                        continue
                    sub = _navigate(resp, segments)
                    if sub is not None:
                        acc.setdefault(board_path, []).append(sub)
                        mounted.setdefault(node.id, set()).add(board_path)
        elif isinstance(impl, IngressImpl):
            input_schema = source.schemas.get(ref_name(impl.input_schema))
            if input_schema is not None:
                for msg_field, board_path in impl.mapping.items():
                    try:
                        segments = parse_path(msg_field)
                        parse_path(board_path)
                    except ValueError:
                        continue
                    sub = _navigate(input_schema, segments)
                    if sub is not None:
                        acc.setdefault(board_path, []).append(sub)
                        mounted.setdefault(node.id, set()).add(board_path)
    for node in flow.nodes:
        node_mounted = mounted.get(node.id, set())
        for written in node.writes:
            if written not in node_mounted:
                acc.setdefault(written, []).append(_TOP_LEVEL)
    return {path: tuple(contents) for path, contents in acc.items()}
