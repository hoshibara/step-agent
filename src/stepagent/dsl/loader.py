"""Flow 装载器（REQ-DSL-001/101–105；设计规则 11/13/14；Tech-Design §2.5.2(1)）。

``load(flow_json) -> LoadResult``——JSON 解析 → 顶层结构校验 → 节点模型化 →
impl 必填字段校验（设计 §6 字段表逐字段）→ error 保留路径检查（writes
命中 ``error`` 或其子路径即拒，规则 13）→ 挂起类型（JUDGE(human)/IO_WAIT）
与 IO_INGRESS 声明 NodeBase.timeout 即拒（规则 11，REQ-DSL-105）→ 策略
合并。不抛异常——一切错误进 ``errors[]``，每条含节点 id（REQ-DFX-011）；
errors 非空时 flow=None。多 IO_INGRESS 端点结构层允许（REQ-DSL-008）；
annotations 开放字典透传（REQ-DSL-007）。
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import cast

from stepagent import JsonValue
from stepagent.dsl.errors import ValidationError
from stepagent.dsl.flow import (
    ApiImpl,
    Branch,
    EgressImpl,
    Flow,
    HttpMethod,
    Impl,
    IngressImpl,
    JudgeHumanImpl,
    JudgeModelImpl,
    Node,
    NodeType,
    Runtime,
    ScriptImpl,
    TemplateImpl,
    WaitImpl,
)
from stepagent.dsl.path import is_ancestor, parse_path
from stepagent.dsl.policy import parse_policy
from stepagent.dsl.refs import parse_ref_as

_NODE_TYPES: frozenset[str] = frozenset(
    {"IO_INGRESS", "IO_EGRESS", "IO_WAIT", "API", "SCRIPT", "TEMPLATE", "JUDGE", "ROUTER"}
)
_STAGES: frozenset[str] = frozenset({"INGRESS", "PRE", "JUDGE", "POST", "EGRESS"})
_HTTP_METHODS: frozenset[str] = frozenset({"GET", "POST", "PUT", "DELETE"})
_RUNTIMES: frozenset[str] = frozenset({"python", "shell", "node"})
_ENGINES: frozenset[str] = frozenset({"mustache"})
# 节点 id 命名（设计 §6.1：snake_case）——小写字母开头，仅含小写字母/数字/下划线。
_NODE_ID_PATTERN = re.compile(r"[a-z][a-z0-9_]*")
_KNOWN_NODE_KEYS: frozenset[str] = frozenset(
    {
        "id",
        "type",
        "title",
        "stage",
        "reads",
        "writes",
        "impl",
        "timeout",
        "retry",
        "idempotent",
        "on_failure",
        "branches",
        "default_to",
        "annotations",
    }
)
_INGRESS_SCHEMES = ("channel", "event", "cron")
_CHANNEL_SCHEMES = ("channel",)
_SCHEMA_SCHEMES = ("schema",)


@dataclass(frozen=True)
class LoadResult:
    """装载结果：结构合法时 flow 为不可变 Flow；否则 flow=None 且 errors 非空。"""

    flow: Flow | None
    errors: tuple[ValidationError, ...]


def _err(errors: list[ValidationError], rule: int, message: str, node_id: str | None) -> None:
    errors.append(ValidationError(rule=rule, message=message, node_id=node_id))


def _parse_input(
    flow_json: str | Mapping[str, JsonValue], errors: list[ValidationError]
) -> tuple[bool, JsonValue]:
    """返回 (解析是否成功, 解析结果)；JSON null 是合法结果，不与失败混淆。"""
    if isinstance(flow_json, str):
        try:
            return True, cast(JsonValue, json.loads(flow_json))
        except json.JSONDecodeError as exc:
            _err(errors, 0, f"flow_json 非合法 JSON: {exc.msg}（位置 {exc.pos}）", None)
            return False, None
    return True, dict(flow_json)


def _canonical_json(obj: dict[str, JsonValue], errors: list[ValidationError]) -> str:
    try:
        return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    except (TypeError, ValueError) as exc:
        _err(errors, 0, f"flow_json 含不可序列化值: {exc}", None)
        return ""


def _load_paths(
    value: JsonValue | None, field: str, node_id: str, errors: list[ValidationError]
) -> tuple[str, ...]:
    if value is None:
        return ()
    if not isinstance(value, list):
        _err(errors, 0, f"{field} 必须为字符串数组", node_id)
        return ()
    paths: list[str] = []
    for item in value:
        if not isinstance(item, str):
            _err(errors, 0, f"{field} 元素必须为字符串，得到 {item!r}", node_id)
            continue
        try:
            parse_path(item)
        except ValueError as exc:
            _err(errors, 0, f"{field} 路径非法: {exc}", node_id)
            continue
        paths.append(item)
    return tuple(paths)


def _req_int(
    impl: Mapping[str, JsonValue],
    key: str,
    node_id: str,
    errors: list[ValidationError],
    minimum: int,
) -> int | None:
    value = impl.get(key)
    if value is None:
        _err(errors, 14, f"impl 缺少必填字段 {key}（整数）", node_id)
        return None
    return _load_int(value, f"impl.{key}", node_id, errors, minimum=minimum)


def _load_int(
    value: JsonValue | None,
    field: str,
    node_id: str,
    errors: list[ValidationError],
    minimum: int | None = None,
) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        _err(errors, 0, f"{field} 必须为整数，得到 {value!r}", node_id)
        return None
    if minimum is not None and value < minimum:
        _err(errors, 0, f"{field} 必须不小于 {minimum}，得到 {value}", node_id)
        return None
    return value


def _opt_str(
    value: JsonValue | None, field: str, node_id: str, errors: list[ValidationError]
) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        _err(errors, 0, f"{field} 必须为非空字符串，得到 {value!r}", node_id)
        return None
    return value


def _req_str(
    impl: Mapping[str, JsonValue], key: str, node_id: str, errors: list[ValidationError]
) -> str | None:
    value = impl.get(key)
    if not isinstance(value, str) or not value:
        _err(errors, 14, f"impl 缺少必填字段 {key}（非空字符串）", node_id)
        return None
    return value


def _req_ref(
    impl: Mapping[str, JsonValue],
    key: str,
    allowed: tuple[str, ...],
    node_id: str,
    errors: list[ValidationError],
) -> str | None:
    value = impl.get(key)
    if not isinstance(value, str) or not value:
        _err(errors, 14, f"impl 缺少必填字段 {key}（非空字符串）", node_id)
        return None
    try:
        parse_ref_as(value, allowed)
    except ValidationError as exc:
        _err(errors, 14, f"impl.{key} 引用非法: {exc.message}", node_id)
        return None
    return value


def _str_mapping(
    value: JsonValue, field: str, node_id: str, errors: list[ValidationError]
) -> dict[str, str] | None:
    if not isinstance(value, dict):
        _err(errors, 0, f"{field} 必须为对象（字符串到字符串映射）", node_id)
        return None
    mapped: dict[str, str] = {}
    for key, item in value.items():
        if not isinstance(item, str):
            _err(errors, 0, f"{field} 的值必须均为字符串，键 {key!r} 得到 {item!r}", node_id)
            return None
        mapped[key] = item
    return mapped


def _req_mapping(
    impl: Mapping[str, JsonValue], key: str, node_id: str, errors: list[ValidationError]
) -> dict[str, str] | None:
    value = impl.get(key)
    if value is None:
        _err(errors, 14, f"impl 缺少必填字段 {key}（对象）", node_id)
        return None
    return _str_mapping(value, f"impl.{key}", node_id, errors)


def _opt_mapping(
    impl: Mapping[str, JsonValue], key: str, node_id: str, errors: list[ValidationError]
) -> dict[str, str]:
    value = impl.get(key)
    if value is None:
        return {}
    mapped = _str_mapping(value, f"impl.{key}", node_id, errors)
    return mapped if mapped is not None else {}


def _req_enum(
    impl: Mapping[str, JsonValue],
    key: str,
    allowed: frozenset[str],
    node_id: str,
    errors: list[ValidationError],
) -> str | None:
    value = impl.get(key)
    if not isinstance(value, str) or value not in allowed:
        _err(
            errors,
            14,
            f"impl.{key} 必须为 {'/'.join(sorted(allowed))} 之一，得到 {value!r}",
            node_id,
        )
        return None
    return value


def _load_impl(
    node_type: NodeType, raw_impl: JsonValue, node_id: str, errors: list[ValidationError]
) -> Impl | None:
    if not isinstance(raw_impl, dict):
        _err(errors, 14, "impl 必须为对象", node_id)
        return None
    impl: Mapping[str, JsonValue] = raw_impl
    if node_type == "IO_INGRESS":
        channel = _req_ref(impl, "channel", _INGRESS_SCHEMES, node_id, errors)
        input_schema = _req_ref(impl, "input_schema", _SCHEMA_SCHEMES, node_id, errors)
        mapping = _req_mapping(impl, "mapping", node_id, errors)
        dedup_key = _opt_str(impl.get("dedup_key"), "impl.dedup_key", node_id, errors)
        if channel is None or input_schema is None or mapping is None:
            return None
        return IngressImpl(
            channel=channel, input_schema=input_schema, mapping=mapping, dedup_key=dedup_key
        )
    if node_type == "IO_EGRESS":
        channel = _req_ref(impl, "channel", _CHANNEL_SCHEMES, node_id, errors)
        template = _req_ref(impl, "template", ("template",), node_id, errors)
        target = _req_str(impl, "target", node_id, errors)
        if channel is None or template is None or target is None:
            return None
        return EgressImpl(channel=channel, template=template, target=target)
    if node_type == "IO_WAIT":
        channel = _req_ref(impl, "channel", _CHANNEL_SCHEMES, node_id, errors)
        question_schema = _req_ref(impl, "question_schema", _SCHEMA_SCHEMES, node_id, errors)
        reply_schema = _req_ref(impl, "reply_schema", _SCHEMA_SCHEMES, node_id, errors)
        sla_seconds = _req_int(impl, "sla_seconds", node_id, errors, minimum=1)
        on_timeout = _req_str(impl, "on_timeout", node_id, errors)
        if (
            channel is None
            or question_schema is None
            or reply_schema is None
            or sla_seconds is None
            or on_timeout is None
        ):
            return None
        return WaitImpl(
            channel=channel,
            question_schema=question_schema,
            reply_schema=reply_schema,
            sla_seconds=sla_seconds,
            on_timeout=on_timeout,
        )
    if node_type == "API":
        endpoint = _req_ref(impl, "endpoint", ("api",), node_id, errors)
        method_raw = _req_enum(impl, "method", _HTTP_METHODS, node_id, errors)
        response_schema = _req_ref(impl, "response_schema", _SCHEMA_SCHEMES, node_id, errors)
        response_mapping = _req_mapping(impl, "response_mapping", node_id, errors)
        params = _opt_mapping(impl, "params", node_id, errors)
        idempotency_key = _opt_str(
            impl.get("idempotency_key"), "impl.idempotency_key", node_id, errors
        )
        if (
            endpoint is None
            or method_raw is None
            or response_schema is None
            or response_mapping is None
        ):
            return None
        return ApiImpl(
            endpoint=endpoint,
            method=cast(HttpMethod, method_raw),
            response_schema=response_schema,
            response_mapping=response_mapping,
            params=params,
            idempotency_key=idempotency_key,
        )
    if node_type == "SCRIPT":
        runtime = _req_enum(impl, "runtime", _RUNTIMES, node_id, errors)
        entry = _req_ref(impl, "entry", ("file",), node_id, errors)
        args = _opt_mapping(impl, "args", node_id, errors)
        env_raw = impl.get("env_whitelist")
        env_whitelist: tuple[str, ...] = ()
        if env_raw is not None:
            if not isinstance(env_raw, list):
                _err(errors, 0, "impl.env_whitelist 必须为字符串数组", node_id)
            else:
                env_list: list[str] = []
                for item in env_raw:
                    if not isinstance(item, str):
                        _err(
                            errors,
                            0,
                            f"impl.env_whitelist 元素必须为字符串，得到 {item!r}",
                            node_id,
                        )
                        env_list = []
                        break
                    env_list.append(item)
                env_whitelist = tuple(env_list)
        if runtime is None or entry is None:
            return None
        return ScriptImpl(
            runtime=cast(Runtime, runtime), entry=entry, args=args, env_whitelist=env_whitelist
        )
    if node_type == "TEMPLATE":
        template = _req_ref(impl, "template", ("template",), node_id, errors)
        # 渲染引擎限定纯替换类 mustache 风格（设计 §6.7）；非 mustache 的
        # 模板语法（如 {%...%}）逃过模板变量静态校验，加载期即拒绝。
        engine = _req_enum(impl, "engine", _ENGINES, node_id, errors)
        strict_raw = impl.get("strict")
        strict: bool = True
        if strict_raw is not None:
            if not isinstance(strict_raw, bool):
                _err(errors, 0, f"impl.strict 必须为布尔值，得到 {strict_raw!r}", node_id)
            else:
                strict = strict_raw
        if template is None or engine is None:
            return None
        return TemplateImpl(template=template, engine=engine, strict=strict)
    if node_type == "JUDGE":
        backend = impl.get("backend")
        if backend == "model":
            prompt = _req_ref(impl, "prompt", ("prompt",), node_id, errors)
            model = _req_ref(impl, "model", ("model",), node_id, errors)
            output_schema = _req_ref(impl, "output_schema", _SCHEMA_SCHEMES, node_id, errors)
            temperature_raw = impl.get("temperature")
            temperature: int | float = 0
            if temperature_raw is not None:
                if isinstance(temperature_raw, bool) or not isinstance(
                    temperature_raw, (int, float)
                ):
                    _err(
                        errors,
                        0,
                        f"impl.temperature 必须为数值，得到 {temperature_raw!r}",
                        node_id,
                    )
                else:
                    temperature = temperature_raw
            max_tokens = _load_int(
                impl.get("max_tokens"), "impl.max_tokens", node_id, errors, minimum=1
            )
            if prompt is None or model is None or output_schema is None:
                return None
            return JudgeModelImpl(
                backend="model",
                prompt=prompt,
                model=model,
                output_schema=output_schema,
                temperature=temperature,
                max_tokens=max_tokens,
            )
        if backend == "human":
            assignee = _req_str(impl, "assignee", node_id, errors)
            task_schema = _req_ref(impl, "task_schema", _SCHEMA_SCHEMES, node_id, errors)
            decision_schema = _req_ref(impl, "decision_schema", _SCHEMA_SCHEMES, node_id, errors)
            on_timeout = _req_str(impl, "on_timeout", node_id, errors)
            sla_seconds = _load_int(
                impl.get("sla_seconds"), "impl.sla_seconds", node_id, errors, minimum=1
            )
            if (
                assignee is None
                or task_schema is None
                or decision_schema is None
                or on_timeout is None
            ):
                return None
            return JudgeHumanImpl(
                backend="human",
                assignee=assignee,
                task_schema=task_schema,
                decision_schema=decision_schema,
                on_timeout=on_timeout,
                sla_seconds=sla_seconds,
            )
        _err(errors, 14, f"impl.backend 必须为 model 或 human，得到 {backend!r}", node_id)
        return None
    _err(errors, 14, f"类型 {node_type} 不应有 impl 之外的分支", node_id)
    return None


def _load_node(
    raw: JsonValue, index: int, errors: list[ValidationError]
) -> Node | None:
    if not isinstance(raw, dict):
        _err(errors, 0, f"nodes[{index}] 必须为对象", None)
        return None
    # id 必填且 snake_case（设计 §6.1 字段表、规则 1 的存在性前提）；
    # 缺失/非法一律拒绝，不再以索引占位名改写放行。占位名仅用于错误定位。
    raw_id = raw.get("id")
    if not isinstance(raw_id, str) or not raw_id:
        _err(
            errors,
            1,
            f"节点 id 必填（非空字符串）：nodes[{index}] 缺少合法 id，得到 {raw_id!r}",
            f"nodes[{index}]",
        )
        return None
    if _NODE_ID_PATTERN.fullmatch(raw_id) is None:
        _err(
            errors,
            1,
            f"节点 id 非法: {raw_id!r}（须为 snake_case：小写字母开头，"
            "仅含小写字母/数字/下划线）",
            raw_id,
        )
        return None
    node_id = raw_id
    type_raw = raw.get("type")
    if not isinstance(type_raw, str) or type_raw not in _NODE_TYPES:
        _err(
            errors,
            14,
            f"节点 type 非法: {type_raw!r}（不在八种具名类型中）",
            node_id,
        )
        return None
    node_type = cast(NodeType, type_raw)
    title = raw.get("title")
    if not isinstance(title, str) or not title:
        _err(errors, 0, "缺少必填字段 title（非空字符串）", node_id)
        return None
    stage_raw = raw.get("stage")
    stage: str | None = None
    if stage_raw is not None:
        if not isinstance(stage_raw, str) or stage_raw not in _STAGES:
            _err(
                errors,
                0,
                f"stage 必须为 INGRESS/PRE/JUDGE/POST/EGRESS 之一，得到 {stage_raw!r}",
                node_id,
            )
        else:
            stage = stage_raw
    reads = _load_paths(raw.get("reads"), "reads", node_id, errors)
    writes = _load_paths(raw.get("writes"), "writes", node_id, errors)
    timeout = _load_int(raw.get("timeout"), "timeout", node_id, errors, minimum=0)
    retry = _load_int(raw.get("retry"), "retry", node_id, errors, minimum=0)
    idempotent_raw = raw.get("idempotent")
    idempotent: bool | None = None
    if idempotent_raw is not None:
        if not isinstance(idempotent_raw, bool):
            _err(errors, 0, f"idempotent 必须为布尔值，得到 {idempotent_raw!r}", node_id)
        else:
            idempotent = idempotent_raw
    on_failure = _opt_str(raw.get("on_failure"), "on_failure", node_id, errors)
    branches_raw = raw.get("branches")
    branches: tuple[Branch, ...] = ()
    if branches_raw is not None:
        if not isinstance(branches_raw, list):
            _err(errors, 0, "branches 必须为数组", node_id)
        else:
            items: list[Branch] = []
            for branch in branches_raw:
                if not isinstance(branch, dict):
                    _err(errors, 0, "branches 每项必须为对象（when/to）", node_id)
                    continue
                when = branch.get("when")
                to = branch.get("to")
                if not isinstance(when, str) or not when or not isinstance(to, str) or not to:
                    _err(errors, 0, "branches 每项必须含非空字符串字段 when 与 to", node_id)
                    continue
                items.append(Branch(when=when, to=to))
            branches = tuple(items)
    default_to_raw = raw.get("default_to")
    default_to: str | None = None
    if default_to_raw is not None:
        default_to = _opt_str(default_to_raw, "default_to", node_id, errors)
    impl: Impl | None = None
    if node_type == "ROUTER":
        if "impl" in raw:
            _err(errors, 14, "ROUTER 无 impl 字段（控制引用直接挂节点）", node_id)
        if branches_raw is None:
            _err(errors, 14, "ROUTER 必须声明 branches", node_id)
        if default_to is None:
            _err(errors, 14, "ROUTER 必须声明 default_to（非空字符串）", node_id)
    else:
        if branches_raw is not None or default_to_raw is not None:
            _err(errors, 0, "branches/default_to 仅 ROUTER 类型可声明", node_id)
        raw_impl = raw.get("impl")
        if raw_impl is None:
            _err(errors, 14, "非 ROUTER 类型必须声明 impl", node_id)
        else:
            impl = _load_impl(node_type, raw_impl, node_id, errors)
    for path in writes:
        if is_ancestor("error", path):
            _err(
                errors,
                13,
                f"writes 路径 {path!r} 命中保留路径 error（或其子路径）",
                node_id,
            )
    if timeout is not None and (
        node_type in ("IO_INGRESS", "IO_WAIT") or isinstance(impl, JudgeHumanImpl)
    ):
        _err(
            errors,
            11,
            "挂起类型（JUDGE(human)/IO_WAIT）与 IO_INGRESS 不适用 NodeBase.timeout"
            "（等待时限由 impl.sla_seconds 承担）",
            node_id,
        )
    annotations: dict[str, JsonValue] = {}
    for key, value in raw.items():
        if key not in _KNOWN_NODE_KEYS:
            annotations[key] = value
    annotations_raw = raw.get("annotations")
    if annotations_raw is not None:
        if not isinstance(annotations_raw, dict):
            _err(errors, 0, "annotations 必须为对象", node_id)
        else:
            annotations.update(annotations_raw)
    return Node(
        id=node_id,
        type=node_type,
        title=title,
        stage=stage,
        reads=reads,
        writes=writes,
        impl=impl,
        timeout=timeout,
        retry=retry,
        idempotent=idempotent,
        on_failure=on_failure,
        branches=branches,
        default_to=default_to,
        annotations=annotations,
    )


def load(flow_json: str | Mapping[str, JsonValue]) -> LoadResult:
    """装载 Flow 定义；不抛异常——一切错误进 errors[]（含节点 id）。"""
    errors: list[ValidationError] = []
    parsed, obj = _parse_input(flow_json, errors)
    if not parsed:
        return LoadResult(None, tuple(errors))
    if not isinstance(obj, dict):
        _err(errors, 0, "顶层结构必须为 JSON 对象", None)
        return LoadResult(None, tuple(errors))
    nodes_raw = obj.get("nodes")
    if not isinstance(nodes_raw, list):
        _err(errors, 0, "nodes 必须为数组", None)
        return LoadResult(None, tuple(errors))
    meta_raw = obj.get("meta")
    meta: dict[str, JsonValue] = {}
    if meta_raw is not None:
        if isinstance(meta_raw, dict):
            meta = dict(meta_raw)
        else:
            _err(errors, 0, "meta 必须为对象", None)
    canonical = _canonical_json(obj, errors)
    nodes: list[Node] = []
    for index, node_raw in enumerate(nodes_raw):
        node = _load_node(node_raw, index, errors)
        if node is not None:
            nodes.append(node)
    policy, policy_errors = parse_policy(meta)
    errors.extend(policy_errors)
    if errors:
        return LoadResult(None, tuple(errors))
    return LoadResult(
        Flow(nodes=tuple(nodes), policy=policy, meta=meta, canonical_json=canonical), ()
    )
