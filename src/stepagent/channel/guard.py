"""Guard schema 拦截器（M4c 任务 11.1；io_port Guard 协议实现；REQ-CHN-001）。

提交通径契约层（Tech-Design §2.5.2(4a)）：ingress 过 input_schema、
IO_WAIT 回复过 reply_schema、JUDGE(human) 回填过 decision_schema——
不合规提交在此拒收，不到达引擎（引擎只接受合规结构化数据，不感知
非标提交）。三层分工中 Guard 决定"提交是否到达引擎"，engine 决定
"是否落盘"——本层不重复引擎的写黑板最终校验。

schema 经 dsl refs 解析（``schema://`` 引用，REQ-DSL-005），校验引擎为
jsonschema Draft 2020-12（Tech-Design §2.5.1 JSON 边界）。引用非法、
schema 未注册、schema 本身非法均按保守方向拒收（判不出即拒绝，规范
§5.2）。拒收诊断按渠道固定格式 ``guard.rejected/<code>: <detail>``。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import cast

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from stepagent import JsonValue
from stepagent.dsl.errors import ValidationError as RefError
from stepagent.dsl.refs import parse_ref_as
from stepagent.executors.io_port import GuardResult

_REJECT_FORMAT = "guard.rejected/{code}: {detail}"


def _plain(value: object) -> JsonValue:
    """归一化为 jsonschema 可校验的普通容器——映射视图类型
    （MappingProxyType，io_port 协议的不可变载体）不被 Draft 2020-12
    的 object 判定识别，校验前按 JSON 量纲重建（输入由 Guard 边界
    保证为 JSON 量纲）。"""
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_plain(item) for item in value]
    return cast(JsonValue, value)


def _rejected(code: str, detail: str) -> GuardResult:
    return GuardResult("rejected", _REJECT_FORMAT.format(code=code, detail=detail))


def _as_schema(value: JsonValue) -> bool | Mapping[str, JsonValue] | None:
    """schema 边界收窄：JsonValue 联合中仅布尔与对象是合法 schema 形态
    （jsonschema check_schema/Validator 的参数契约）；其余形态非法。"""
    if isinstance(value, bool):
        return value
    if isinstance(value, Mapping):
        return value
    return None


class SchemaGuard:
    """schema 注册表 + Draft 2020-12 校验（Guard 协议实现）。

    注册表由组合根按流程声明组装（键为引用名，dsl 不持有注册表的
    既有契约）；校验无状态、纯读——同一实例可并发消费于三通径。
    """

    def __init__(self, schemas: Mapping[str, JsonValue]) -> None:
        self._schemas: dict[str, JsonValue] = dict(schemas)

    def check(self, schema_ref: str, payload: Mapping[str, JsonValue]) -> GuardResult:
        """按引用 schema 校验 payload（jsonschema Draft 2020-12）；不抛异常。"""
        try:
            ref = parse_ref_as(schema_ref, ("schema",))
        except RefError as exc:
            return _rejected("schema_ref_invalid", exc.message)
        schema = self._schemas.get(ref.name)
        if schema is None:
            return _rejected("schema_unknown", ref.name)
        narrowed = _as_schema(schema)
        if narrowed is None:
            return _rejected("schema_invalid", "schema 必须为对象或布尔形态")
        try:
            Draft202012Validator.check_schema(narrowed)
        except SchemaError as exc:
            return _rejected("schema_invalid", exc.message)
        validator = Draft202012Validator(narrowed)
        error = next(iter(validator.iter_errors(_plain(payload))), None)
        if error is not None:
            return _rejected("schema_violation", f"{error.json_path}: {error.message}")
        return GuardResult("accepted", None)
