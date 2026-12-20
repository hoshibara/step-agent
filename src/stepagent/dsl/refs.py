"""impl 引用解析（REQ-DSL-005；设计 §6）。

URI scheme 分派：``schema://``、``template://``、``prompt://``、``model://``、
``channel://``、``api://``、``role://``、``event://``、``cron://`` 与脚本路径
（无 scheme 的相对路径）。格式校验：scheme 合法、名称非空且无空白；脚本
路径须为相对路径且无 ``..`` 穿越与空段。引用存在性（目标 schema/模板/
模型/渠道已注册）由 ``check_registered`` 基于注册索引判定——dsl 不持有
注册表，索引由宿主/validator 组装。
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Literal, TypeAlias, cast

from stepagent.dsl.errors import ValidationError

Scheme = Literal[
    "schema",
    "template",
    "prompt",
    "model",
    "channel",
    "api",
    "role",
    "event",
    "cron",
    "file",
]

_SCHEMES: frozenset[str] = frozenset(
    {"schema", "template", "prompt", "model", "channel", "api", "role", "event", "cron"}
)


@dataclass(frozen=True)
class Ref:
    """一条已解析的 impl 引用。"""

    scheme: Scheme
    name: str


RefIndex: TypeAlias = Mapping[str, Collection[str]]


def _bad(message: str) -> ValidationError:
    return ValidationError(rule=14, message=message)


def parse_ref(uri: str) -> Ref:
    """解析引用 URI；格式非法抛 ValidationError（规则 14 通道）。"""
    if not uri or uri != uri.strip():
        raise _bad(f"引用为空或含首尾空白: {uri!r}")
    if "://" in uri:
        scheme, _, name = uri.partition("://")
        if scheme not in _SCHEMES:
            raise _bad(f"引用 {uri!r} 使用未知 scheme: {scheme!r}")
        if not name or any(ch.isspace() for ch in name):
            raise _bad(f"引用 {uri!r} 的名称为空或含空白")
        return Ref(cast(Scheme, scheme), name)
    if uri.startswith("/") or uri.endswith("/"):
        raise _bad(f"脚本路径必须为相对路径: {uri!r}")
    parts = uri.split("/")
    if any(part == ".." for part in parts) or any(not part for part in parts):
        raise _bad(f"脚本路径含 .. 穿越或空段: {uri!r}")
    return Ref("file", uri)


def parse_ref_as(uri: str, allowed: tuple[str, ...]) -> Ref:
    """解析引用并断言 scheme 属于允许集合（impl 字段级约束）。"""
    ref = parse_ref(uri)
    if ref.scheme not in allowed:
        raise _bad(f"引用 {uri!r} 的 scheme {ref.scheme!r} 不在允许集合 {allowed}")
    return ref


def check_registered(refs: tuple[Ref, ...], index: RefIndex) -> tuple[Ref, ...]:
    """存在性校验：返回未注册的引用（REQ-DSL-005）。"""
    missing: list[Ref] = []
    for ref in refs:
        if ref.name not in index.get(ref.scheme, ()):
            missing.append(ref)
    return tuple(missing)
