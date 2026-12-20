"""执行器实现基座（REQ-EXE-002/003；Tech-Design §2.5.2(4)）。

异常统一捕获：``BaseExecutor.execute`` 捕获全部 ``Exception`` 映射
``Failed(infra_failure)``——执行器不向 engine 抛异常（engine 的
dispatch 兜底捕获仍保留，双层防御而非依赖）。``CancelledError`` 继承
``BaseException``，不在捕获范围（实例强取消的传播通道）。

快照导航（``snapshot_lookup``）是全部字段表达式的公共取值原语：
按点分路径导航 reads 快照（``\\.`` 转义同 dsl 字段路径规范），路径
未命中返回哨兵（区别于已写入的 null 值）。缺失语义由子执行器按各自
契约映射——TEMPLATE/JUDGE prompt 的 strict 变量缺失 → schema_mismatch、
SCRIPT args / API params 求值缺失 → schema_mismatch（reads 承诺与实际
快照不符）、防御性断言 → infra_failure。

全部执行器只信任 ctx（node/snapshot/clock/instance_id/generation）：
impl 在加载期过结构校验（dsl/loader），运行期类型断言防御返回
Failed(infra_failure)——不信任 impl 之外的任何输入（REQ-EXE-002）。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TypeAlias

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from stepagent import JsonValue
from stepagent.dsl.path import parse_path
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
)

Snapshot: TypeAlias = Mapping[str, JsonValue]


class MissingField:
    """快照路径未命中哨兵（区别于已写入的 null 值——键存在即事实）。"""


_MISSING = MissingField()


def snapshot_lookup(snapshot: Snapshot, path: str) -> JsonValue | MissingField:
    """按字段路径导航快照；非法路径与未命中均返回哨兵（保守）。

    纯函数。路径合法性已由加载期校验（dsl/path 规范），运行期非法
    路径属防御场景——返回未命中由调用方按缺失映射失败码。
    """
    try:
        segments = parse_path(path)
    except ValueError:
        return _MISSING
    current: JsonValue = dict(snapshot)
    for seg in segments:
        if not isinstance(current, dict) or seg not in current:
            return _MISSING
        current = current[seg]
    return current


def is_missing(value: JsonValue | MissingField) -> bool:
    """判别导航结果是否未命中。"""
    return isinstance(value, MissingField)


def schema_error(instance: JsonValue, schema: JsonValue) -> str | None:
    """jsonschema（Draft 2020-12）校验：不合规返回首个错误的摘要，合规 None。

    API response / JUDGE(model) output 的执行器内校验共用原语（契约
    先行：校验在执行器内完成，原始输出不过 schema 不写黑板）。取首个
    错误保证确定性（同一实例同一 schema 恒同一摘要）；schema 形态
    非法（非 object/bool）视为契约缺陷保守拒绝。
    """
    if not isinstance(schema, (dict, bool)):
        return "schema 形态非法（应为 object 或 bool）"
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError:
        return "schema 本体非法（结构违反元 schema）"
    error = next(iter(Draft202012Validator(schema).iter_errors(instance)), None)
    return None if error is None else error.message


class BaseExecutor:
    """八种执行器的公共基座：异常统一捕获，不向 engine 抛异常。"""

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
        """协议入口：run 的异常兜底映射 Failed(infra_failure)。"""
        try:
            return await self.run(ctx)
        except Exception as exc:
            return Failed(
                "infra_failure",
                f"节点 {ctx.node.id} 执行器内部异常: {type(exc).__name__}: {exc}",
            )

    async def run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        """子类实现的具体执行逻辑（异常由基类统一映射）。"""
        raise NotImplementedError
