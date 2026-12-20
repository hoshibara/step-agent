"""执行器基座测试（M4b 任务 10.1；REQ-EXE-002/003）。

覆盖：异常统一捕获映射 infra_failure（含 CancelledError 传播豁免）、
快照导航原语（点分/转义/null 与缺失可区分）、registry 工厂骨架。
"""

from __future__ import annotations

import asyncio

import httpx
import pytest
from tests.support.builders import mk_ingress

from stepagent import JsonValue
from stepagent.engine.clock import FixedClock
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.base import (
    BaseExecutor,
    MissingField,
    is_missing,
    schema_error,
    snapshot_lookup,
)
from stepagent.executors.registry import ExecutorAssets, default_registry


def _ctx(snapshot: dict[str, JsonValue] | None = None) -> ExecutionContext:
    return ExecutionContext(
        node=mk_ingress(), snapshot=snapshot or {}, clock=FixedClock()
    )


class _BoomExecutor(BaseExecutor):
    async def run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        raise RuntimeError("内部炸裂")


class _CancelledExecutor(BaseExecutor):
    async def run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        raise asyncio.CancelledError


class _OkExecutor(BaseExecutor):
    async def run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        return Produced()


# ---- BaseExecutor：异常统一捕获（REQ-EXE-002/003）----


async def test_internal_exception_maps_to_infra_failure() -> None:
    outcome = await _BoomExecutor().execute(_ctx())
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"
    assert "内部炸裂" in outcome.message


async def test_normal_outcome_passes_through() -> None:
    outcome = await _OkExecutor().execute(_ctx())
    assert isinstance(outcome, Produced)


async def test_cancelled_error_propagates() -> None:
    """CancelledError 是实例强取消的传播通道——不在统一捕获范围。"""
    with pytest.raises(asyncio.CancelledError):
        await _CancelledExecutor().execute(_ctx())


async def test_default_run_is_not_implemented() -> None:
    outcome = await BaseExecutor().execute(_ctx())
    assert isinstance(outcome, Failed)
    assert outcome.code == "infra_failure"


# ---- snapshot_lookup：快照导航原语 ----


def test_lookup_top_level_scalar() -> None:
    assert snapshot_lookup({"request": "hi"}, "request") == "hi"


def test_lookup_nested_path() -> None:
    snap: dict[str, JsonValue] = {"request": {"text": "hi", "meta": {"n": 2}}}
    assert snapshot_lookup(snap, "request.text") == "hi"
    assert snapshot_lookup(snap, "request.meta.n") == 2


def test_lookup_escaped_segment_matches_literal_key() -> None:
    assert snapshot_lookup({"msg.body": "hi"}, "msg\\.body") == "hi"


def test_lookup_null_is_not_missing() -> None:
    """已写入的 null 是事实（键存在）——与未命中可区分。"""
    value = snapshot_lookup({"msg": {"body": None}}, "msg.body")
    assert not is_missing(value)
    assert value is None


def test_lookup_missing_returns_sentinel() -> None:
    assert is_missing(snapshot_lookup({}, "request"))
    assert is_missing(snapshot_lookup({"request": {}}, "request.text"))
    assert is_missing(snapshot_lookup({"request": 3}, "request.text"))


def test_lookup_illegal_path_returns_sentinel() -> None:
    assert is_missing(snapshot_lookup({"a": 1}, ""))


# ---- registry 工厂骨架（M4b 增量装配点）----


def test_default_registry_binds_all_eight_types() -> None:
    class _Channel:  # 仅满足协议存在性（装配表断言不触达渠道方法）
        pass

    registry = default_registry(
        _Channel(),  # type: ignore[arg-type]
        http_client=httpx.AsyncClient(trust_env=False),  # 隔离宿主代理环境
    )
    for node_type in (
        "IO_INGRESS",
        "IO_EGRESS",
        "IO_WAIT",
        "API",
        "SCRIPT",
        "TEMPLATE",
        "JUDGE",
        "ROUTER",
    ):
        assert registry.get(node_type) is not None, node_type


def test_executor_assets_defaults_empty() -> None:
    assets = ExecutorAssets()
    assert dict(assets.schemas) == {}
    assert dict(assets.templates) == {}
    assert dict(assets.prompts) == {}


def test_missing_field_is_private_sentinel_type() -> None:
    assert MissingField() is not None

# ---- schema_error（API/JUDGE 共用校验原语）----


def test_schema_error_valid_schema_and_instance() -> None:
    schema: JsonValue = {"type": "object", "required": ["a"]}
    assert schema_error({"a": 1}, schema) is None
    assert schema_error({}, schema) is not None


def test_schema_error_bool_schema() -> None:
    assert schema_error(1, True) is None
    assert schema_error(1, False) == "False schema does not allow 1"


def test_schema_error_non_object_form_rejected() -> None:
    assert schema_error(1, 42) == "schema 形态非法（应为 object 或 bool）"
    assert schema_error(1, None) == "schema 形态非法（应为 object 或 bool）"


def test_schema_error_metaschema_violation_rejected() -> None:
    assert schema_error(1, {"type": "no-such-type"}) == "schema 本体非法（结构违反元 schema）"


def test_schema_error_is_deterministic() -> None:
    schema: JsonValue = {
        "type": "object",
        "properties": {"a": {"type": "string"}, "b": {"type": "integer"}},
        "required": ["a", "b"],
    }
    instance: JsonValue = {"a": 2, "b": "x"}
    first = schema_error(instance, schema)
    assert first is not None
    assert first == schema_error(instance, schema)
