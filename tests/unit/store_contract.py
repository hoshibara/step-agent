"""Store 契约测试基类（任务 5.2/7.4）——memory/sqlite 双实现共享同一契约。

契约口径（Tech-Design §2.5.2(6) 后置条件、§2.2.1、§2.4.3(h)）：
- 写-读回环：六类记录写入后经恢复读取面读回等值；
- append_log 全序序列号：实例内从 1 连续、按调用顺序分配；
- 凭证生命周期：保存可见 → 刷新新代际覆盖 → 作废不可见（幂等）；
- save_flow 内容寻址：同内容幂等同版本号、新内容新版本；
- list_pending_instances：按创建序枚举、终态实例排除；
- 复合操作原子可见：作废/刷新后无中间代际并存态。

时间戳全部由测试显式传入（Store 不取时——测试禁真实时钟）；
子类以同名 ``store`` fixture 提供被测实现。
"""

from __future__ import annotations

import json

import pytest

from stepagent import JsonValue
from stepagent.dsl.flow import Flow
from stepagent.dsl.loader import load
from stepagent.persistence.api import Store
from stepagent.persistence.records import (
    CredentialRecord,
    DecisionTrace,
    InstanceRecord,
    IoEffect,
    LogEntry,
    LogKind,
    TerminalRecord,
    WriteBatch,
    WriteOp,
)

_AT = 1000  # 固定时间戳基值（调用方传入，Store 不取时）

_FLOW_TEXT_A = json.dumps(
    {
        "nodes": [
            {
                "id": "ingress",
                "type": "IO_INGRESS",
                "title": "入口",
                "impl": {
                    "channel": "channel://wecom",
                    "input_schema": "schema://in",
                    "mapping": {"msg.body": "request.text"},
                },
            },
            {
                "id": "script",
                "type": "SCRIPT",
                "title": "校验",
                "impl": {"runtime": "python", "entry": "scripts/v.py"},
            },
            {
                "id": "egress",
                "type": "IO_EGRESS",
                "title": "出口",
                "impl": {
                    "channel": "channel://wecom",
                    "template": "template://r.md",
                    "target": "request.sender",
                },
            },
        ],
        "meta": {"policy": {"ai_nodes_max": 1}},
    },
    ensure_ascii=False,
)
_FLOW_TEXT_B = json.dumps(
    {
        "nodes": [
            {
                "id": "ingress",
                "type": "IO_INGRESS",
                "title": "入口",
                "impl": {
                    "channel": "channel://wecom",
                    "input_schema": "schema://in",
                    "mapping": {"msg.body": "request.text"},
                },
            },
            {
                "id": "template",
                "type": "TEMPLATE",
                "title": "渲染",
                "impl": {"template": "template://t.md", "engine": "mustache"},
            },
        ],
    },
    ensure_ascii=False,
)


def _flow(text: str) -> Flow:
    result = load(text)
    assert result.flow is not None, f"测试 Flow 构造失败: {result.errors}"
    return result.flow


class StoreContractTests:
    """双实现共享契约；子类提供 ``store`` fixture 后全部方法即被收集。"""

    async def test_save_flow_内容寻址_同内容幂等_新内容新版本(
        self, store: Store
    ) -> None:
        flow_a = _flow(_FLOW_TEXT_A)
        v1 = await store.save_flow(flow_a)
        v1_again = await store.save_flow(flow_a)
        assert v1 == v1_again == flow_a.version()
        v2 = await store.save_flow(_flow(_FLOW_TEXT_B))
        assert v2 != v1
        assert v2 == _flow(_FLOW_TEXT_B).version()

    async def test_load_flow_往返重建一致_未知版本None(self, store: Store) -> None:
        flow_a = _flow(_FLOW_TEXT_A)
        version = await store.save_flow(flow_a)
        loaded = await store.load_flow(version)
        assert loaded is not None
        assert loaded == flow_a  # frozen dataclass 全字段等值（存取一致）
        assert loaded is not flow_a  # 重建而非同引用
        assert loaded.version() == version
        assert await store.load_flow("0000unknown0") is None

    async def test_create_instance_写读回环_重复创建拒绝(self, store: Store) -> None:
        version = await store.save_flow(_flow(_FLOW_TEXT_A))
        record = InstanceRecord("i1", version, created_at=_AT)
        await store.create_instance(record)
        assert await store.load_instance("i1") == record
        assert await store.load_instance("nope") is None
        with pytest.raises(ValueError):
            await store.create_instance(InstanceRecord("i1", version, created_at=_AT + 1))

    async def test_write_blackboard_累积视图_嵌套覆盖与转义路径(
        self, store: Store
    ) -> None:
        batch1: WriteBatch = (
            WriteOp("request.text", "第一条"),
            WriteOp("verdict.score", 0.8),
        )
        batch2: WriteBatch = (
            WriteOp("verdict.note", "备注"),
            WriteOp("request.text", "第二条"),  # 同路径后写覆盖
            WriteOp("a\\.b", 1),  # 转义点：单段字段名 "a.b"
        )
        await store.write_blackboard("i1", batch1)
        await store.write_blackboard("i1", batch2)
        board = await store.load_blackboard("i1")
        assert board == {
            "request": {"text": "第二条"},
            "verdict": {"score": 0.8, "note": "备注"},
            "a.b": 1,
        }
        assert await store.load_blackboard("nope") == {}

    async def test_load_blackboard_视图与事实源零别名(self, store: Store) -> None:
        await store.write_blackboard("i1", (WriteOp("items", [1, 2]),))
        view = await store.load_blackboard("i1")
        items = view["items"]
        assert isinstance(items, list)
        items.append(3)  # 调用方原地修改返回视图
        assert await store.load_blackboard("i1") == {"items": [1, 2]}  # 事实源未污染

    async def test_append_log_实例内全序序列号_按调用顺序(self, store: Store) -> None:
        e1 = LogEntry(LogKind.NODE_STARTED, "ingress", None, _AT)
        e2 = LogEntry(LogKind.NODE_COMPLETED, "ingress", {"writes": ["request.text"]}, _AT + 1)
        e3 = LogEntry(LogKind.NODE_STARTED, "egress", None, _AT + 2)
        await store.append_log("i1", e1)
        await store.append_log("i1", e2)
        await store.append_log("i2", e3)  # 跨实例交错不占 i1 序列号
        await store.append_log("i1", LogEntry(LogKind.NODE_SUSPENDED, "ingress", None, _AT + 3))
        log1 = await store.load_log("i1")
        assert [entry.seq for entry in log1] == [1, 2, 3]
        assert [(entry.kind, entry.node_id, entry.detail, entry.at) for entry in log1] == [
            (LogKind.NODE_STARTED, "ingress", None, _AT),
            (LogKind.NODE_COMPLETED, "ingress", {"writes": ["request.text"]}, _AT + 1),
            (LogKind.NODE_SUSPENDED, "ingress", None, _AT + 3),
        ]
        log2 = await store.load_log("i2")
        assert [entry.seq for entry in log2] == [1]
        assert await store.load_log("nope") == ()

    async def test_append_log_LogKind十一条全量往返(self, store: Store) -> None:
        kinds = tuple(LogKind)
        assert len(kinds) == 11
        for index, kind in enumerate(kinds):
            detail: JsonValue = {"id": "c1", "n": index} if index % 2 == 0 else None
            await store.append_log("i1", LogEntry(kind, "n1", detail, _AT + index))
        log = await store.load_log("i1")
        assert tuple(entry.kind for entry in log) == kinds
        for index, entry in enumerate(log):
            expected: JsonValue = {"id": "c1", "n": index} if index % 2 == 0 else None
            assert entry.detail == expected
            assert entry.at == _AT + index
            assert entry.node_id == "n1"
            assert entry.seq == index + 1

    async def test_credential_生命周期_保存刷新作废幂等(self, store: Store) -> None:
        cred_g1 = CredentialRecord("c1", "i1", "n1", 1)
        await store.save_credential(cred_g1)
        assert await store.load_credentials("i1") == (cred_g1,)
        cred_g2 = CredentialRecord(
            "c1", "i1", "n1", 2, decision=DecisionTrace("alice", _AT + 5, {"ok": True})
        )
        await store.save_credential(cred_g2)  # 刷新：新代际覆盖旧代际
        assert await store.load_credentials("i1") == (cred_g2,)
        await store.invalidate_credential("c1")
        assert await store.load_credentials("i1") == ()
        await store.invalidate_credential("c1")  # 幂等：重复作废无操作
        assert await store.load_credentials("i1") == ()
        assert await store.load_credentials("nope") == ()
        # 同凭证重复保存按最后保存序移尾（memory/sqlite 双实现一致语义）
        c3 = CredentialRecord("c3", "i1", "n3", 1)
        c4 = CredentialRecord("c4", "i1", "n4", 1)
        await store.save_credential(c3)
        await store.save_credential(c4)
        await store.save_credential(c3)
        assert await store.load_credentials("i1") == (c4, c3)

    async def test_credential_复合操作原子可见(self, store: Store) -> None:
        c1 = CredentialRecord("c1", "i1", "n1", 1)
        c2 = CredentialRecord("c2", "i1", "n2", 1)
        await store.save_credential(c1)
        await store.save_credential(c2)
        await store.invalidate_credential("c1")
        assert await store.load_credentials("i1") == (c2,)  # 作废原子生效、邻凭证不受影响
        await store.save_credential(CredentialRecord("c1", "i1", "n1", 2))
        assert await store.load_credentials("i1") == (
            c2,
            CredentialRecord("c1", "i1", "n1", 2),
        )
        # 刷新原子生效：同 key 任意时刻恰一代际可见，无并存中间态
        await store.save_credential(CredentialRecord("c2", "i1", "n2", 3))
        assert await store.load_credentials("i1") == (
            CredentialRecord("c1", "i1", "n1", 2),
            CredentialRecord("c2", "i1", "n2", 3),
        )

    async def test_list_pending_instances_创建序_终态排除(self, store: Store) -> None:
        version = await store.save_flow(_flow(_FLOW_TEXT_A))
        for iid in ("i1", "i2", "i3"):
            await store.create_instance(InstanceRecord(iid, version, created_at=_AT))
        assert await store.list_pending_instances() == ("i1", "i2", "i3")
        await store.finalize(TerminalRecord("i2", "success", at=_AT + 1))
        assert await store.list_pending_instances() == ("i1", "i3")
        await store.finalize(
            TerminalRecord("i1", "failure", unexecuted=("script",), at=_AT + 2)
        )
        await store.finalize(TerminalRecord("i3", "cancelled", at=_AT + 3))
        assert await store.list_pending_instances() == ()

    async def test_finalize_先行落盘_补记不破坏终态(self, store: Store) -> None:
        version = await store.save_flow(_flow(_FLOW_TEXT_A))
        await store.create_instance(InstanceRecord("i1", version, created_at=_AT))
        assert await store.list_pending_instances() == ("i1",)
        await store.finalize(
            TerminalRecord("i1", "success", unexecuted=("n2", "n3"), at=_AT)
        )
        assert await store.list_pending_instances() == ()
        # io_effects 事后补记（再次 finalize）不破坏终态先行性
        await store.finalize(
            TerminalRecord(
                "i1",
                "success",
                unexecuted=("n2", "n3"),
                io_effects=(IoEffect("发送中", _AT + 1),),
                at=_AT,
            )
        )
        assert await store.list_pending_instances() == ()
