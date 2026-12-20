"""SqliteStore 契约测试与 SQLite 专属行为（任务 7.1–7.4；§2.5.2(6)）。

契约部分与 memory 共享同一基类（双实现契约一致性）；专属部分覆盖：
- WAL 模式生效（崩溃安全的存储基础）；
- 并发 append_log 序列号唯一连续（to_thread 线程池并发 + 锁串行化）；
- 跨连接重开数据持久；
- 进程杀（SIGKILL）后库可打开、已提交数据完整。
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from store_contract import StoreContractTests

from stepagent.dsl.loader import load
from stepagent.persistence.records import InstanceRecord, LogEntry, LogKind
from stepagent.persistence.sqlite import SqliteStore

_SRC = Path(__file__).parents[2] / "src"

_CHILD_FLOW_TEXT = json.dumps(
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
            }
        ],
    },
    ensure_ascii=False,
)

# 子进程：真实 SqliteStore 写入并提交后挂住，等主进程 SIGKILL——
# 模拟"进程杀"（连接未 close、无优雅退出）
_CRASH_CHILD = """
import asyncio
import time
from pathlib import Path

from stepagent.dsl.loader import load
from stepagent.persistence.records import InstanceRecord, LogEntry, LogKind
from stepagent.persistence.sqlite import SqliteStore

flow = load({flow_text}).flow
assert flow is not None
store = SqliteStore({db!r})


async def main() -> None:
    version = await store.save_flow(flow)
    await store.create_instance(InstanceRecord("crash-1", version, created_at=1))
    await store.append_log("crash-1", LogEntry(LogKind.NODE_STARTED, "ingress", None, 1))
    await store.append_log("crash-1", LogEntry(LogKind.NODE_COMPLETED, "ingress", None, 2))


asyncio.run(main())
Path({marker!r}).write_text("ok")
time.sleep(30)
"""


class TestSqliteStore(StoreContractTests):
    @pytest.fixture
    def store(self, tmp_path: Path) -> Iterator[SqliteStore]:
        s = SqliteStore(tmp_path / "store.db")
        yield s
        s.close()


class TestSqlite专属行为:
    @pytest.fixture
    def db_path(self, tmp_path: Path) -> Path:
        return tmp_path / "store.db"

    def test_WAL模式生效(self, db_path: Path) -> None:
        store = SqliteStore(db_path)
        store.close()
        conn = sqlite3.connect(db_path)
        row = conn.execute("PRAGMA journal_mode").fetchone()
        conn.close()
        assert row is not None
        assert str(row[0]).lower() == "wal"

    async def test_并发append_log_序列号唯一连续(self, db_path: Path) -> None:
        store = SqliteStore(db_path)
        entries = [LogEntry(LogKind.WRITE_EVENT, "n1", None, 1000 + i) for i in range(12)]
        await asyncio.gather(*(store.append_log("i1", entry) for entry in entries))
        log = await store.load_log("i1")
        assert sorted(entry.seq for entry in log) == list(range(1, 13))
        assert len({entry.at for entry in log}) == 12  # 12 条全部落盘
        store.close()

    async def test_跨连接重开_数据持久(self, db_path: Path) -> None:
        store = SqliteStore(db_path)
        flow = load(_CHILD_FLOW_TEXT).flow
        assert flow is not None
        version = await store.save_flow(flow)
        record = InstanceRecord("i1", version, created_at=1000)
        await store.create_instance(record)
        store.close()
        reopened = SqliteStore(db_path)
        assert await reopened.load_instance("i1") == record
        assert await reopened.load_flow(version) == flow
        reopened.close()

    def test_进程杀后库可打开_已提交数据完整(self, db_path: Path, tmp_path: Path) -> None:
        marker = tmp_path / "ready"
        script = _CRASH_CHILD.format(
            db=str(db_path), marker=str(marker), flow_text=repr(_CHILD_FLOW_TEXT)
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", script],
            env={**os.environ, "PYTHONPATH": str(_SRC)},
        )
        try:
            for _ in range(200):  # 有界轮询：子进程提交完成后落 marker
                if marker.exists():
                    break
                assert proc.poll() is None, "子进程在写入完成前退出"
                time.sleep(0.05)
            assert marker.exists(), "子进程未在时限内完成写入"
        finally:
            proc.kill()  # SIGKILL：进程杀（非优雅关闭，连接未 close）
            proc.wait()
        store = SqliteStore(db_path)  # 崩溃后库可打开
        flow = load(_CHILD_FLOW_TEXT).flow
        assert flow is not None
        record = asyncio.run(store.load_instance("crash-1"))
        assert record is not None
        assert record.flow_version == flow.version()
        log = asyncio.run(store.load_log("crash-1"))
        assert [entry.seq for entry in log] == [1, 2]
        assert [entry.kind for entry in log] == [LogKind.NODE_STARTED, LogKind.NODE_COMPLETED]
        store.close()
