"""SqliteStore——Store 协议 SQLite WAL 实现（任务 7.1–7.3；§2.5.2(6)）。

sqlite3 × asyncio 适配（§2.5.2(6) 适配论证）：每个方法把 sqlite3 调用
包进一次 ``asyncio.to_thread``——单条 SQL 或同事务多语句一次提交，
不拆分线程往返；复合操作（凭证作废/刷新、日志 seq 分配+插入）以
单事务实现，BEGIN...COMMIT 在同一次 to_thread 调用内——事务是
原子性单位而非事件循环 tick。WAL 模式保证崩溃安全（进程杀后库可
打开）。跨线程并发经 ``threading.Lock`` 串行化：to_thread 线程池
并发调用时同一连接上的事务不交错（seq 分配的 SELECT MAX + INSERT
复合因此安全，序列号唯一连续）。
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import cast

from stepagent import JsonValue
from stepagent.dsl.flow import Flow
from stepagent.persistence import board, flowcodec
from stepagent.persistence.records import (
    Blackboard,
    CredentialRecord,
    DecisionTrace,
    FlowVersion,
    InstanceId,
    InstanceRecord,
    LogEntry,
    LogKind,
    TerminalRecord,
    WriteBatch,
    WriteOp,
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS flows (
    flow_version   TEXT PRIMARY KEY,
    canonical_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS instances (
    instance_id  TEXT PRIMARY KEY,
    flow_version TEXT NOT NULL,
    created_at   INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS blackboard_ops (
    op_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    instance_id TEXT NOT NULL,
    path        TEXT NOT NULL,
    value_json  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS logs (
    instance_id TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    kind        TEXT NOT NULL,
    node_id     TEXT,
    detail_json TEXT NOT NULL,
    at          INTEGER NOT NULL,
    PRIMARY KEY (instance_id, seq)
);
CREATE TABLE IF NOT EXISTS credentials (
    save_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    credential_id TEXT NOT NULL UNIQUE,
    instance_id   TEXT NOT NULL,
    node_id       TEXT NOT NULL,
    generation    INTEGER NOT NULL,
    decision_json TEXT
);
CREATE TABLE IF NOT EXISTS terminals (
    instance_id     TEXT PRIMARY KEY,
    outcome          TEXT NOT NULL,
    unexecuted_json  TEXT NOT NULL,
    io_effects_json  TEXT NOT NULL,
    at               INTEGER NOT NULL
);
"""


def _dumps(value: JsonValue) -> str:
    """JsonValue 的存储序列化（JSON 文本）；与 board/日志重放共用。"""
    return json.dumps(value, ensure_ascii=False)


def _loads(text: str) -> JsonValue:
    """存储文本反序列化（JSON 边界，进入系统即定型为 JsonValue）。"""
    return cast(JsonValue, json.loads(text))


class SqliteStore:
    """四类记录的 SQLite WAL 存储；engine 唯一写入口（REQ-PST-007）。"""

    def __init__(self, path: str | Path) -> None:
        self._lock = threading.Lock()
        # isolation_level=None：显式事务（BEGIN...COMMIT 全在工作线程内）；
        # check_same_thread=False：连接经 to_thread 在线程池中使用
        self._conn = sqlite3.connect(
            str(path), check_same_thread=False, isolation_level=None
        )
        # WAL 未生效即 fail-fast 拒绝——崩溃安全承诺不可静默降级
        # （与 SCRIPT 沙箱 fail-closed 立场同构）
        mode_row = self._conn.execute("PRAGMA journal_mode=WAL").fetchone()
        mode = "" if mode_row is None else str(mode_row[0]).lower()
        if mode != "wal":
            self._conn.close()
            raise ValueError(f"journal_mode=WAL 未生效（得到 {mode!r}）——崩溃安全前提不成立")
        self._conn.executescript(_SCHEMA)

    def close(self) -> None:
        """关闭连接（实现细节方法，非 Store 协议面）。"""
        with self._lock:
            self._conn.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Cursor]:
        """单事务模板：锁 + BEGIN...COMMIT（异常 ROLLBACK），同一工作线程内。"""
        with self._lock:
            cursor = self._conn.cursor()
            try:
                # IMMEDIATE：写事务起步即取写锁——单进程锁串行下无差别，
                # 多进程误用同一库文件时 busy 而非读锁升级死锁
                cursor.execute("BEGIN IMMEDIATE")
                yield cursor
                cursor.execute("COMMIT")
            except BaseException:
                # ROLLBACK 自身失败不替换原异常（原异常语义优先）
                with suppress(sqlite3.Error):
                    cursor.execute("ROLLBACK")
                raise
            finally:
                cursor.close()

    # ---- 写方法（每方法一次 to_thread；复合操作单事务）----

    async def save_flow(self, flow: Flow) -> FlowVersion:
        return await asyncio.to_thread(self._save_flow, flow)

    def _save_flow(self, flow: Flow) -> FlowVersion:
        version, text = flowcodec.flow_entry(flow)
        with self._transaction() as cursor:
            # append-only 版本库：同内容幂等（OR IGNORE 不覆盖既有版本记录）
            cursor.execute("INSERT OR IGNORE INTO flows VALUES (?, ?)", (version, text))
        return version

    async def create_instance(self, record: InstanceRecord) -> None:
        await asyncio.to_thread(self._create_instance, record)

    def _create_instance(self, record: InstanceRecord) -> None:
        with self._transaction() as cursor:
            try:
                cursor.execute(
                    "INSERT INTO instances VALUES (?, ?, ?)",
                    (record.instance_id, record.flow_version, record.created_at),
                )
            except sqlite3.IntegrityError:
                raise ValueError(
                    f"实例 {record.instance_id} 已存在（实例记录创建后只读）"
                ) from None

    async def write_blackboard(self, instance_id: str, batch: WriteBatch) -> None:
        await asyncio.to_thread(self._write_blackboard, instance_id, batch)

    def _write_blackboard(self, instance_id: str, batch: WriteBatch) -> None:
        with self._transaction() as cursor:
            for op in batch:
                cursor.execute(
                    "INSERT INTO blackboard_ops (instance_id, path, value_json)"
                    " VALUES (?, ?, ?)",
                    (instance_id, op.path, _dumps(op.value)),
                )

    async def append_log(self, instance_id: str, entry: LogEntry) -> None:
        await asyncio.to_thread(self._append_log, instance_id, entry)

    def _append_log(self, instance_id: str, entry: LogEntry) -> None:
        # seq 分配 + 插入为复合操作：单事务内 SELECT MAX + INSERT；
        # 锁串行化下并发调用序列号仍唯一连续
        with self._transaction() as cursor:
            cursor.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM logs WHERE instance_id = ?",
                (instance_id,),
            )
            row = cursor.fetchone()
            seq = cast(int, row[0])
            cursor.execute(
                "INSERT INTO logs VALUES (?, ?, ?, ?, ?, ?)",
                (
                    instance_id,
                    seq,
                    entry.kind.value,
                    entry.node_id,
                    _dumps(entry.detail),
                    entry.at,
                ),
            )

    async def save_credential(self, cred: CredentialRecord) -> None:
        await asyncio.to_thread(self._save_credential, cred)

    def _save_credential(self, cred: CredentialRecord) -> None:
        decision_json = (
            None
            if cred.decision is None
            else _dumps(
                {
                    "who": cred.decision.who,
                    "at": cred.decision.at,
                    "payload": cred.decision.payload,
                }
            )
        )
        with self._transaction() as cursor:
            # 刷新 = 删旧 + 插新（单事务原子；移到最新保存序）
            cursor.execute(
                "DELETE FROM credentials WHERE credential_id = ?", (cred.credential_id,)
            )
            cursor.execute(
                "INSERT INTO credentials"
                " (credential_id, instance_id, node_id, generation, decision_json)"
                " VALUES (?, ?, ?, ?, ?)",
                (
                    cred.credential_id,
                    cred.instance_id,
                    cred.node_id,
                    cred.generation,
                    decision_json,
                ),
            )

    async def invalidate_credential(self, credential_id: str) -> None:
        await asyncio.to_thread(self._invalidate_credential, credential_id)

    def _invalidate_credential(self, credential_id: str) -> None:
        with self._transaction() as cursor:
            # 幂等：作废已作废凭证为无操作（DELETE 0 行）
            cursor.execute("DELETE FROM credentials WHERE credential_id = ?", (credential_id,))

    async def finalize(self, record: TerminalRecord) -> None:
        await asyncio.to_thread(self._finalize, record)

    def _finalize(self, record: TerminalRecord) -> None:
        unexecuted: JsonValue = [item for item in record.unexecuted]
        io_effects: JsonValue = [
            {"description": effect.description, "at": effect.at}
            for effect in record.io_effects
        ]
        with self._transaction() as cursor:
            # 先行落盘；io_effects 事后补记以再次 finalize 覆盖（OR REPLACE）
            cursor.execute(
                "INSERT OR REPLACE INTO terminals VALUES (?, ?, ?, ?, ?)",
                (
                    record.instance_id,
                    record.outcome,
                    _dumps(unexecuted),
                    _dumps(io_effects),
                    record.at,
                ),
            )

    # ---- 恢复读取面（只读）----

    async def load_instance(self, instance_id: str) -> InstanceRecord | None:
        return await asyncio.to_thread(self._load_instance, instance_id)

    def _load_instance(self, instance_id: str) -> InstanceRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT instance_id, flow_version, created_at FROM instances"
                " WHERE instance_id = ?",
                (instance_id,),
            ).fetchone()
        if row is None:
            return None
        return InstanceRecord(
            instance_id=cast(str, row[0]),
            flow_version=cast(str, row[1]),
            created_at=cast(int, row[2]),
        )

    async def load_flow(self, flow_version: FlowVersion) -> Flow | None:
        return await asyncio.to_thread(self._load_flow, flow_version)

    def _load_flow(self, flow_version: FlowVersion) -> Flow | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT canonical_json FROM flows WHERE flow_version = ?",
                (flow_version,),
            ).fetchone()
        if row is None:
            return None
        return flowcodec.parse_flow(cast(str, row[0]))

    async def list_pending_instances(self) -> tuple[InstanceId, ...]:
        return await asyncio.to_thread(self._list_pending_instances)

    def _list_pending_instances(self) -> tuple[InstanceId, ...]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT instance_id FROM instances"
                " WHERE instance_id NOT IN (SELECT instance_id FROM terminals)"
                " ORDER BY rowid"
            ).fetchall()
        return tuple(cast(str, row[0]) for row in rows)

    async def load_blackboard(self, instance_id: str) -> Blackboard:
        return await asyncio.to_thread(self._load_blackboard, instance_id)

    def _load_blackboard(self, instance_id: str) -> Blackboard:
        with self._lock:
            rows = self._conn.execute(
                "SELECT path, value_json FROM blackboard_ops"
                " WHERE instance_id = ? ORDER BY op_id",
                (instance_id,),
            ).fetchall()
        ops = tuple(
            WriteOp(path=cast(str, row[0]), value=_loads(cast(str, row[1]))) for row in rows
        )
        return board.replay(ops)

    async def load_log(self, instance_id: str) -> tuple[LogEntry, ...]:
        return await asyncio.to_thread(self._load_log, instance_id)

    def _load_log(self, instance_id: str) -> tuple[LogEntry, ...]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT seq, kind, node_id, detail_json, at FROM logs"
                " WHERE instance_id = ? ORDER BY seq",
                (instance_id,),
            ).fetchall()
        return tuple(
            LogEntry(
                kind=LogKind(cast(str, row[1])),
                node_id=cast(str | None, row[2]),
                detail=_loads(cast(str, row[3])),
                at=cast(int, row[4]),
                seq=cast(int, row[0]),
            )
            for row in rows
        )

    async def load_credentials(self, instance_id: str) -> tuple[CredentialRecord, ...]:
        return await asyncio.to_thread(self._load_credentials, instance_id)

    def _load_credentials(self, instance_id: str) -> tuple[CredentialRecord, ...]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT credential_id, instance_id, node_id, generation, decision_json"
                " FROM credentials WHERE instance_id = ? ORDER BY save_id",
                (instance_id,),
            ).fetchall()
        records: list[CredentialRecord] = []
        for row in rows:
            decision: DecisionTrace | None = None
            if row[4] is not None:
                raw = _loads(cast(str, row[4]))
                if isinstance(raw, dict):
                    decision = DecisionTrace(
                        who=cast(str, raw["who"]),
                        at=cast(int, raw["at"]),
                        payload=raw["payload"],
                    )
            records.append(
                CredentialRecord(
                    credential_id=cast(str, row[0]),
                    instance_id=cast(str, row[1]),
                    node_id=cast(str, row[2]),
                    generation=cast(int, row[3]),
                    decision=decision,
                )
            )
        return tuple(records)
