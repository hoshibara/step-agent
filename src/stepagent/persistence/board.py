"""黑板写入重放（WriteOp 序列 → Blackboard 视图；REQ-PST-001/002）。

黑板是追加式写入序列的视图——load_blackboard 按保存顺序重放全部
WriteOp 得到累积视图（与 §2.4.3(h) "写入事件重建写入表"同构：事实源
是写入序列，视图是其重放产物，无双写）。路径按 dsl 字段路径规范解析
（含 ``\\.`` 转义）；中间段已存在且非对象时以新对象覆盖（后写胜出
——重放确定性：同一写入序列必得同一视图）。叶子值经深拷贝落地——
返回视图与写入序列零别名，调用方对视图的原地修改不污染事实源
（JsonValue 含 list/dict 可变类型；sqlite 实现经 JSON 序列化天然
隔离，memory 实现以深拷贝对齐同一契约）。
"""

from __future__ import annotations

import copy

from stepagent import JsonValue
from stepagent.dsl.path import parse_path
from stepagent.persistence.records import Blackboard, WriteOp


def replay(ops: tuple[WriteOp, ...]) -> Blackboard:
    """按序重放写入操作，返回累积黑板视图（与写入序列零别名）；纯函数。"""
    board: Blackboard = {}
    for op in ops:
        segments = parse_path(op.path)
        cursor: dict[str, JsonValue] = board
        for segment in segments[:-1]:
            child = cursor.get(str(segment))
            if not isinstance(child, dict):
                child = {}
                cursor[str(segment)] = child
            cursor = child
        cursor[str(segments[-1])] = copy.deepcopy(op.value)
    return board
