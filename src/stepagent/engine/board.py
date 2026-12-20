"""黑板路径原语：嵌套读写（设计 §3.1 字段路径规范）。

黑板为实例级作用域的嵌套对象；写入按点分路径落位（含转义还原），
读取沿路径解析。值可为 ``None``，缺失以布尔标志区分——不以 ``None``
兼作缺失哨兵。
"""

from __future__ import annotations

from collections.abc import Mapping

from stepagent import JsonValue
from stepagent.dsl.path import parse_path


def set_path(board: dict[str, JsonValue], path: str, value: JsonValue) -> None:
    """按路径写入（中间层缺失即建空对象；同层已有非对象值则覆盖）。"""
    segs = parse_path(path)
    cur: dict[str, JsonValue] = board
    for seg in segs[:-1]:
        child = cur.get(seg)
        if not isinstance(child, dict):
            child = {}
            cur[seg] = child
        cur = child
    cur[segs[-1]] = value


def try_get_path(board: Mapping[str, JsonValue], path: str) -> tuple[bool, JsonValue]:
    """按路径读取：返回 (存在, 值)；中间层非对象或末层缺失即不存在。"""
    segs = parse_path(path)
    cur: Mapping[str, JsonValue] = board
    for seg in segs[:-1]:
        child = cur.get(seg)
        if not isinstance(child, dict):
            return False, None
        cur = child
    if segs[-1] not in cur:
        return False, None
    return True, cur[segs[-1]]
