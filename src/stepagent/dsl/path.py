"""字段路径原语（REQ-DSL-002/003；设计 §3.1 字段路径规范）。

黑板字段以点分路径寻址（如 ``verdict.confidence``）；字段名含点时以反斜杠
转义（``a\\.b`` 表示单段字段名 ``a.b``）。前缀匹配 ``is_ancestor`` 是全项目
高频原语——就绪判定、上游来源、写入区域重叠全部依赖它。
"""

from typing import NewType

PathSegment = NewType("PathSegment", str)


def parse_path(path: str) -> tuple[PathSegment, ...]:
    """点分路径解析为段序列，``\\.`` 转义还原为字段名中的字面点。

    纯函数。非法路径（空串、空段、首尾点号、孤立反斜杠、反斜杠后非点）
    抛 ``ValueError``，由调用方映射为结构错误。
    """
    if not path:
        raise ValueError("路径为空字符串")
    segments: list[PathSegment] = []
    buf: list[str] = []
    i = 0
    n = len(path)
    while i < n:
        ch = path[i]
        if ch == "\\":
            if i + 1 >= n:
                raise ValueError(f"路径以孤立反斜杠结尾: {path!r}")
            if path[i + 1] != ".":
                raise ValueError(f"反斜杠仅用于转义点号（\\.）: {path!r}")
            buf.append(".")
            i += 2
            continue
        if ch == ".":
            if not buf:
                raise ValueError(f"路径存在空段: {path!r}")
            segments.append(PathSegment("".join(buf)))
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    if not buf:
        raise ValueError(f"路径以点号结尾: {path!r}")
    segments.append(PathSegment("".join(buf)))
    return tuple(segments)


def is_ancestor(a: str, b: str) -> bool:
    """前缀匹配：``a == b`` 或 ``a`` 为 ``b`` 的路径前缀（按段，非字符前缀）。

    纯函数；非法路径抛 ``ValueError``（同 ``parse_path``）。
    """
    seg_a = parse_path(a)
    seg_b = parse_path(b)
    if len(seg_a) > len(seg_b):
        return False
    return seg_a == seg_b[: len(seg_a)]
