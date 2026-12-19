"""受限表达式解析器（REQ-EXE-081；设计 §6.9）。

文法（运算符优先级 or < and < not < primary）::

    expr       := or_expr
    or_expr    := and_expr ("or" and_expr)*
    and_expr   := not_expr ("and" not_expr)*
    not_expr   := "not" not_expr | primary
    primary    := "(" expr ")" | "exists" PATH | comparison
    comparison := operand OP operand
    operand    := PATH | NUMBER | STRING | "true" | "false" | "null"

路径段字符集 ``[A-Za-z0-9_-]``；未转义 ``.size`` 后缀为长度/键数运算
（``a.size`` 即 SizeOf），字段名确需 ``size`` 子字段时以 ``\\.`` 转义。
禁止函数调用与任意代码。解析失败抛 ValidationError（规则 7/14 通道，
由调用方归属具体规则）。
"""

import string
from enum import Enum
from typing import cast

from stepagent import JsonValue
from stepagent.dsl.errors import ValidationError
from stepagent.dsl.expr.ast import (
    And,
    Compare,
    CompareOp,
    Const,
    Exists,
    Expr,
    FieldRef,
    Not,
    Operand,
    Or,
    SizeOf,
)
from stepagent.dsl.path import parse_path

_PATH_CHARS = frozenset(string.ascii_letters + string.digits + "_-")
_KEYWORDS = ("and", "or", "not", "exists", "true", "false", "null")
_OPS = ("==", "!=", "<", "<=", ">", ">=")


class _Kind(Enum):
    PATH = "path"
    NUMBER = "number"
    STRING = "string"
    OP = "op"
    LPAREN = "lparen"
    RPAREN = "rparen"
    AND = "and"
    OR = "or"
    NOT = "not"
    EXISTS = "exists"
    CONST = "const"
    EOF = "eof"


def _syntax(text: str, pos: int, detail: str) -> ValidationError:
    return ValidationError(rule=0, message=f"表达式语法错误（位置 {pos}）: {detail}")


def _is_escaped_dot(text: str, dot_pos: int) -> bool:
    return dot_pos > 0 and text[dot_pos - 1] == "\\"


def _split_size(text: str) -> tuple[str, bool]:
    """剥离未转义 ``.size`` 后缀，返回 (路径文本, 是否 size 运算)。"""
    if text.endswith("size") and len(text) > 5:
        dot_pos = len(text) - 5
        if text[dot_pos] == "." and not _is_escaped_dot(text, dot_pos):
            return text[:dot_pos], True
    return text, False


def _scan_path(text: str, start: int) -> tuple[_Kind, str, int, int]:
    """扫描路径 token，返回 (kind, 原始文本, 结束位置, 起始位置)。"""
    i = start
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "\\":
            if i + 1 >= n or text[i + 1] != ".":
                raise _syntax(text, i, "反斜杠仅用于转义点号（\\.）")
            i += 2
            continue
        if ch in _PATH_CHARS or ch == ".":
            i += 1
            continue
        break
    raw = text[start:i]
    if raw in _KEYWORDS and "." not in raw:
        member = {
            "and": "AND",
            "or": "OR",
            "not": "NOT",
            "exists": "EXISTS",
            "true": "CONST",
            "false": "CONST",
            "null": "CONST",
        }[raw]
        return _Kind[member], raw, i, start
    return _Kind.PATH, raw, i, start


def _scan_number(text: str, start: int) -> tuple[JsonValue, int]:
    i = start
    n = len(text)
    if text[i] == "-":
        i += 1
        if i >= n or not text[i].isdigit():
            raise _syntax(text, start, "负号后必须是数字")
    while i < n and text[i].isdigit():
        i += 1
    is_float = False
    if i < n and text[i] == ".":
        if i + 1 >= n or not text[i + 1].isdigit():
            raise _syntax(text, i, "小数点后必须是数字")
        is_float = True
        i += 1
        while i < n and text[i].isdigit():
            i += 1
    if i < n and (text[i].isalpha() or text[i] == "_"):
        raise _syntax(text, i, "数字字面量后紧跟路径字符")
    raw = text[start:i]
    value: JsonValue = float(raw) if is_float else int(raw)
    return value, i


def _scan_string(text: str, start: int) -> tuple[str, int]:
    i = start + 1
    n = len(text)
    buf: list[str] = []
    while i < n:
        ch = text[i]
        if ch == '"':
            return "".join(buf), i + 1
        if ch == "\\":
            if i + 1 >= n or text[i + 1] not in ('"', "\\"):
                raise _syntax(text, i, '字符串转义仅支持 \\" 与 \\\\')
            buf.append(text[i + 1])
            i += 2
            continue
        if ch == "\n":
            raise _syntax(text, i, "字符串字面量内不允许换行")
        buf.append(ch)
        i += 1
    raise _syntax(text, start, "字符串字面量未闭合")


def _tokenize(text: str) -> list[tuple[_Kind, str, int, JsonValue]]:
    tokens: list[tuple[_Kind, str, int, JsonValue]] = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch in " \t\r\n":
            i += 1
            continue
        if ch == "(":
            tokens.append((_Kind.LPAREN, "(", i, None))
            i += 1
            continue
        if ch == ")":
            tokens.append((_Kind.RPAREN, ")", i, None))
            i += 1
            continue
        if ch == '"':
            str_value, end = _scan_string(text, i)
            tokens.append((_Kind.STRING, text[i:end], i, str_value))
            i = end
            continue
        if ch in "<>!=":
            two = text[i : i + 2]
            if two in ("==", "!=", "<=", ">="):
                tokens.append((_Kind.OP, two, i, None))
                i += 2
                continue
            if ch in "<>":
                tokens.append((_Kind.OP, ch, i, None))
                i += 1
                continue
            raise _syntax(text, i, "非法运算符（仅 == != < <= > >=）")
        if ch == "-" or ch.isdigit():
            num_value, end = _scan_number(text, i)
            tokens.append((_Kind.NUMBER, text[i:end], i, num_value))
            i = end
            continue
        if ch.isalpha() or ch == "_" or ch == "\\":
            kind, raw, end, start = _scan_path(text, i)
            const_value: JsonValue = None
            if kind is _Kind.CONST:
                const_value = {"true": True, "false": False, "null": None}[raw]
            tokens.append((kind, raw, start, const_value))
            i = end
            continue
        raise _syntax(text, i, f"非法字符 {ch!r}")
    tokens.append((_Kind.EOF, "", n, None))
    return tokens


class _Parser:
    def __init__(self, text: str, tokens: list[tuple[_Kind, str, int, JsonValue]]) -> None:
        self._text = text
        self._tokens = tokens
        self._pos = 0

    def _peek(self) -> tuple[_Kind, str, int, JsonValue]:
        return self._tokens[self._pos]

    def _next(self) -> tuple[_Kind, str, int, JsonValue]:
        tok = self._tokens[self._pos]
        self._pos += 1
        return tok

    def parse(self) -> Expr:
        expr = self._or_expr()
        kind, _, pos, _ = self._peek()
        if kind is not _Kind.EOF:
            raise _syntax(self._text, pos, "表达式后存在多余内容")
        return expr

    def _or_expr(self) -> Expr:
        left = self._and_expr()
        while self._peek()[0] is _Kind.OR:
            self._next()
            right = self._and_expr()
            left = Or(left, right)
        return left

    def _and_expr(self) -> Expr:
        left = self._not_expr()
        while self._peek()[0] is _Kind.AND:
            self._next()
            right = self._not_expr()
            left = And(left, right)
        return left

    def _not_expr(self) -> Expr:
        kind, _, _pos, _ = self._peek()
        if kind is _Kind.NOT:
            self._next()
            return Not(self._not_expr())
        return self._primary()

    def _primary(self) -> Expr:
        kind, _, pos, _ = self._peek()
        if kind is _Kind.LPAREN:
            self._next()
            expr = self._or_expr()
            kind2, _, pos2, _ = self._peek()
            if kind2 is not _Kind.RPAREN:
                raise _syntax(self._text, pos2, "括号未闭合")
            self._next()
            return expr
        if kind is _Kind.EXISTS:
            self._next()
            return self._exists_operand(pos)
        return self._comparison()

    def _exists_operand(self, exists_pos: int) -> Exists:
        kind, raw, pos, _ = self._next()
        if kind is not _Kind.PATH:
            raise _syntax(self._text, pos, "exists 后必须是字段路径")
        self._check_path(raw, pos)
        if _split_size(raw)[1]:
            raise _syntax(self._text, pos, "exists 的操作数不能是 .size 运算")
        return Exists(raw)

    def _check_path(self, raw: str, pos: int) -> None:
        try:
            parse_path(raw)
        except ValueError as exc:
            raise _syntax(self._text, pos, f"非法字段路径: {exc}") from exc

    def _comparison(self) -> Compare:
        left = self._operand()
        kind, raw, pos, _ = self._peek()
        if kind is not _Kind.OP:
            raise _syntax(self._text, pos, "裸操作数不是布尔表达式（需比较或 exists）")
        self._next()
        right = self._operand()
        return Compare(cast(CompareOp, raw), left, right)

    def _operand(self) -> Operand:
        kind, raw, pos, value = self._next()
        if kind is _Kind.NUMBER or kind is _Kind.STRING or kind is _Kind.CONST:
            return Const(value)
        if kind is _Kind.PATH:
            self._check_path(raw, pos)
            path, is_size = _split_size(raw)
            if is_size:
                if _split_size(path)[1]:
                    raise _syntax(self._text, pos, ".size 运算不能链式嵌套")
                return SizeOf(path)
            return FieldRef(raw)
        raise _syntax(self._text, pos, "期望操作数（字段路径/字面量）")


def parse_expr(text: str) -> Expr:
    """解析受限表达式文本为 AST；语法错误抛 ValidationError。"""
    tokens = _tokenize(text)
    return _Parser(text, tokens).parse()
