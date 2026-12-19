"""表达式求值器测试（任务 2.3；REQ-EXE-081 验收）。

求值语义（exists/比较/.size/and/or/not/短路）+ 传入未校验 AST 的防御断言。
"""

import pytest

from stepagent import JsonValue
from stepagent.dsl.expr.eval import ExprEvalError, Snapshot, eval_expr
from stepagent.dsl.expr.parse import parse_expr


def _eval(expr: str, snapshot: dict[str, JsonValue]) -> bool:
    result = eval_expr(parse_expr(expr), snapshot)
    assert isinstance(result, bool)
    return result


class Test字段取值与比较:
    def test_数值比较(self) -> None:
        assert _eval("verdict.confidence < 0.7", {"verdict": {"confidence": 0.5}}) is True
        assert _eval("verdict.confidence < 0.7", {"verdict": {"confidence": 0.8}}) is False

    def test_六种运算符(self) -> None:
        snap: dict[str, JsonValue] = {"a": 2}
        assert _eval("a == 2", snap) is True
        assert _eval("a != 2", snap) is False
        assert _eval("a < 3", snap) is True
        assert _eval("a <= 2", snap) is True
        assert _eval("a > 1", snap) is True
        assert _eval("a >= 3", snap) is False

    def test_字符串相等(self) -> None:
        assert _eval('status == "open"', {"status": "open"}) is True
        assert _eval('status == "open"', {"status": "closed"}) is False

    def test_null相等语义(self) -> None:
        assert _eval("f == null", {"f": None}) is True
        assert _eval("f == null", {"f": 1}) is False

    def test_已写入null与缺失不等价(self) -> None:
        assert _eval("exists f", {"f": None}) is True
        assert _eval("exists f", {}) is False

    def test_bool与数值不相等(self) -> None:
        assert _eval("f == 1", {"f": True}) is False
        assert _eval("f == true", {"f": True}) is True
        assert _eval("f == 1", {"f": 1}) is True

    def test_int与float数值互通(self) -> None:
        assert _eval("f == 1.0", {"f": 1}) is True
        assert _eval("f < 1.5", {"f": 1}) is True

    def test_有序比较类型不匹配为False(self) -> None:
        assert _eval("f < 2", {"f": "abc"}) is False
        assert _eval("f < 2", {"f": True}) is False
        assert _eval("f < 2", {"f": None}) is False

    def test_深比较对象与数组(self) -> None:
        assert _eval("f == g", {"f": {"x": [1, 2]}, "g": {"x": [1, 2]}}) is True
        assert _eval("f == g", {"f": {"x": [1, 2]}, "g": {"x": [2, 1]}}) is False
        assert _eval("f != g", {"f": [1], "g": [1, 2]}) is True


class TestSize运算:
    def test_数组长度(self) -> None:
        assert _eval("duplicates.size > 0", {"duplicates": [1, 2]}) is True
        assert _eval("duplicates.size > 0", {"duplicates": []}) is False

    def test_字符串长度(self) -> None:
        assert _eval("name.size == 3", {"name": "abc"}) is True

    def test_对象键数(self) -> None:
        assert _eval("obj.size == 2", {"obj": {"x": 1, "y": 2}}) is True

    def test_size与size比较(self) -> None:
        assert _eval("a.size >= b.size", {"a": [1, 2], "b": [1]}) is True


class TestExists与逻辑:
    def test_exists子路径(self) -> None:
        assert _eval("exists a.x", {"a": {"x": 1}}) is True
        assert _eval("exists a.x", {"a": {}}) is False

    def test_exists祖先缺失返回False不抛异常(self) -> None:
        assert _eval("exists a.x", {}) is False

    def test_exists中间非对象返回False(self) -> None:
        assert _eval("exists a.x", {"a": "str"}) is False

    def test_and_or_not(self) -> None:
        snap: dict[str, JsonValue] = {"a": 1, "b": 2}
        assert _eval("a == 1 and b == 2", snap) is True
        assert _eval("a == 1 and b == 3", snap) is False
        assert _eval("a == 9 or b == 2", snap) is True
        assert _eval("a == 9 or b == 9", snap) is False
        assert _eval("not a == 1", snap) is False

    def test_短路求值_守卫模式(self) -> None:
        assert _eval("exists a.x and a.x == 1", {"a": {}}) is False

    def test_短路求值_or模式(self) -> None:
        assert _eval("not exists a.x or a.x == 1", {"a": {}}) is True

    def test_嵌套路径取值(self) -> None:
        assert _eval("a.b.c == 1", {"a": {"b": {"c": 1}}}) is True


class Test防御断言:
    def test_未守卫引用缺失路径抛防御异常(self) -> None:
        with pytest.raises(ExprEvalError):
            eval_expr(parse_expr("a.x == 1"), {"a": {}})

    def test_未声明字段缺失抛防御异常(self) -> None:
        with pytest.raises(ExprEvalError):
            eval_expr(parse_expr("a == 1"), {})

    def test_size作用于非集合抛防御异常(self) -> None:
        with pytest.raises(ExprEvalError):
            eval_expr(parse_expr("a.size > 0"), {"a": 1})

    def test_防御异常携带路径信息(self) -> None:
        with pytest.raises(ExprEvalError) as exc_info:
            eval_expr(parse_expr("a.x == 1"), {})
        assert "a.x" in str(exc_info.value)


class Test纯函数性:
    def test_求值不修改快照(self) -> None:
        snapshot: dict[str, JsonValue] = {"a": {"x": 1}}
        _eval("a.x == 1", snapshot)
        assert snapshot == {"a": {"x": 1}}

    def test_同输入同输出(self) -> None:
        snap: dict[str, JsonValue] = {"a": [1, 2]}
        assert _eval("a.size > 1", snap) == _eval("a.size > 1", snap)


class TestSnapshot类型:
    def test_接受Mapping快照(self) -> None:
        snap: Snapshot = {"a": 1}
        assert eval_expr(parse_expr("a == 1"), snap) is True
