"""表达式解析器测试（任务 2.2；REQ-EXE-081 验收）。

合法表达式全集 + 非法语法被拒；解析产物为 frozen 不可变 AST。
"""

import dataclasses

import pytest

from stepagent.dsl.errors import ValidationError
from stepagent.dsl.expr.ast import And, Compare, Const, Exists, FieldRef, Not, Or, SizeOf
from stepagent.dsl.expr.parse import parse_expr


class Test合法表达式:
    def test_字段比较整数(self) -> None:
        assert parse_expr("duplicates.size > 0") == Compare(
            ">", SizeOf("duplicates"), Const(0)
        )

    def test_字段路径比较浮点(self) -> None:
        assert parse_expr("verdict.confidence < 0.7") == Compare(
            "<", FieldRef("verdict.confidence"), Const(0.7)
        )

    @pytest.mark.parametrize(
        "op",
        ["==", "!=", "<", "<=", ">", ">="],
    )
    def test_六种比较运算符(self, op: str) -> None:
        ast = parse_expr(f"a {op} 1")
        assert isinstance(ast, Compare)
        assert ast.op == op

    def test_exists(self) -> None:
        assert parse_expr("exists verdict.confidence") == Exists("verdict.confidence")

    def test_exists_转义路径(self) -> None:
        assert parse_expr("exists a\\.b") == Exists("a\\.b")

    def test_字符串字面量(self) -> None:
        assert parse_expr('status == "open"') == Compare(
            "==", FieldRef("status"), Const("open")
        )

    def test_字符串转义(self) -> None:
        assert parse_expr('status == "a\\"b"') == Compare(
            "==", FieldRef("status"), Const('a"b')
        )

    def test_布尔与null字面量(self) -> None:
        assert parse_expr("flag == true") == Compare("==", FieldRef("flag"), Const(True))
        assert parse_expr("flag == false") == Compare(
            "==", FieldRef("flag"), Const(False)
        )
        assert parse_expr("flag == null") == Compare("==", FieldRef("flag"), Const(None))

    def test_负数字面量(self) -> None:
        assert parse_expr("delta < -1") == Compare("<", FieldRef("delta"), Const(-1))

    def test_and_or_not组合(self) -> None:
        assert parse_expr("a == 1 and b == 2") == And(
            Compare("==", FieldRef("a"), Const(1)),
            Compare("==", FieldRef("b"), Const(2)),
        )
        assert parse_expr("a == 1 or b == 2") == Or(
            Compare("==", FieldRef("a"), Const(1)),
            Compare("==", FieldRef("b"), Const(2)),
        )
        assert parse_expr("not a == 1") == Not(Compare("==", FieldRef("a"), Const(1)))

    def test_优先级_括号覆盖(self) -> None:
        assert parse_expr("a == 1 or b == 2 and c == 3") == Or(
            Compare("==", FieldRef("a"), Const(1)),
            And(
                Compare("==", FieldRef("b"), Const(2)),
                Compare("==", FieldRef("c"), Const(3)),
            ),
        )
        assert parse_expr("(a == 1 or b == 2) and c == 3") == And(
            Or(
                Compare("==", FieldRef("a"), Const(1)),
                Compare("==", FieldRef("b"), Const(2)),
            ),
            Compare("==", FieldRef("c"), Const(3)),
        )

    def test_嵌套not与守卫模式(self) -> None:
        ast = parse_expr("not (exists a.x or a.x == 1)")
        assert isinstance(ast, Not)

    def test_转义点路径引用(self) -> None:
        assert parse_expr("a\\.b == 1") == Compare("==", FieldRef("a\\.b"), Const(1))

    def test_字段名size需转义(self) -> None:
        assert parse_expr("a\\.size == 1") == Compare("==", FieldRef("a\\.size"), Const(1))

    def test_顶层字段名为size(self) -> None:
        assert parse_expr("size == 1") == Compare("==", FieldRef("size"), Const(1))

    def test_两字段比较(self) -> None:
        assert parse_expr("a == b") == Compare("==", FieldRef("a"), FieldRef("b"))

    def test_size与字段比较(self) -> None:
        assert parse_expr("a.size >= b.size") == Compare(
            ">=", SizeOf("a"), SizeOf("b")
        )

    def test_空白容忍(self) -> None:
        assert parse_expr("  a == 1  and   b == 2 ") == And(
            Compare("==", FieldRef("a"), Const(1)),
            Compare("==", FieldRef("b"), Const(2)),
        )

    def test_连字符字段名(self) -> None:
        assert parse_expr("ticket-id == 1") == Compare(
            "==", FieldRef("ticket-id"), Const(1)
        )


class Test非法表达式:
    @pytest.mark.parametrize(
        "text",
        [
            "",
            "   ",
            "foo(a) == 1",
            "a + b == 1",
            "a",
            "a.size",
            "== 1",
            "a ==",
            "a == ",
            "a == 1 and",
            "and a == 1",
            "(a == 1",
            "a == 1)",
            "exists",
            "exists 1",
            'exists "x"',
            "a.size.size == 1",
            "a == 1 extra",
            "a ! 1",
            "a = 1",
            "1abc == 1",
            "a == 1e3",
            '"unclosed == 1',
            "a\\b == 1",
            "a. == 1",
            "not",
            "a == 1 and and b == 2",
        ],
    )
    def test_语法错误抛ValidationError(self, text: str) -> None:
        with pytest.raises(ValidationError) as exc_info:
            parse_expr(text)
        assert "表达式语法错误" in exc_info.value.message

    def test_错误为hard且无节点id(self) -> None:
        with pytest.raises(ValidationError) as exc_info:
            parse_expr("a ==")
        assert exc_info.value.severity == "hard"
        assert exc_info.value.node_id is None


class TestAST不可变:
    def test_解析产物frozen(self) -> None:
        ast = parse_expr("a == 1")
        assert isinstance(ast, Compare)
        with pytest.raises(dataclasses.FrozenInstanceError):
            ast.left = FieldRef("b")  # type: ignore[misc]

    def test_嵌套节点frozen(self) -> None:
        ast = parse_expr("a == 1 and b == 2")
        assert isinstance(ast, And)
        assert isinstance(ast.left, Compare)
        with pytest.raises(dataclasses.FrozenInstanceError):
            ast.left.op = "!="  # type: ignore[misc]
