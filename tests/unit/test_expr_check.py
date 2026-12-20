"""表达式静态校验测试（任务 2.3；REQ-EXE-082 验收）。

引用字段 ⊆ reads、optional 子字段必须 exists 守卫（保守 optional 判定）、
守卫环境传播（and/or 短路语义）正反例。
"""

from stepagent import JsonValue
from stepagent.dsl.expr.check import ExprError, check_expr
from stepagent.dsl.expr.parse import parse_expr

SCHEMA_REQUIRED_X: JsonValue = {
    "type": "object",
    "required": ["x"],
    "properties": {"x": {"type": "string"}},
}
SCHEMA_OPTIONAL_X: JsonValue = {
    "type": "object",
    "properties": {"x": {"type": "string"}},
}
SCHEMA_ANYOF_DIVERGENT: JsonValue = {
    "type": "object",
    "anyOf": [
        {"type": "object", "required": ["x"], "properties": {"x": {"type": "string"}}},
        {"type": "object", "required": ["y"], "properties": {"y": {"type": "string"}}},
    ]
}
SCHEMA_ALLOF_REQUIRED_X: JsonValue = {
    "type": "object",
    "allOf": [{"type": "object", "required": ["x"], "properties": {"x": {"type": "string"}}}]
}
SCHEMA_NESTED_REQUIRED: JsonValue = {
    "type": "object",
    "required": ["x"],
    "properties": {"x": {"type": "object", "required": ["k"], "properties": {"k": {}}}},
}


def _errors(
    expr: str,
    reads: tuple[str, ...],
    schemas: dict[str, tuple[JsonValue, ...]] | None = None,
) -> tuple[ExprError, ...]:
    return check_expr(parse_expr(expr), reads, schemas or {})


class Test引用字段subseteq_reads:
    def test_精确声明挂载点免守卫(self) -> None:
        assert _errors("a == 1", ("a",), {"a": ({"type": "object"},)}) == ()

    def test_无schema信息精确声明也要求守卫(self) -> None:
        errors = _errors("a == 1", ("a",))
        assert len(errors) == 1
        assert "exists 守卫" in errors[0].message

    def test_未声明字段拒绝(self) -> None:
        errors = _errors("b == 1", ("a",))
        assert len(errors) == 1
        assert "未在 reads" in errors[0].message
        assert errors[0].path == "b"

    def test_声明祖先允许子路径引用(self) -> None:
        errors = _errors("a.x == 1", ("a",), {"a": (SCHEMA_REQUIRED_X,)})
        assert errors == ()

    def test_未声明祖先拒绝子路径(self) -> None:
        errors = _errors("a.x == 1", ("b",))
        assert len(errors) == 1
        assert errors[0].path == "a.x"

    def test_exists引用未声明字段拒绝(self) -> None:
        errors = _errors("exists b", ("a",))
        assert len(errors) == 1
        assert errors[0].path == "b"

    def test_转义路径声明匹配(self) -> None:
        assert _errors("a\\.b == 1", ("a\\.b",), {"a\\.b": ({"type": "object"},)}) == ()


class TestOptional守卫:
    def test_无schema信息保守要求守卫(self) -> None:
        errors = _errors("a.x == 1", ("a",))
        assert len(errors) == 1
        assert "exists 守卫" in errors[0].message

    def test_来源schema必写链免守卫(self) -> None:
        assert _errors("a.x == 1", ("a",), {"a": (SCHEMA_REQUIRED_X,)}) == ()

    def test_来源schema_optional要求守卫(self) -> None:
        errors = _errors("a.x == 1", ("a",), {"a": (SCHEMA_OPTIONAL_X,)})
        assert len(errors) == 1

    def test_多层必写链免守卫(self) -> None:
        assert _errors("a.x.k == 1", ("a",), {"a": (SCHEMA_NESTED_REQUIRED,)}) == ()

    def test_多层链中断要求守卫(self) -> None:
        schema: JsonValue = {
            "type": "object",
            "required": ["x"],
            "properties": {"x": {"type": "object", "properties": {"k": {}}}},
        }
        errors = _errors("a.x.k == 1", ("a",), {"a": (schema,)})
        assert len(errors) == 1

    def test_anyOf分支差异要求守卫(self) -> None:
        errors = _errors("a.x == 1", ("a",), {"a": (SCHEMA_ANYOF_DIVERGENT,)})
        assert len(errors) == 1

    def test_oneOf全分支必写免守卫(self) -> None:
        schema: JsonValue = {
            "type": "object",
            "oneOf": [
                {"type": "object", "required": ["x"], "properties": {"x": {}}},
                {"type": "object", "required": ["x"], "properties": {"x": {}}},
            ]
        }
        assert _errors("a.x == 1", ("a",), {"a": (schema,)}) == ()

    def test_allOf任一子项必写免守卫(self) -> None:
        assert _errors("a.x == 1", ("a",), {"a": (SCHEMA_ALLOF_REQUIRED_X,)}) == ()

    def test_多来源并集任一optional即要求守卫(self) -> None:
        errors = _errors(
            "a.x == 1", ("a",), {"a": (SCHEMA_REQUIRED_X, SCHEMA_OPTIONAL_X)}
        )
        assert len(errors) == 1

    def test_多来源并集全部必写免守卫(self) -> None:
        assert _errors(
            "a.x == 1", ("a",), {"a": (SCHEMA_REQUIRED_X, SCHEMA_NESTED_REQUIRED)}
        ) == ()

    def test_type数组含null保守要求守卫(self) -> None:
        schema: JsonValue = {
            "type": ["object", "null"],
            "required": ["x"],
            "properties": {"x": {}},
        }
        errors = _errors("a.x == 1", ("a",), {"a": (schema,)})
        assert len(errors) == 1
        assert "exists 守卫" in errors[0].message

    def test_type缺失保守要求守卫(self) -> None:
        schema: JsonValue = {"required": ["x"], "properties": {"x": {}}}
        errors = _errors("a.x == 1", ("a",), {"a": (schema,)})
        assert len(errors) == 1

    def test_type单元素object数组等同object(self) -> None:
        schema: JsonValue = {
            "type": ["object"],
            "required": ["x"],
            "properties": {"x": {}},
        }
        assert _errors("a.x == 1", ("a",), {"a": (schema,)}) == ()

    def test_ref无法解析保守要求守卫(self) -> None:
        schema: JsonValue = {"$ref": "#/$defs/x"}
        errors = _errors("a.x == 1", ("a",), {"a": (schema,)})
        assert len(errors) == 1

    def test_非object类型保守要求守卫(self) -> None:
        schema: JsonValue = {"type": "string"}
        errors = _errors("a.x == 1", ("a",), {"a": (schema,)})
        assert len(errors) == 1

    def test_size操作数同样受守卫约束(self) -> None:
        errors = _errors("a.x.size > 0", ("a",))
        assert len(errors) == 1
        assert errors[0].path == "a.x"

    def test_精确reads声明无schema仍要求守卫(self) -> None:
        errors = _errors("a.x == 1", ("a.x",))
        assert len(errors) == 1
        assert "exists 守卫" in errors[0].message

    def test_精确挂载来源免守卫(self) -> None:
        assert _errors("a.x == 1", ("a.x",), {"a.x": ({"type": "object"},)}) == ()

    def test_reads精确声明但来源schema_optional仍要求守卫(self) -> None:
        errors = _errors("a.x == 1", ("a.x",), {"a": (SCHEMA_OPTIONAL_X,)})
        assert len(errors) == 1
        assert "exists 守卫" in errors[0].message
        assert errors[0].path == "a.x"


class Test守卫环境传播:
    def test_exists守卫and右侧通过(self) -> None:
        assert _errors("exists a.x and a.x == 1", ("a",)) == ()

    def test_守卫在右侧不生效(self) -> None:
        errors = _errors("a.x == 1 and exists a.x", ("a",))
        assert len(errors) == 1
        assert errors[0].path == "a.x"

    def test_not_exists守卫or右侧通过(self) -> None:
        assert _errors("not exists a.x or a.x == 1", ("a",)) == ()

    def test_exists在or左侧不守卫右侧(self) -> None:
        errors = _errors("exists a.x or a.x == 1", ("a",))
        assert len(errors) == 1
        assert errors[0].path == "a.x"

    def test_exists祖先不守卫子路径(self) -> None:
        errors = _errors("exists a and a.x == 1", ("a",))
        assert len(errors) == 1
        assert errors[0].path == "a.x"

    def test_嵌套守卫链通过(self) -> None:
        assert _errors("exists a.x and (a.x == 1 or a.x == 2)", ("a",)) == ()

    def test_守卫后更深层子路径仍需守卫(self) -> None:
        errors = _errors("exists a.x and a.x.k == 1", ("a",))
        assert len(errors) == 1
        assert errors[0].path == "a.x.k"

    def test_比较结果守卫同侧字段(self) -> None:
        assert _errors("a == 1 and a == 2", ("a",), {"a": ({"type": "object"},)}) == ()

    def test_not翻转守卫方向(self) -> None:
        errors = _errors("not (exists a.x) and a.x == 1", ("a",))
        assert len(errors) == 1
        assert errors[0].path == "a.x"

    def test_括号内守卫不泄漏到括号外(self) -> None:
        errors = _errors("(exists a.x and a.x == 1) or a.x == 2", ("a",))
        assert len(errors) == 1
        assert errors[0].path == "a.x"
