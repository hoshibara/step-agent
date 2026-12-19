"""字段路径原语测试（任务 2.1；REQ-DSL-002/003 验收）。

相同/祖先/后代/无关四类路径组合判定逐项正确。
"""

import pytest

from stepagent.dsl.path import is_ancestor, parse_path


class TestParsePath:
    def test_普通多段路径(self) -> None:
        assert parse_path("verdict.confidence") == ("verdict", "confidence")

    def test_单段路径(self) -> None:
        assert parse_path("request") == ("request",)

    def test_三层路径(self) -> None:
        assert parse_path("a.b.c") == ("a", "b", "c")

    def test_转义点还原为字段名(self) -> None:
        assert parse_path("a\\.b.c") == ("a.b", "c")

    def test_转义点独立成段(self) -> None:
        assert parse_path("x\\.y") == ("x.y",)

    def test_转义不改变段数(self) -> None:
        assert parse_path("msg\\.body") == ("msg.body",)

    @pytest.mark.parametrize(
        "bad",
        ["", ".a", "a.", "a..b", "..", "a\\", "a\\b", "\\a"],
    )
    def test_非法路径抛ValueError(self, bad: str) -> None:
        with pytest.raises(ValueError):
            parse_path(bad)


class TestIsAncestor:
    def test_相同路径为真(self) -> None:
        assert is_ancestor("verdict", "verdict") is True
        assert is_ancestor("a.b", "a.b") is True

    def test_祖先后代关系为真(self) -> None:
        assert is_ancestor("verdict", "verdict.confidence") is True
        assert is_ancestor("a", "a.b.c") is True

    def test_后代对祖先为假(self) -> None:
        assert is_ancestor("verdict.confidence", "verdict") is False
        assert is_ancestor("a.b.c", "a") is False

    def test_无关路径为假(self) -> None:
        assert is_ancestor("a", "b") is False
        assert is_ancestor("a.b", "c.b") is False

    def test_字符前缀不构成段前缀(self) -> None:
        assert is_ancestor("ver", "verdict") is False
        assert is_ancestor("a", "ab") is False

    def test_转义段与未转义段互不匹配(self) -> None:
        assert is_ancestor("a\\.b", "a.b") is False
        assert is_ancestor("a\\.b", "a\\.b.c") is True
        assert is_ancestor("a", "a\\.b") is False

    def test_空串非法抛ValueError(self) -> None:
        with pytest.raises(ValueError):
            is_ancestor("", "a")
        with pytest.raises(ValueError):
            is_ancestor("a", "")
