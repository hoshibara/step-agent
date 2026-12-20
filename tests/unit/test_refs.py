"""impl 引用解析测试（任务 2.5；REQ-DSL-005 验收）。

各 scheme 合法/非法引用解析正反例、scheme 断言、存在性检查。
"""

import pytest

from stepagent.dsl.errors import ValidationError
from stepagent.dsl.refs import Ref, check_registered, parse_ref, parse_ref_as


class TestParseRef合法:
    @pytest.mark.parametrize(
        "uri",
        [
            "schema://incoming-msg",
            "template://reply.md",
            "prompt://judge-root-cause",
            "model://default",
            "channel://wecom",
            "api://ticket/search-dup",
            "role://support-lead",
            "event://webhook",
            "cron://daily",
        ],
    )
    def test_URI_scheme分派(self, uri: str) -> None:
        scheme, _, name = uri.partition("://")
        ref = parse_ref(uri)
        assert ref == Ref(scheme=scheme, name=name)  # type: ignore[arg-type]

    def test_脚本路径解析为file(self) -> None:
        assert parse_ref("scripts/validate.py") == Ref(scheme="file", name="scripts/validate.py")

    def test_深层脚本路径(self) -> None:
        assert parse_ref("tools/sub/run.sh") == Ref(scheme="file", name="tools/sub/run.sh")


class TestParseRef非法:
    @pytest.mark.parametrize(
        "uri",
        [
            "",
            "   ",
            " schema://x",
            "schema://x ",
            "unknown://x",
            "schema://",
            "schema://a b",
            "/abs/path.py",
            "scripts/",
            "scripts//a.py",
            "scripts/../etc/passwd",
            "a/..",
        ],
    )
    def test_格式非法抛ValidationError(self, uri: str) -> None:
        with pytest.raises(ValidationError):
            parse_ref(uri)

    def test_错误引用规则14(self) -> None:
        with pytest.raises(ValidationError) as exc_info:
            parse_ref("unknown://x")
        assert exc_info.value.rule == 14


class TestScheme断言:
    def test_允许集合通过(self) -> None:
        ref = parse_ref_as("channel://wecom", ("channel", "event", "cron"))
        assert ref.scheme == "channel"

    def test_不允许scheme拒绝(self) -> None:
        with pytest.raises(ValidationError):
            parse_ref_as("schema://x", ("channel",))

    def test_ingress渠道三scheme(self) -> None:
        for uri in ("channel://wecom", "event://webhook", "cron://daily"):
            parse_ref_as(uri, ("channel", "event", "cron"))


class Test存在性检查:
    def test_全部注册返回空(self) -> None:
        index = {"schema": {"incoming-msg", "verdict"}, "channel": {"wecom"}}
        refs = (
            Ref("schema", "incoming-msg"),
            Ref("channel", "wecom"),
        )
        assert check_registered(refs, index) == ()

    def test_未注册引用被返回(self) -> None:
        index = {"schema": {"incoming-msg"}}
        refs = (Ref("schema", "missing"), Ref("channel", "wecom"))
        missing = check_registered(refs, index)
        assert missing == (Ref("schema", "missing"), Ref("channel", "wecom"))

    def test_空索引全部缺失(self) -> None:
        refs = (Ref("schema", "x"),)
        assert check_registered(refs, {}) == (Ref("schema", "x"),)
