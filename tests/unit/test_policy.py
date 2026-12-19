"""策略装载与 severity 测试（任务 2.6；REQ-DSL-006/REQ-DFX-014 验收）。

默认值、标量/对象双形态覆盖、severity 枚举、非法值拒绝、未识别键透传。
"""


from stepagent import JsonValue
from stepagent.dsl.flow import PolicySetting
from stepagent.dsl.policy import DEFAULT_POLICY, parse_policy


def _meta(policy: JsonValue | None = None, **extra: JsonValue) -> dict[str, JsonValue]:
    meta: dict[str, JsonValue] = dict(extra)
    if policy is not None:
        meta["policy"] = policy
    return meta


class Test框架默认:
    def test_默认值三键(self) -> None:
        assert DEFAULT_POLICY.ai_nodes_max == PolicySetting(1, "hard")
        assert DEFAULT_POLICY.stage_lint == PolicySetting("five_stage", "soft")
        assert DEFAULT_POLICY.human_sla_default == PolicySetting(3600, "hard")

    def test_meta无policy键用默认(self) -> None:
        policy, errors = parse_policy({})
        assert policy == DEFAULT_POLICY
        assert errors == ()

    def test_meta其他键不影响默认(self) -> None:
        policy, errors = parse_policy(_meta(recipe={"kind": "ticket"}))
        assert policy == DEFAULT_POLICY
        assert errors == ()


class Test标量形态:
    def test_标量覆盖视为hard(self) -> None:
        policy, errors = parse_policy(_meta({"ai_nodes_max": 3}))
        assert policy.ai_nodes_max == PolicySetting(3, "hard")
        assert errors == ()

    def test_标量覆盖stage_lint亦为hard(self) -> None:
        policy, errors = parse_policy(_meta({"stage_lint": "off"}))
        assert policy.stage_lint == PolicySetting("off", "hard")
        assert errors == ()

    def test_部分覆盖其余默认(self) -> None:
        policy, errors = parse_policy(_meta({"human_sla_default": 7200}))
        assert policy.human_sla_default == PolicySetting(7200, "hard")
        assert policy.ai_nodes_max == DEFAULT_POLICY.ai_nodes_max
        assert policy.stage_lint == DEFAULT_POLICY.stage_lint
        assert errors == ()


class Test对象形态:
    def test_对象形态显式severity(self) -> None:
        policy, errors = parse_policy(
            _meta({"stage_lint": {"value": "five_stage", "severity": "soft"}})
        )
        assert policy.stage_lint == PolicySetting("five_stage", "soft")
        assert errors == ()

    def test_对象形态缺severity取hard(self) -> None:
        policy, errors = parse_policy(_meta({"ai_nodes_max": {"value": 2}}))
        assert policy.ai_nodes_max == PolicySetting(2, "hard")
        assert errors == ()

    def test_对象形态覆盖为soft(self) -> None:
        policy, errors = parse_policy(
            _meta({"ai_nodes_max": {"value": 5, "severity": "soft"}})
        )
        assert policy.ai_nodes_max == PolicySetting(5, "soft")
        assert errors == ()

    def test_对象形态多余键透传不校验(self) -> None:
        policy, errors = parse_policy(
            _meta({"ai_nodes_max": {"value": 2, "severity": "soft", "note": "x"}})
        )
        assert policy.ai_nodes_max == PolicySetting(2, "soft")
        assert errors == ()


class Test非法值拒绝:
    def test_policy非对象(self) -> None:
        policy, errors = parse_policy(_meta(3))
        assert policy == DEFAULT_POLICY
        assert len(errors) == 1
        assert "meta.policy 必须为对象" in errors[0].message

    def test_ai_nodes_max类型错(self) -> None:
        for bad in ("2", True, 1.5, -1):
            policy, errors = parse_policy(_meta({"ai_nodes_max": bad}))
            assert policy.ai_nodes_max == DEFAULT_POLICY.ai_nodes_max
            assert len(errors) == 1

    def test_stage_lint类型错(self) -> None:
        for bad in (3, True, ""):
            policy, errors = parse_policy(_meta({"stage_lint": bad}))
            assert policy.stage_lint == DEFAULT_POLICY.stage_lint
            assert len(errors) == 1

    def test_human_sla非正整数(self) -> None:
        for bad in (0, -60, "3600", True):
            policy, errors = parse_policy(_meta({"human_sla_default": bad}))
            assert policy.human_sla_default == DEFAULT_POLICY.human_sla_default
            assert len(errors) == 1

    def test_对象形态缺value(self) -> None:
        policy, errors = parse_policy(_meta({"ai_nodes_max": {"severity": "soft"}}))
        assert policy.ai_nodes_max == DEFAULT_POLICY.ai_nodes_max
        assert len(errors) == 1
        assert "缺少 value" in errors[0].message

    def test_severity非法枚举(self) -> None:
        policy, errors = parse_policy(
            _meta({"ai_nodes_max": {"value": 2, "severity": "medium"}})
        )
        assert policy.ai_nodes_max == DEFAULT_POLICY.ai_nodes_max
        assert len(errors) == 1
        assert "hard|soft" in errors[0].message

    def test_多项非法全部报告(self) -> None:
        policy, errors = parse_policy(
            _meta({"ai_nodes_max": "x", "stage_lint": 3, "human_sla_default": 0})
        )
        assert policy == DEFAULT_POLICY
        assert len(errors) == 3


class Test未识别键透传:
    def test_policy内未识别策略名不校验(self) -> None:
        policy, errors = parse_policy(_meta({"ai_nodes_maks": 5, "future_key": "x"}))
        assert policy == DEFAULT_POLICY
        assert errors == ()

    def test_策略是数据而非代码分支(self) -> None:
        policy, _ = parse_policy(_meta({"stage_lint": "custom_ruleset"}))
        assert policy.stage_lint.value == "custom_ruleset"
