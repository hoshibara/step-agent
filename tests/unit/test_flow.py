"""Flow/Node 领域模型测试（任务 2.4；REQ-DSL-004/007/008 验收）。

全部 frozen、八类型 impl 变体字段表、annotations 开放字典、version 内容寻址。
"""

import dataclasses

import pytest

from stepagent import JsonValue
from stepagent.dsl.flow import (
    ApiImpl,
    Branch,
    EgressImpl,
    Flow,
    IngressImpl,
    JudgeHumanImpl,
    JudgeModelImpl,
    Node,
    Policy,
    PolicySetting,
    ScriptImpl,
    TemplateImpl,
    WaitImpl,
)


def _policy() -> Policy:
    return Policy(
        ai_nodes_max=PolicySetting(1, "hard"),
        stage_lint=PolicySetting("five_stage", "soft"),
        human_sla_default=PolicySetting(3600, "hard"),
    )


class TestFrozen模型:
    def test_node_frozen(self) -> None:
        node = Node(id="n", type="SCRIPT", title="t")
        with pytest.raises(dataclasses.FrozenInstanceError):
            node.id = "x"  # type: ignore[misc]

    def test_flow_frozen(self) -> None:
        flow = Flow(nodes=(), policy=_policy())
        with pytest.raises(dataclasses.FrozenInstanceError):
            flow.nodes = (Node(id="n", type="SCRIPT", title="t"),)  # type: ignore[misc]

    def test_impl变体frozen(self) -> None:
        impl = ScriptImpl(runtime="python", entry="scripts/a.py")
        with pytest.raises(dataclasses.FrozenInstanceError):
            impl.runtime = "shell"  # type: ignore[misc]

    def test_policy_frozen(self) -> None:
        policy = _policy()
        with pytest.raises(dataclasses.FrozenInstanceError):
            policy.ai_nodes_max = PolicySetting(2, "hard")  # type: ignore[misc]


class Test八类型impl变体:
    def test_ingress_impl(self) -> None:
        impl = IngressImpl(
            channel="channel://wecom",
            input_schema="schema://incoming-msg",
            mapping={"msg.body": "request.text"},
            dedup_key="msg.id",
        )
        assert impl.dedup_key == "msg.id"

    def test_ingress_impl_可选字段缺省(self) -> None:
        impl = IngressImpl(
            channel="channel://wecom", input_schema="schema://s", mapping={}
        )
        assert impl.dedup_key is None

    def test_egress_impl(self) -> None:
        impl = EgressImpl(
            channel="channel://wecom", template="template://r.md", target="request.sender"
        )
        assert impl.target == "request.sender"

    def test_wait_impl(self) -> None:
        impl = WaitImpl(
            channel="channel://wecom",
            question_schema="schema://q",
            reply_schema="schema://r",
            sla_seconds=86400,
            on_timeout="judge_low_info",
        )
        assert impl.sla_seconds == 86400

    def test_api_impl(self) -> None:
        impl = ApiImpl(
            endpoint="api://ticket/search-dup",
            method="GET",
            response_schema="schema://dup-search-resp",
            response_mapping={"items": "duplicates"},
            params={"key": "request.text"},
        )
        assert impl.idempotency_key is None

    def test_script_impl(self) -> None:
        impl = ScriptImpl(
            runtime="python",
            entry="scripts/validate.py",
            args={"text": "request.text"},
            env_whitelist=("LANG",),
        )
        assert impl.env_whitelist == ("LANG",)

    def test_template_impl(self) -> None:
        impl = TemplateImpl(template="template://ticket.md", engine="mustache", strict=True)
        assert impl.strict is True

    def test_judge_model_impl(self) -> None:
        impl = JudgeModelImpl(
            backend="model",
            prompt="prompt://judge-root-cause",
            model="model://default",
            output_schema="schema://verdict",
            temperature=0,
            max_tokens=800,
        )
        assert impl.temperature == 0

    def test_judge_human_impl(self) -> None:
        impl = JudgeHumanImpl(
            backend="human",
            assignee="role://support-lead",
            task_schema="schema://review-task",
            decision_schema="schema://verdict",
            on_timeout="egress_timeout",
            sla_seconds=3600,
        )
        assert impl.sla_seconds == 3600

    def test_router无impl(self) -> None:
        node = Node(
            id="dup_router",
            type="ROUTER",
            title="重复?",
            reads=("duplicates",),
            branches=(Branch(when="duplicates.size > 0", to="egress_dup"),),
            default_to="fetch_history",
        )
        assert node.impl is None
        assert node.default_to == "fetch_history"


class TestNode默认值:
    def test_可选字段缺省(self) -> None:
        node = Node(id="n", type="SCRIPT", title="t")
        assert node.stage is None
        assert node.reads == ()
        assert node.writes == ()
        assert node.timeout is None
        assert node.retry is None
        assert node.idempotent is None
        assert node.on_failure is None
        assert node.branches == ()
        assert node.default_to is None
        assert node.annotations == {}

    def test_annotations开放字典(self) -> None:
        annotations: dict[str, JsonValue] = {"owner": "team-a", "priority": "P1"}
        node = Node(id="n", type="SCRIPT", title="t", annotations=annotations)
        assert node.annotations["owner"] == "team-a"


class TestFlow版本:
    def test_同内容同版本(self) -> None:
        flow_a = Flow(nodes=(), policy=_policy(), canonical_json='{"nodes":[]}')
        flow_b = Flow(nodes=(), policy=_policy(), canonical_json='{"nodes":[]}')
        assert flow_a.version() == flow_b.version()

    def test_异内容异版本(self) -> None:
        flow_a = Flow(nodes=(), policy=_policy(), canonical_json='{"nodes":[]}')
        flow_b = Flow(nodes=(), policy=_policy(), canonical_json='{"nodes":[1]}')
        assert flow_a.version() != flow_b.version()

    def test_版本为sha256十六进制(self) -> None:
        flow = Flow(nodes=(), policy=_policy(), canonical_json="x")
        version = flow.version()
        assert len(version) == 64
        int(version, 16)

    def test_meta开放字典透传(self) -> None:
        meta: dict[str, JsonValue] = {"recipe": {"kind": "ticket"}, "unknown_key": 1}
        flow = Flow(nodes=(), policy=_policy(), meta=meta)
        assert flow.meta == meta
