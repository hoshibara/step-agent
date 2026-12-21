"""edges 与推导图一致性测试（任务 12.4；REQ-CVS-005、REQ-COL-065）。

M5 验收核心：画布 edges 与推导图一致——期望全集由设计 §3.1 语义
（数据依赖 = reads→上游 writes 前缀匹配；控制引用 = on_failure /
branches / default_to / on_timeout）对多类型 Flow **手工展开**，并以
目标节点视角的独立重算交叉验证；retry 角标正确渲染（节点声明次数）；
零调度参与——纯函数、零副作用、不写任何状态（REQ-CVS-004）。
"""

import dataclasses

from stepagent.canvas.derive import Edge, derive_edges
from stepagent.canvas.render import render
from stepagent.canvas.runtime import RuntimeView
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
from stepagent.dsl.path import is_ancestor


def _policy() -> Policy:
    return Policy(
        ai_nodes_max=PolicySetting(1, "hard"),
        stage_lint=PolicySetting("five_stage", "soft"),
        human_sla_default=PolicySetting(3600, "hard"),
    )


_NODES: tuple[Node, ...] = (
    Node(
        id="ingress",
        type="IO_INGRESS",
        title="接单",
        writes=("request",),
        impl=IngressImpl(
            channel="channel://wecom",
            input_schema="schema://incoming-msg",
            mapping={"msg.body": "request.text"},
        ),
    ),
    Node(
        id="enrich",
        type="SCRIPT",
        title="补全上下文",
        reads=("request",),
        writes=("enriched",),
        on_failure="egress_error",
        impl=ScriptImpl(runtime="python", entry="scripts/enrich.py"),
    ),
    Node(
        id="judge",
        type="JUDGE",
        title="定位问题原因",
        reads=("enriched",),
        writes=("verdict",),
        retry=2,
        on_failure="egress_error",
        impl=JudgeModelImpl(
            backend="model",
            prompt="prompt://judge-root-cause",
            model="model://default",
            output_schema="schema://verdict",
        ),
    ),
    Node(
        id="human_review",
        type="JUDGE",
        title="人工复核",
        reads=("verdict",),
        writes=("verdict_final",),
        on_failure="egress_error",
        impl=JudgeHumanImpl(
            backend="human",
            assignee="role://support-lead",
            task_schema="schema://review-task",
            decision_schema="schema://verdict",
            sla_seconds=3600,
            on_timeout="egress_timeout",
        ),
    ),
    Node(
        id="route",
        type="ROUTER",
        title="分流",
        reads=("verdict_final.confidence",),
        branches=(
            Branch(when="verdict_final.confidence < 0.7", to="wait_clarify"),
            Branch(when="verdict_final.confidence >= 0.99", to="notify"),
        ),
        default_to="render_summary",
    ),
    Node(
        id="wait_clarify",
        type="IO_WAIT",
        title="澄清追问",
        reads=("request",),
        writes=("clarification",),
        on_failure="egress_error",
        impl=WaitImpl(
            channel="channel://wecom",
            question_schema="schema://clarify-q",
            reply_schema="schema://clarify-a",
            sla_seconds=3600,
            on_timeout="egress_timeout",
        ),
    ),
    Node(
        id="notify",
        type="API",
        title="自动回执",
        reads=("clarification",),
        writes=("notified",),
        on_failure="egress_error",
        impl=ApiImpl(
            endpoint="api://notify",
            method="POST",
            response_schema="schema://ack",
            response_mapping={},
            idempotency_key="request.sender",
        ),
    ),
    Node(
        id="render_summary",
        type="TEMPLATE",
        title="渲染结论",
        reads=("verdict_final",),
        writes=("summary",),
        on_failure="egress_error",
        impl=TemplateImpl(template="template://summary.md", engine="mustache"),
    ),
    Node(
        id="egress",
        type="IO_EGRESS",
        title="正常终点",
        reads=("summary",),
        impl=EgressImpl(
            channel="channel://wecom", template="template://done.md", target="request.sender"
        ),
    ),
    Node(
        id="egress_error",
        type="IO_EGRESS",
        title="失败终点",
        impl=EgressImpl(
            channel="channel://wecom", template="template://error.md", target="request.sender"
        ),
    ),
    Node(
        id="egress_timeout",
        type="IO_EGRESS",
        title="超时终点",
        impl=EgressImpl(
            channel="channel://wecom", template="template://timeout.md", target="request.sender"
        ),
    ),
)

_FLOW = Flow(nodes=_NODES, policy=_policy())

# 期望边全集——按设计 §3.1 语义手工逐节点展开：
# 数据依赖（writes 为下游 reads 的相同或祖先路径）8 条——其中
# human_review→route 为前缀匹配形态（writes verdict_final 是 reads
# verdict_final.confidence 的祖先）+ 控制引用（on_failure×6 /
# branches×2 / default_to×1 / on_timeout×2）11 条。
_EXPECTED_EDGES: tuple[Edge, ...] = (
    Edge("ingress", "enrich", "data"),
    Edge("ingress", "wait_clarify", "data"),
    Edge("enrich", "judge", "data"),
    Edge("enrich", "egress_error", "control_failure"),
    Edge("judge", "human_review", "data"),
    Edge("judge", "egress_error", "control_failure"),
    Edge("human_review", "route", "data"),
    Edge("human_review", "render_summary", "data"),
    Edge("human_review", "egress_error", "control_failure"),
    Edge("human_review", "egress_timeout", "control_timeout"),
    Edge("route", "wait_clarify", "control_branch"),
    Edge("route", "notify", "control_branch"),
    Edge("route", "render_summary", "control_default"),
    Edge("wait_clarify", "notify", "data"),
    Edge("wait_clarify", "egress_error", "control_failure"),
    Edge("wait_clarify", "egress_timeout", "control_timeout"),
    Edge("notify", "egress_error", "control_failure"),
    Edge("render_summary", "egress", "data"),
    Edge("render_summary", "egress_error", "control_failure"),
)


def _independent_derive(flow: Flow) -> set[Edge]:
    """目标节点视角的独立重算（交叉验证用）。

    与实现的源节点视角遍历不同：对每个读者节点的每条 reads 找全部
    上游写入者，控制引用按读者自身声明收集——集合语义应与
    derive_edges 完全一致（REQ-CVS-005"edges = 数据依赖 ∪ 控制引用"）。
    """
    expected: set[Edge] = set()
    for reader in flow.nodes:
        for path in reader.reads:
            for writer in flow.nodes:
                if any(is_ancestor(w, path) for w in writer.writes):
                    expected.add(Edge(writer.id, reader.id, "data"))
        if reader.on_failure is not None:
            expected.add(Edge(reader.id, reader.on_failure, "control_failure"))
        for branch in reader.branches:
            expected.add(Edge(reader.id, branch.to, "control_branch"))
        if reader.default_to is not None:
            expected.add(Edge(reader.id, reader.default_to, "control_default"))
        if isinstance(reader.impl, (WaitImpl, JudgeHumanImpl)):
            expected.add(Edge(reader.id, reader.impl.on_timeout, "control_timeout"))
    return expected


class TestEdges与推导图一致:
    """REQ-COL-065 验收：画布 edges 与推导图一致（REQ-CVS-005）。"""

    def test_等于手工展开的期望全集(self) -> None:
        assert derive_edges(_FLOW) == _EXPECTED_EDGES

    def test_独立重算交叉验证一致(self) -> None:
        assert set(derive_edges(_FLOW)) == _independent_derive(_FLOW)

    def test_数据依赖与控制引用完整无缺(self) -> None:
        edges = set(derive_edges(_FLOW))
        data_edges = {e for e in edges if e.kind == "data"}
        control_edges = {e for e in edges if e.kind != "data"}
        assert data_edges == {e for e in _EXPECTED_EDGES if e.kind == "data"}
        assert control_edges == {e for e in _EXPECTED_EDGES if e.kind != "data"}
        assert len(data_edges) == 8
        assert len(control_edges) == 11

    def test_render的edges即推导边(self) -> None:
        assert render(_FLOW).edges == derive_edges(_FLOW)


class Test角标渲染一致:
    """REQ-COL-065 验收：retry 角标正确渲染（REQ-CVS-002/005）。"""

    def test_声明次数角标唯一出现在retry节点(self) -> None:
        views = {n.id: n for n in render(_FLOW).nodes}
        assert views["judge"].retry_badge is not None
        assert views["judge"].retry_badge.count == 2
        for nid, view in views.items():
            if nid != "judge":
                assert view.retry_badge is None, nid

    def test_角标次数等于节点声明值(self) -> None:
        judge = next(n for n in _NODES if n.id == "judge")
        view = next(n for n in render(_FLOW).nodes if n.id == "judge")
        badge = view.retry_badge
        assert judge.retry is not None
        assert badge is not None
        assert badge.count == judge.retry


class Test类型颜色一致:
    def test_多类型图颜色三档分布(self) -> None:
        colors = {n.id: n.color for n in render(_FLOW).nodes}
        assert colors == {
            "ingress": "gray",
            "enrich": "green",
            "judge": "orange",
            "human_review": "orange",
            "route": "green",
            "wait_clarify": "gray",
            "notify": "green",
            "render_summary": "green",
            "egress": "gray",
            "egress_error": "gray",
            "egress_timeout": "gray",
        }


class Test零调度参与:
    """REQ-CVS-004：纯函数、零副作用、不写任何状态。"""

    def test_derive与render幂等(self) -> None:
        assert derive_edges(_FLOW) == derive_edges(_FLOW)
        assert render(_FLOW) == render(_FLOW)

    def test_输入flow不被修改(self) -> None:
        before = dataclasses.asdict(_FLOW)
        derive_edges(_FLOW)
        render(_FLOW)
        assert dataclasses.asdict(_FLOW) == before

    def test_运行时叠加不写runtime状态(self) -> None:
        runtime = RuntimeView(
            node_states={"ingress": "succeeded", "enrich": "running"},
            written_paths=frozenset({"request"}),
        )
        before = dataclasses.asdict(runtime)
        data = render(_FLOW, runtime)
        enrich = next(n for n in data.nodes if n.id == "enrich")
        assert enrich.reads_ready is True
        assert dataclasses.asdict(runtime) == before
