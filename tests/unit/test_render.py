"""render 静态渲染测试（任务 12.2；REQ-CVS-002/003）。

类型颜色三档（灰 IO_*/绿 ACTION·ROUTER/橙 JUDGE）与 retry 角标
（图标 + 次数，不画边）；纯函数、零副作用（REQ-CVS-004）。
"""

import dataclasses

from stepagent.canvas.derive import derive_edges
from stepagent.canvas.render import RetryBadge, render
from stepagent.canvas.runtime import RuntimeView
from stepagent.dsl.flow import (
    ApiImpl,
    EgressImpl,
    Flow,
    Impl,
    IngressImpl,
    JudgeHumanImpl,
    JudgeModelImpl,
    Node,
    NodeType,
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


def _flow(nodes: tuple[Node, ...]) -> Flow:
    return Flow(nodes=nodes, policy=_policy())


def _impl(ntype: NodeType) -> Impl | None:
    if ntype == "IO_INGRESS":
        return IngressImpl(
            channel="channel://wecom", input_schema="schema://s", mapping={}
        )
    if ntype == "IO_EGRESS":
        return EgressImpl(channel="channel://wecom", template="template://t", target="sender")
    if ntype == "IO_WAIT":
        return WaitImpl(
            channel="channel://wecom",
            question_schema="schema://q",
            reply_schema="schema://r",
            sla_seconds=60,
            on_timeout="egress_timeout",
        )
    if ntype == "API":
        return ApiImpl(
            endpoint="api://svc",
            method="GET",
            response_schema="schema://rs",
            response_mapping={},
        )
    if ntype == "SCRIPT":
        return ScriptImpl(runtime="python", entry="scripts/a.py")
    if ntype == "TEMPLATE":
        return TemplateImpl(template="template://t", engine="jinja")
    if ntype == "JUDGE":
        return JudgeModelImpl(
            backend="model",
            prompt="prompt://p",
            model="model://default",
            output_schema="schema://o",
        )
    return None


def _node(ntype: NodeType, nid: str) -> Node:
    if ntype == "ROUTER":
        return Node(id=nid, type=ntype, title=nid, default_to="fallback")
    return Node(id=nid, type=ntype, title=nid, impl=_impl(ntype))


_ALL_TYPES: tuple[NodeType, ...] = (
    "IO_INGRESS",
    "IO_EGRESS",
    "IO_WAIT",
    "API",
    "SCRIPT",
    "TEMPLATE",
    "JUDGE",
    "ROUTER",
)


class Test类型颜色三档:
    def test_灰_IO三型(self) -> None:
        flow = _flow(
            (
                _node("IO_INGRESS", "ing"),
                _node("IO_EGRESS", "eg"),
                _node("IO_WAIT", "wait"),
            )
        )
        colors = {n.id: n.color for n in render(flow).nodes}
        assert colors == {"ing": "gray", "eg": "gray", "wait": "gray"}

    def test_绿_四型(self) -> None:
        flow = _flow(
            (
                _node("API", "api"),
                _node("SCRIPT", "s"),
                _node("TEMPLATE", "t"),
                _node("ROUTER", "rt"),
            )
        )
        colors = {n.id: n.color for n in render(flow).nodes}
        assert set(colors.values()) == {"green"}

    def test_橙_JUDGE(self) -> None:
        flow = _flow((_node("JUDGE", "j"),))
        assert render(flow).nodes[0].color == "orange"

    def test_全八型颜色映射(self) -> None:
        nodes = tuple(_node(t, t.lower()) for t in _ALL_TYPES)
        colors = {n.id: n.color for n in render(_flow(nodes)).nodes}
        assert colors == {
            "io_ingress": "gray",
            "io_egress": "gray",
            "io_wait": "gray",
            "api": "green",
            "script": "green",
            "template": "green",
            "judge": "orange",
            "router": "green",
        }


class TestRetry角标:
    def test_声明次数渲染角标(self) -> None:
        judge = dataclasses.replace(_node("JUDGE", "j"), retry=2)
        data = render(_flow((judge,)))
        assert data.nodes[0].retry_badge == RetryBadge(count=2, icon="retry")

    def test_缺省无角标(self) -> None:
        judge = _node("JUDGE", "j")
        assert render(_flow((judge,))).nodes[0].retry_badge is None

    def test_零次无角标(self) -> None:
        judge = dataclasses.replace(_node("JUDGE", "j"), retry=0)
        assert render(_flow((judge,))).nodes[0].retry_badge is None

    def test_角标不画边(self) -> None:
        with_retry = _flow(
            (
                dataclasses.replace(_node("JUDGE", "j"), retry=3, reads=(), writes=("verdict",)),
                dataclasses.replace(_node("ROUTER", "rt"), reads=("verdict",)),
            )
        )
        without_retry = _flow(
            (
                dataclasses.replace(_node("JUDGE", "j"), reads=(), writes=("verdict",)),
                dataclasses.replace(_node("ROUTER", "rt"), reads=("verdict",)),
            )
        )
        assert render(with_retry).edges == render(without_retry).edges
        assert render(without_retry).edges == derive_edges(without_retry)


class Test画布数据:
    def test_节点字段透传(self) -> None:
        judge = dataclasses.replace(_node("JUDGE", "j"), title="定位问题原因")
        node_view = render(_flow((judge,))).nodes[0]
        assert (node_view.id, node_view.title, node_view.type) == ("j", "定位问题原因", "JUDGE")

    def test_节点保持声明序(self) -> None:
        nodes = tuple(_node(t, t.lower()) for t in _ALL_TYPES)
        data = render(_flow(nodes))
        assert [n.id for n in data.nodes] == [t.lower() for t in _ALL_TYPES]

    def test_edges复用derive_edges(self) -> None:
        judge = dataclasses.replace(_node("JUDGE", "j"), writes=("verdict",))
        router = dataclasses.replace(_node("ROUTER", "rt"), reads=("verdict",))
        flow = _flow((judge, router))
        assert render(flow).edges == derive_edges(flow)


class Test纯函数与零副作用:
    def test_确定性_两次渲染相等(self) -> None:
        nodes = tuple(_node(t, t.lower()) for t in _ALL_TYPES)
        flow = _flow(nodes)
        assert render(flow) == render(flow)

    def test_输入flow不被修改(self) -> None:
        judge = dataclasses.replace(_node("JUDGE", "j"), retry=2, writes=("verdict",))
        flow = _flow((judge, dataclasses.replace(_node("ROUTER", "rt"), reads=("verdict",))))
        before = dataclasses.asdict(flow)
        render(flow)
        assert dataclasses.asdict(flow) == before

    def test_NodeView不可变(self) -> None:
        view = render(_flow((_node("JUDGE", "j"),))).nodes[0]
        try:
            view.color = "gray"  # type: ignore[misc]
        except dataclasses.FrozenInstanceError:
            return
        raise AssertionError("NodeView 应为 frozen")

    def test_CanvasData不可变(self) -> None:
        data = render(_flow((_node("SCRIPT", "s"),)))
        try:
            data.nodes = ()  # type: ignore[misc]
        except dataclasses.FrozenInstanceError:
            return
        raise AssertionError("CanvasData 应为 frozen")

    def test_RetryBadge不可变(self) -> None:
        badge = RetryBadge(count=2)
        try:
            badge.count = 5  # type: ignore[misc]
        except dataclasses.FrozenInstanceError:
            return
        raise AssertionError("RetryBadge 应为 frozen")
    def test_JUDGE_human与model同色橙(self) -> None:
        human = Node(
            id="h",
            type="JUDGE",
            title="人工复核",
            impl=JudgeHumanImpl(
                backend="human",
                assignee="role://support-lead",
                task_schema="schema://t",
                decision_schema="schema://d",
                on_timeout="egress_timeout",
            ),
        )
        assert render(_flow((human,))).nodes[0].color == "orange"

    def test_角标与颜色联合渲染(self) -> None:
        judge = dataclasses.replace(_node("JUDGE", "j"), retry=2)
        view = render(_flow((judge,))).nodes[0]
        assert view.color == "orange"
        assert view.retry_badge == RetryBadge(count=2, icon="retry")


class Test运行时只读叠加:
    def test_静态渲染状态字段为None(self) -> None:
        judge = dataclasses.replace(_node("JUDGE", "j"), reads=("verdict",))
        view = render(_flow((judge,))).nodes[0]
        assert view.runtime_state is None
        assert view.reads_ready is None

    def test_节点状态叠加(self) -> None:
        nodes = (
            dataclasses.replace(_node("IO_INGRESS", "ing")),
            dataclasses.replace(_node("JUDGE", "j"), retry=2),
            dataclasses.replace(_node("IO_WAIT", "wait")),
            dataclasses.replace(_node("API", "api")),
            dataclasses.replace(_node("SCRIPT", "s")),
        )
        runtime = RuntimeView(
            node_states={"ing": "succeeded", "j": "running", "wait": "suspended", "api": "failed"}
        )
        states = {n.id: n.runtime_state for n in render(_flow(nodes), runtime).nodes}
        assert states == {
            "ing": "succeeded",
            "j": "running",
            "wait": "suspended",
            "api": "failed",
            "s": "pending",
        }

    def test_未列出节点缺省pending(self) -> None:
        runtime = RuntimeView(node_states={})
        view = render(_flow((_node("SCRIPT", "s"),)), runtime).nodes[0]
        assert view.runtime_state == "pending"

    def test_reads就绪_精确路径写入满足(self) -> None:
        script = dataclasses.replace(_node("SCRIPT", "s"), reads=("verdict",))
        runtime = RuntimeView(written_paths=frozenset({"verdict"}))
        assert render(_flow((script,)), runtime).nodes[0].reads_ready is True

    def test_reads就绪_祖先路径写入满足(self) -> None:
        script = dataclasses.replace(_node("SCRIPT", "s"), reads=("verdict.confidence",))
        runtime = RuntimeView(written_paths=frozenset({"verdict"}))
        assert render(_flow((script,)), runtime).nodes[0].reads_ready is True

    def test_reads就绪_未写不满足(self) -> None:
        script = dataclasses.replace(_node("SCRIPT", "s"), reads=("verdict",))
        runtime = RuntimeView(written_paths=frozenset({"request"}))
        assert render(_flow((script,)), runtime).nodes[0].reads_ready is False

    def test_reads就绪_子路径写入不满足祖先读(self) -> None:
        script = dataclasses.replace(_node("SCRIPT", "s"), reads=("verdict",))
        runtime = RuntimeView(written_paths=frozenset({"verdict.confidence"}))
        assert render(_flow((script,)), runtime).nodes[0].reads_ready is False

    def test_reads就绪_多字段全部就绪才为真(self) -> None:
        script = dataclasses.replace(_node("SCRIPT", "s"), reads=("verdict", "request"))
        runtime = RuntimeView(written_paths=frozenset({"verdict"}))
        assert render(_flow((script,)), runtime).nodes[0].reads_ready is False

    def test_reads就绪_空reads恒就绪(self) -> None:
        script = _node("SCRIPT", "s")
        runtime = RuntimeView(written_paths=frozenset())
        assert render(_flow((script,)), runtime).nodes[0].reads_ready is True

    def test_运行时叠加不影响edges(self) -> None:
        nodes = (
            dataclasses.replace(_node("JUDGE", "j"), writes=("verdict",)),
            dataclasses.replace(_node("ROUTER", "rt"), reads=("verdict",)),
        )
        flow = _flow(nodes)
        runtime = RuntimeView(
            node_states={"j": "succeeded"}, written_paths=frozenset({"verdict"})
        )
        assert render(flow, runtime).edges == render(flow).edges

    def test_输入runtime不被修改(self) -> None:
        nodes = (dataclasses.replace(_node("SCRIPT", "s"), reads=("verdict",)),)
        runtime = RuntimeView(
            node_states={"s": "running"}, written_paths=frozenset({"verdict"})
        )
        before = dataclasses.asdict(runtime)
        render(_flow(nodes), runtime)
        assert dataclasses.asdict(runtime) == before

    def test_叠加幂等_两次渲染相等(self) -> None:
        nodes = (dataclasses.replace(_node("SCRIPT", "s"), reads=("verdict",)),)
        runtime = RuntimeView(written_paths=frozenset({"verdict"}))
        assert render(_flow(nodes), runtime) == render(_flow(nodes), runtime)

    def test_RuntimeView不可变(self) -> None:
        runtime = RuntimeView(node_states={"s": "running"})
        try:
            runtime.node_states = {}  # type: ignore[misc]
        except dataclasses.FrozenInstanceError:
            return
        raise AssertionError("RuntimeView 应为 frozen")
    def test_skipped状态叠加(self) -> None:
        nodes = (
            dataclasses.replace(_node("ROUTER", "rt"), default_to="b"),
            _node("SCRIPT", "b"),
        )
        runtime = RuntimeView(node_states={"rt": "skipped", "b": "pending"})
        states = {n.id: n.runtime_state for n in render(_flow(nodes), runtime).nodes}
        assert states == {"rt": "skipped", "b": "pending"}
