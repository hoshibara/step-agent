"""derive_edges 推导测试（任务 12.1；REQ-CVS-001）。

数据依赖（reads→上游 writes 前缀匹配）与四类控制引用的完整提取；
edges 是推导视图——纯函数、确定性、零副作用（REQ-CVS-004）。
"""

import dataclasses

from stepagent.canvas.derive import Edge, derive_edges
from stepagent.dsl.flow import (
    Branch,
    Flow,
    IngressImpl,
    JudgeHumanImpl,
    JudgeModelImpl,
    Node,
    Policy,
    PolicySetting,
    ScriptImpl,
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


def _ingress(nid: str, writes: tuple[str, ...]) -> Node:
    return Node(
        id=nid,
        type="IO_INGRESS",
        title=nid,
        writes=writes,
        impl=IngressImpl(channel="channel://wecom", input_schema="schema://s", mapping={}),
    )


def _script(
    nid: str,
    reads: tuple[str, ...] = (),
    writes: tuple[str, ...] = (),
    on_failure: str | None = None,
) -> Node:
    return Node(
        id=nid,
        type="SCRIPT",
        title=nid,
        reads=reads,
        writes=writes,
        on_failure=on_failure,
        impl=ScriptImpl(runtime="python", entry="scripts/a.py"),
    )


def _router(
    nid: str,
    reads: tuple[str, ...],
    branches: tuple[tuple[str, str], ...],
    default_to: str,
) -> Node:
    return Node(
        id=nid,
        type="ROUTER",
        title=nid,
        reads=reads,
        branches=tuple(Branch(when=w, to=t) for w, t in branches),
        default_to=default_to,
    )


def _wait(nid: str, reads: tuple[str, ...], writes: tuple[str, ...], on_timeout: str) -> Node:
    return Node(
        id=nid,
        type="IO_WAIT",
        title=nid,
        reads=reads,
        writes=writes,
        on_failure="egress_error",
        impl=WaitImpl(
            channel="channel://wecom",
            question_schema="schema://q",
            reply_schema="schema://r",
            sla_seconds=3600,
            on_timeout=on_timeout,
        ),
    )


def _judge_model(
    nid: str,
    reads: tuple[str, ...],
    writes: tuple[str, ...],
    retry: int | None = None,
) -> Node:
    return Node(
        id=nid,
        type="JUDGE",
        title=nid,
        reads=reads,
        writes=writes,
        retry=retry,
        on_failure="egress_error",
        impl=JudgeModelImpl(
            backend="model",
            prompt="prompt://p",
            model="model://default",
            output_schema="schema://o",
        ),
    )


def _judge_human(nid: str, reads: tuple[str, ...], writes: tuple[str, ...]) -> Node:
    return Node(
        id=nid,
        type="JUDGE",
        title=nid,
        reads=reads,
        writes=writes,
        on_failure="egress_error",
        impl=JudgeHumanImpl(
            backend="human",
            assignee="role://support-lead",
            task_schema="schema://t",
            decision_schema="schema://d",
            on_timeout="egress_timeout",
        ),
    )


class TestData依赖边:
    def test_精确匹配成边(self) -> None:
        flow = _flow((_ingress("ing", ("request",)), _script("s", ("request",))))
        assert derive_edges(flow) == (Edge("ing", "s", "data"),)

    def test_前缀匹配成边(self) -> None:
        flow = _flow(
            (_script("w", writes=("verdict",)), _script("r", reads=("verdict.confidence",)))
        )
        assert derive_edges(flow) == (Edge("w", "r", "data"),)

    def test_子路径写入不满足祖先读(self) -> None:
        flow = _flow(
            (_script("w", writes=("verdict.confidence",)), _script("r", reads=("verdict",)))
        )
        assert derive_edges(flow) == ()

    def test_不同字段不成边(self) -> None:
        flow = _flow(
            (_script("w", writes=("verdict_final",)), _script("r", reads=("verdict",)))
        )
        assert derive_edges(flow) == ()

    def test_多字段命中同对去重为单边(self) -> None:
        flow = _flow(
            (_script("w", writes=("a", "b")), _script("r", reads=("a", "b")))
        )
        assert derive_edges(flow) == (Edge("w", "r", "data"),)

    def test_一写多读者各自成边(self) -> None:
        flow = _flow(
            (
                _script("w", writes=("verdict",)),
                _script("r1", reads=("verdict",)),
                _script("r2", reads=("verdict.confidence",)),
            )
        )
        assert derive_edges(flow) == (
            Edge("w", "r1", "data"),
            Edge("w", "r2", "data"),
        )

    def test_空flow无边(self) -> None:
        assert derive_edges(_flow(())) == ()

    def test_无读写无引用无边(self) -> None:
        flow = _flow((_script("a"), _script("b")))
        assert derive_edges(flow) == ()


class Test控制引用边:
    def test_on_failure边(self) -> None:
        flow = _flow(
            (
                _script("a", writes=("x",), on_failure="b"),
                _script("b", reads=("x",)),
            )
        )
        assert Edge("a", "b", "control_failure") in derive_edges(flow)

    def test_branches按声明序成边(self) -> None:
        router = _router(
            "rt",
            reads=("verdict",),
            branches=(("verdict.confidence < 0.7", "human"), ("verdict.size > 0", "api")),
            default_to="done",
        )
        flow = _flow((router, _script("human"), _script("api"), _script("done")))
        assert derive_edges(flow) == (
            Edge("rt", "human", "control_branch"),
            Edge("rt", "api", "control_branch"),
            Edge("rt", "done", "control_default"),
        )

    def test_default_to边(self) -> None:
        router = _router("rt", reads=(), branches=(), default_to="done")
        flow = _flow((router, _script("done")))
        assert derive_edges(flow) == (Edge("rt", "done", "control_default"),)

    def test_WaitImpl_on_timeout边(self) -> None:
        flow = _flow((_wait("w", ("request",), ("clarify",), "egress_timeout"), _script("e")))
        assert Edge("w", "egress_timeout", "control_timeout") in derive_edges(flow)

    def test_JudgeHumanImpl_on_timeout边(self) -> None:
        flow = _flow((_judge_human("h", ("request",), ("verdict_final",)), _script("e")))
        assert Edge("h", "egress_timeout", "control_timeout") in derive_edges(flow)

    def test_非挂起impl无timeout边(self) -> None:
        flow = _flow(
            (
                _script("s", ("x",), ("y",), on_failure="e"),
                _judge_model("j", ("y",), ("z",)),
                _script("e"),
            )
        )
        edges = derive_edges(flow)
        assert all(e.kind != "control_timeout" for e in edges)

    def test_同对数据与失败双边并存(self) -> None:
        flow = _flow(
            (
                _script("a", writes=("x",), on_failure="b"),
                _script("b", reads=("x",)),
            )
        )
        assert derive_edges(flow) == (
            Edge("a", "b", "data"),
            Edge("a", "b", "control_failure"),
        )

    def test_JudgeModelImpl无on_timeout字段(self) -> None:
        flow = _flow((_judge_model("j", ("x",), ("y",)), _script("e")))
        assert all(e.kind != "control_timeout" for e in derive_edges(flow))


class Test遍历顺序:
    def test_源节点声明序_节点内先数据后控制(self) -> None:
        router = _router(
            "rt",
            reads=("x",),
            branches=(("x > 1", "b"),),
            default_to="c",
        )
        flow = _flow(
            (
                _script("a", writes=("x",), on_failure="rt"),
                router,
                _script("b"),
                _script("c"),
            )
        )
        assert derive_edges(flow) == (
            Edge("a", "rt", "data"),
            Edge("a", "rt", "control_failure"),
            Edge("rt", "b", "control_branch"),
            Edge("rt", "c", "control_default"),
        )

    def test_控制引用节点内顺序failure_branch_default(self) -> None:
        router = _router(
            "rt",
            reads=(),
            branches=(("x > 1", "b"), ("x < 0", "c")),
            default_to="d",
        )
        rt = dataclasses.replace(router, on_failure="e")
        flow = _flow((rt, _script("b"), _script("c"), _script("d"), _script("e")))
        kinds = [e.kind for e in derive_edges(flow) if e.from_node == "rt"]
        assert kinds == ["control_failure", "control_branch", "control_branch", "control_default"]


class Test纯函数与零副作用:
    def test_确定性_两次调用结果相等(self) -> None:
        flow = _flow(
            (
                _script("a", writes=("x",), on_failure="b"),
                _script("b", reads=("x",)),
                _wait("w", ("x",), ("y",), "egress_timeout"),
                _script("e"),
            )
        )
        assert derive_edges(flow) == derive_edges(flow)

    def test_输入flow不被修改(self) -> None:
        flow = _flow(
            (
                _script("a", writes=("x",), on_failure="b"),
                _script("b", reads=("x", "x.y")),
            )
        )
        before = dataclasses.asdict(flow)
        derive_edges(flow)
        assert dataclasses.asdict(flow) == before

    def test_Edge不可变(self) -> None:
        edge = Edge("a", "b", "data")
        try:
            edge.kind = "control_failure"  # type: ignore[misc]
        except dataclasses.FrozenInstanceError:
            return
        raise AssertionError("Edge 应为 frozen")

class Test推导边界契约:
    """edges 是"只提取不判定"的渲染视图——悬空引用/自环照常提取，
    合法性判定属 validator 职责（derive.py 模块 docstring 契约）。"""

    def test_控制边同kind去重(self) -> None:
        router = _router(
            "rt", reads=(), branches=(("x > 1", "b"), ("x < 0", "b")), default_to="c"
        )
        flow = _flow((router, _script("b"), _script("c")))
        assert derive_edges(flow) == (
            Edge("rt", "b", "control_branch"),
            Edge("rt", "c", "control_default"),
        )

    def test_悬空引用照常提取(self) -> None:
        flow = _flow((_script("a", on_failure="ghost"),))
        assert derive_edges(flow) == (Edge("a", "ghost", "control_failure"),)

    def test_数据自环照常提取(self) -> None:
        flow = _flow((_script("a", reads=("x",), writes=("x",)),))
        assert derive_edges(flow) == (Edge("a", "a", "data"),)

    def test_branch与default同目标跨kind并存(self) -> None:
        router = _router("rt", reads=(), branches=(("x > 1", "b"),), default_to="b")
        flow = _flow((router, _script("b")))
        assert derive_edges(flow) == (
            Edge("rt", "b", "control_branch"),
            Edge("rt", "b", "control_default"),
        )

    def test_转义点字段名前缀匹配按段判定(self) -> None:
        writer = _script("w", writes=("verdict",))
        reader = Node(
            id="r",
            type="SCRIPT",
            title="r",
            reads=(r"verdict\.confidence",),
            impl=ScriptImpl(runtime="python", entry="scripts/a.py"),
        )
        assert derive_edges(_flow((writer, reader))) == ()
