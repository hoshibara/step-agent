"""规则 3 前半测试：图结构约束（REQ-VAL-004 前半；设计 §12 规则 3）。

正例：合法链路、含挂起与跳转出口的图；反例：数据环、控制环、无
INGRESS、无出口、中途死端。图原语（环检测/可达性）间接经规则验证。
"""

from _flowkit import (
    api_get,
    egress,
    errors_of,
    ingress,
    judge_model,
    router,
    rule_errors,
    script,
    wait,
)


class Test规则3前半正例:
    def test_合法链路通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script(
                    "validate",
                    reads=("request",),
                    writes=("validation",),
                    on_failure="egress_error",
                ),
                egress(reads=("validation",)),
                egress(node_id="egress_error", reads=("error",)),
            ]
        )
        assert rule_errors(errors, 3) == ()

    def test_挂起与跳转出口通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                router(
                    "dup_router",
                    reads=("duplicates",),
                    branches=[{"when": "exists duplicates", "to": "egress_dup"}],
                    default_to="egress",
                ),
                wait("clarify", reads=("request",), writes=("clarify_reply",)),
                egress(reads=("request",)),
                egress(node_id="egress_dup", reads=("request",)),
                egress(node_id="egress_error", reads=("request",)),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 3) == ()


class Test规则3前半反例:
    def test_数据环被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("a", reads=("b_field",), writes=("a_field",), on_failure="egress"),
                script("b", reads=("a_field",), writes=("b_field",), on_failure="egress"),
                egress(reads=("a_field",)),
            ]
        )
        hits = [e for e in rule_errors(errors, 3) if "环" in e.message]
        assert len(hits) == 1
        assert hits[0].rule == 3

    def test_自读自写导致入口死路被拒(self) -> None:
        """数据自环无外部写者（规则 2 通道拒绝）；规则 3 侧：入口
        无数据/控制后继，全部路径无法到达出口。"""
        errors = errors_of(
            [
                ingress(),
                script("self", reads=("x",), writes=("x",), on_failure="egress"),
                egress(reads=("x",)),
            ]
        )
        hits = [e for e in rule_errors(errors, 3) if e.node_id == "ingress"]
        assert len(hits) >= 1

    def test_控制跳转环被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("a", reads=("request",), writes=("a_out",), on_failure="b"),
                script("b", reads=("a_out",), writes=("b_out",), on_failure="a"),
                egress(reads=("b_out",)),
            ]
        )
        hits = [e for e in rule_errors(errors, 3) if "环" in e.message]
        assert len(hits) == 1

    def test_无INGRESS被拒(self) -> None:
        errors = errors_of(
            [
                script("orphan", reads=("x",), writes=("y",), on_failure="egress"),
                egress(reads=("y",)),
            ]
        )
        hits = rule_errors(errors, 3)
        assert len(hits) == 1
        assert "IO_INGRESS" in hits[0].message

    def test_无出口被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script(
                    "validate",
                    reads=("request",),
                    writes=("validation",),
                    on_failure="validate",
                ),
            ]
        )
        hits = rule_errors(errors, 3)
        assert len(hits) >= 1

    def test_无EGRESS显式拒绝(self) -> None:
        """仅有挂起点而无 IO_EGRESS：显式报"至少一个 IO_EGRESS"
        （设计 §3.1 图约束），不依赖终止性检查间接拒绝。"""
        errors = errors_of(
            [
                ingress(),
                wait("clarify", reads=("request",), writes=("clarify_reply",)),
            ]
        )
        hits = [e for e in rule_errors(errors, 3) if "IO_EGRESS" in e.message]
        assert len(hits) == 1

    def test_孤立触发端点死路被拒(self) -> None:
        """入口无任何数据/控制后继（写入无人消费且无跳转目标指向它）——
        全部路径无法到达出口。"""
        errors = errors_of(
            [
                {
                    "id": "lonely",
                    "type": "IO_INGRESS",
                    "title": "孤立入口",
                    "writes": ["orphan_field"],
                    "impl": {
                        "channel": "channel://wecom",
                        "input_schema": "schema://incoming-msg",
                        "mapping": {"msg.body": "orphan_field"},
                    },
                },
                script("validate", reads=("request",), writes=("validation",), on_failure="egress"),
                {
                    "id": "ingress",
                    "type": "IO_INGRESS",
                    "title": "触发",
                    "writes": ["request"],
                    "impl": {
                        "channel": "channel://wecom",
                        "input_schema": "schema://incoming-msg",
                        "mapping": {"msg.body": "request.text"},
                    },
                },
                egress(reads=("validation",)),
            ]
        )
        hits = [e for e in rule_errors(errors, 3) if e.node_id == "lonely"]
        assert len(hits) >= 1

    def test_judge_model不视为挂起点(self) -> None:
        """JUDGE(model) 不挂起——不可作为"可达终点"，须到达真正的出口。"""
        errors = errors_of(
            [
                ingress(),
                judge_model(
                    "judge", reads=("request",), writes=("verdict",), on_failure="egress_error"
                ),
                egress(reads=("verdict",)),
                egress(node_id="egress_error", reads=("error",)),
            ]
        )
        # 有 egress 出口——通过
        assert rule_errors(errors, 3) == ()
