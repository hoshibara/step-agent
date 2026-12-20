"""liveness 模块测试：活性集合命中与终止性（REQ-VAL-008/009；设计 §12 规则 3）。

正例：唯一上游链、互斥分支双写者（集合命中）、error 上下文豁免；
反例：互斥合流死锁（REQ-VAL-101）、跳转目标依赖失败者字段
（REQ-VAL-102）、挂起点无出路。失败跳转目标须为独立 error 出口
（读主路径业务字段的主出口在跳转变体上会死锁——真实拒绝）。
"""

from _flowkit import (
    api_get,
    egress,
    errors_of,
    ingress,
    router,
    rule_errors,
    script,
    wait,
)

from stepagent import JsonValue


def _error_exit() -> dict[str, JsonValue]:
    return egress(node_id="egress_error", reads=("error",))


class Test活性正例:
    def test_唯一上游链通过(self) -> None:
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
                _error_exit(),
            ]
        )
        assert rule_errors(errors, 3) == ()

    def test_互斥分支双写者集合命中通过(self) -> None:
        """REQ-VAL-008 场景：两个互斥分支各写 f、合流点读 f——每条
        路径命中某写者（集合命中），合法（单点必经会误拒）。"""
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                router(
                    "r",
                    reads=("duplicates",),
                    branches=[{"when": "exists duplicates", "to": "p1"}],
                    default_to="p2",
                ),
                script("p1", reads=(), writes=("fa",), on_failure="egress_error"),
                script("w1", reads=("fa",), writes=("f",), on_failure="egress_error"),
                script("p2", reads=(), writes=("fb",), on_failure="egress_error"),
                script("w2", reads=("fb",), writes=("f",), on_failure="egress_error"),
                script("join", reads=("f",), writes=("out",), on_failure="egress_error"),
                egress(reads=("out",)),
                _error_exit(),
            ]
        )
        assert rule_errors(errors, 3) == ()

    def test_error上下文豁免(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("s", reads=("request",), writes=("f",), on_failure="t"),
                script("t", reads=("error",), writes=("g",), on_failure="egress_error"),
                egress(reads=("g",)),
                _error_exit(),
            ]
        )
        assert rule_errors(errors, 3) == ()

    def test_失败跳转读请求字段通过(self) -> None:
        """跳转目标读触发端点已写字段（不依赖失败链产出）。"""
        errors = errors_of(
            [
                ingress(),
                script("s", reads=("request",), writes=("f",), on_failure="t"),
                script("t", reads=("request", "error"), writes=("g",), on_failure="egress_error"),
                egress(reads=("g",)),
                _error_exit(),
            ]
        )
        assert rule_errors(errors, 3) == ()


class Test活性反例:
    def test_互斥合流死锁被拒(self) -> None:
        """REQ-VAL-101：reads 字段唯一写者位于互斥分支——绕过分支
        的激活路径无写者。"""
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                router(
                    "r",
                    reads=("duplicates",),
                    branches=[{"when": "exists duplicates", "to": "p1"}],
                    default_to="join",
                ),
                script("p1", reads=(), writes=("fa",), on_failure="egress_error"),
                script("w1", reads=("fa",), writes=("f",), on_failure="egress_error"),
                script("join", reads=("f",), writes=("out",), on_failure="egress_error"),
                egress(reads=("out",)),
                _error_exit(),
            ]
        )
        hits = [e for e in rule_errors(errors, 3) if "'f'" in e.message]
        assert len(hits) >= 1
        assert hits[0].node_id == "join"
        assert hits[0].rule == 3

    def test_跳转目标依赖失败者字段被拒(self) -> None:
        """REQ-VAL-102：跳转目标 reads 失败源 writes 的字段——跳转
        变体上跳转源已失败不写、无补写者。"""
        errors = errors_of(
            [
                ingress(),
                script("s", reads=("request",), writes=("f",), on_failure="h"),
                script("h", reads=("f", "error"), writes=("g",), on_failure="egress_error"),
                egress(reads=("g",)),
                _error_exit(),
            ]
        )
        hits = [e for e in rule_errors(errors, 3) if "跳转变体" in e.message and e.node_id == "h"]
        assert len(hits) >= 1

    def test_跳转目标依赖失败者子路径被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                script("s", reads=("request",), writes=("f",), on_failure="h"),
                script("h", reads=("f.x",), writes=("g",), on_failure="egress_error"),
                egress(reads=("g",)),
                _error_exit(),
            ]
        )
        hits = [e for e in rule_errors(errors, 3) if "跳转变体" in e.message]
        assert len(hits) >= 1

    def test_主出口依赖失败链产出被拒(self) -> None:
        """失败跳转指向读主链产出字段的出口——跳转变体上死锁。"""
        errors = errors_of(
            [
                ingress(),
                script("s", reads=("request",), writes=("f",), on_failure="main"),
                egress(node_id="main", reads=("f",)),
                _error_exit(),
            ]
        )
        hits = [e for e in rule_errors(errors, 3) if "跳转变体" in e.message]
        assert len(hits) >= 1


class Test终止性:
    def test_挂起点无出路被拒(self) -> None:
        """IO_WAIT 无数据下游且 on_timeout 指向自身（无出路）。"""
        errors = errors_of(
            [
                ingress(),
                wait("clarify", reads=("request",), writes=("reply",), on_timeout="clarify"),
                egress(reads=("reply",)),
                _error_exit(),
            ]
        )
        hits = rule_errors(errors, 3)
        assert len(hits) >= 1

    def test_挂起点经on_timeout到达出口通过(self) -> None:
        errors = errors_of(
            [
                ingress(),
                wait("clarify", reads=("request",), writes=("reply",)),
                egress(reads=("reply",)),
                _error_exit(),
                egress(node_id="egress_timeout", reads=("request",)),
            ]
        )
        assert rule_errors(errors, 3) == ()

    def test_死锁下游不可达出口被报(self) -> None:
        """合流死锁节点的下游在死锁变体上不可达出口（活性 + 终止性
        双通道报错，至少一条）。"""
        errors = errors_of(
            [
                ingress(),
                api_get("dedup", reads=("request",), writes=("duplicates",)),
                router(
                    "r",
                    reads=("duplicates",),
                    branches=[{"when": "exists duplicates", "to": "p1"}],
                    default_to="join",
                ),
                script("p1", reads=(), writes=("fa",), on_failure="egress_error"),
                script("w1", reads=("fa",), writes=("f",), on_failure="egress_error"),
                script("join", reads=("f",), writes=("out",), on_failure="egress_error"),
                egress(reads=("out",)),
                _error_exit(),
            ]
        )
        hits = rule_errors(errors, 3)
        assert len(hits) >= 1
