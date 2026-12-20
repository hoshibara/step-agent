"""规则 6 测试：写入类 API 幂等键必填（REQ-VAL-012；设计 §12 规则 6）。

正例：GET 不要求、POST/PUT/DELETE 声明 key 通过；反例：三类写入方法
缺 key 各自被拒（断言规则编号 6）。
"""

from _flowkit import api_write, egress, errors_of, ingress, rule_errors


class Test规则6正例:
    def test_get不要求幂等键(self) -> None:
        errors = errors_of(
            [
                ingress(),
                {
                    "id": "dedup",
                    "type": "API",
                    "title": "取数",
                    "reads": ["request"],
                    "writes": ["duplicates"],
                    "timeout": 5,
                    "idempotent": True,
                    "on_failure": "egress",
                    "impl": {
                        "endpoint": "api://ticket/search-dup",
                        "method": "GET",
                        "params": {"key": "request.text"},
                        "response_schema": "schema://dup-search-resp",
                        "response_mapping": {"items": "duplicates"},
                    },
                },
                egress(reads=("duplicates",)),
            ]
        )
        assert rule_errors(errors, 6) == ()

    def test_三类写入方法声明key通过(self) -> None:
        for method in ("POST", "PUT", "DELETE"):
            errors = errors_of(
                [
                    ingress(),
                    api_write("create", reads=("request",), writes=("created",), method=method),
                    egress(reads=("created",)),
                ]
            )
            assert rule_errors(errors, 6) == (), method


class Test规则6反例:
    def test_post缺key被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_write("create", reads=("request",), writes=("created",), idempotency_key=None),
                egress(reads=("created",)),
            ]
        )
        hits = rule_errors(errors, 6)
        assert len(hits) == 1
        assert "POST" in hits[0].message
        assert hits[0].node_id == "create"
        assert hits[0].rule == 6

    def test_put缺key被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_write(
                    "update",
                    reads=("request",),
                    writes=("updated",),
                    method="PUT",
                    idempotency_key=None,
                ),
                egress(reads=("updated",)),
            ]
        )
        hits = rule_errors(errors, 6)
        assert len(hits) == 1
        assert "PUT" in hits[0].message

    def test_delete缺key被拒(self) -> None:
        errors = errors_of(
            [
                ingress(),
                api_write(
                    "remove",
                    reads=("request",),
                    writes=("removed",),
                    method="DELETE",
                    idempotency_key=None,
                ),
                egress(reads=("removed",)),
            ]
        )
        hits = rule_errors(errors, 6)
        assert len(hits) == 1
        assert "DELETE" in hits[0].message
