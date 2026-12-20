"""DedupGate——凭证代际去重门（M4c 任务 11.2；REQ-CHN-002/003/004；设计 §3.1）。

同 key 刷新语义（设计 §3.1）：重派前到达的提交有效落地，重派后到达的
旧提交按 channel 去重拒收。凭证 id 编码代际（engine 裁决产物
``{instance_id}:{node_id}:{generation}`，scheduler 挂起签发契约），提交
携带凭证 id 即携带代际。DedupGate 以 dispatch 观察到的最新代际为活跃
基准，三类渠道层拒收（均不触碰引擎）：

- 实例终止（cancel/终态，凭证作废即拒）→ ``instance_terminated``；
- 非活跃代际（旧代提交）→ ``generation_stale``；
- 已落地/显式作废（正常完成后挂起凭证立即作废）→ ``credential_invalid``。

配合引擎原子裁决（§2.4.3(f)）：合规提交经 gate 放行后调 ``Engine.submit``，
裁决在引擎 tick 内完成（回填与 SLA 超时先落地者胜出、二者恰取其一）；
引擎 Rejected 原因透传渠道侧并回流本门（自适应学习：instance_terminated
→ 终止集、credential_invalid → 作废集），同类后续提交在 channel 层直接
拒收。拒收原因与引擎裁决词汇一致，渠道侧无须区分来源。
"""

from __future__ import annotations

from stepagent.engine.api import Accepted, RejectReason, SubmitOutcome


def _parse(credential_id: str) -> tuple[str, str, int] | None:
    """解析凭证 id 的代际编码；格式非法（段缺失/代际非正整数）返回 None。"""
    base, sep, gen_part = credential_id.rpartition(":")
    if not sep or not gen_part.isascii() or not gen_part.isdigit():
        return None
    generation = int(gen_part)
    if generation < 1:
        return None
    instance_id, node_sep, node_id = base.rpartition(":")
    if not node_sep or not instance_id or not node_id:
        return None
    return instance_id, node_id, generation


class DedupGate:
    """凭证代际/作废/终止三态门（channel 层拒收，不触碰引擎）。

    状态均为提交事件的自然衍生物：活跃代际由 dispatch 观察维护（执行器
    派发材料携带凭证 id），落地/作废/终止由提交裁决回流与宿主同步维护。
    状态集（活跃代际/落地/作废/终止）随实例生命周期单调增长——治理
    （终态实例归档清理）由组合根按实例回收策略承担。凭证 id 解析依赖
    引擎签发契约：instance_id 与 node_id 不含冒号（instance_id 形如
    ``{flow_version[:12]}-{ts}-{counter}`，node_id 为标识符）。
    """

    def __init__(self) -> None:
        self._active: dict[str, int] = {}
        self._landed: set[str] = set()
        self._invalidated: set[str] = set()
        self._terminated: set[str] = set()

    def observe_dispatch(self, credential_id: str) -> None:
        """派发观察：同 key 新代际刷新活跃代（重派语义，设计 §3.1）；
        重派回放（代际不大于当前活跃）不回退代际。格式异常忽略（派发
        侧防御，凭证以引擎签发为准）。"""
        parsed = _parse(credential_id)
        if parsed is None:
            return
        instance_id, node_id, generation = parsed
        base = f"{instance_id}:{node_id}"
        current = self._active.get(base)
        if current is None or generation > current:
            self._active[base] = generation

    def check(self, credential_id: str) -> RejectReason | None:
        """提交拦截：None 即放行（继续引擎裁决）；否则渠道层拒收原因。
        判定序：终止最优先（凭证作废即拒）→ 代际 → 落地/显式作废。"""
        parsed = _parse(credential_id)
        if parsed is None:
            return "credential_invalid"
        instance_id, node_id, generation = parsed
        if instance_id in self._terminated:
            return "instance_terminated"
        active = self._active.get(f"{instance_id}:{node_id}")
        if active is not None and generation != active:
            return "generation_stale"
        if credential_id in self._landed or credential_id in self._invalidated:
            return "credential_invalid"
        return None

    def observe_submission(self, credential_id: str, outcome: SubmitOutcome) -> None:
        """引擎裁决回流（自适应学习）：Accepted → 落地集；Rejected 按
        原因归档——instance_terminated 归档实例、credential_invalid 归档
        凭证；generation_stale 不改本地状态（gate 放行后引擎判旧代属
        防御路径，以引擎事实为准、不引入未观察到的代际）。"""
        if isinstance(outcome, Accepted):
            self._landed.add(credential_id)
            return
        if outcome.reason == "instance_terminated":
            parsed = _parse(credential_id)
            if parsed is not None:
                self._terminated.add(parsed[0])
        elif outcome.reason == "credential_invalid":
            self._invalidated.add(credential_id)

    def mark_terminated(self, instance_id: str) -> None:
        """实例终止同步（组合根职责：cancel 后凭证作废即拒）。"""
        self._terminated.add(instance_id)

    def mark_invalidated(self, credential_id: str) -> None:
        """凭证显式作废同步（SLA 超时/取消等宿主知情场景）。"""
        self._invalidated.add(credential_id)
