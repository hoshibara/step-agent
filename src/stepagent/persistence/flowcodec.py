"""Flow 存储编解码（§2.2.1 内容寻址；REQ-DFX-015/REQ-PST-008）。

save_flow 的存储文本是 loader 填充的 canonical_json（规范化 JSON：
sort_keys + 紧凑分隔符 + ensure_ascii=False），flow_version =
sha256(canonical_json)（即 ``Flow.version()``）。load_flow 经 dsl 装载器
从文本确定性重建 Flow——同一文本必得同一 Flow（frozen dataclass 由
装载器重建，persistence 不持有第二份模型映射，杜绝双维护漂移）。
"""

from __future__ import annotations

from stepagent.dsl.flow import Flow
from stepagent.dsl.loader import load
from stepagent.persistence.records import FlowVersion


def flow_entry(flow: Flow) -> tuple[FlowVersion, str]:
    """返回 (flow_version, canonical_json)；canonical_json 为空抛 ValueError。

    空 canonical_json 意味着 Flow 未经 dsl 装载器装载——内容寻址对空
    文本失效（全部空文本 Flow 会碰撞同一版本号），fail-fast 拒绝。
    """
    if not flow.canonical_json:
        raise ValueError("Flow.canonical_json 为空——save_flow 只接受经 dsl 装载器装载的 Flow")
    return flow.version(), flow.canonical_json


def parse_flow(text: str) -> Flow:
    """从存储文本重建 Flow；装载失败（存储损坏，理论不可达）抛 ValueError。"""
    result = load(text)
    if result.flow is None:
        raise ValueError(f"存储的 Flow 文本装载失败: {result.errors}")
    return result.flow
