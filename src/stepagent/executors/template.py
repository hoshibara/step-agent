"""TEMPLATE 纯渲染（REQ-EXE-060–062；设计 §6.7）。

自实现 mustache 纯替换子集：``{{var}}`` 变量、``{{#var}}...{{/var}}``
正向 section、``{{^var}}...{{/var}}`` 反向 section、``{{!...}}`` 注释；
变量名为点分路径（``\\.`` 转义同 dsl 字段路径规范）。三花括号、partial
（``{{>``）、``{{&``、隐式迭代器（``{{.}}``）超出子集——保守拒绝。禁止
函数调用、网络访问、任意表达式求值（标签名只接受字段路径语法，非法
字符直接拒绝）。

变量语法与静态校验共享（validator/template_vars.py 同一标签正则与命名
规范）——一致性由交叉验证测试锁定（提取路径集合逐一同构）；渲染器不
import validator（依赖方向：executors 只依赖 engine/dsl）。

section 语义（保守子集，确定性优先）：
- 正向 section 真值 = 非 None、非 False、非空 list、非空 dict；
- list 真值时循环渲染 body（元素不注入上下文——受限子集内变量恒为
  绝对路径，循环重复渲染相同 body，仅用于重复片段）；
- 反向 section = 缺失或假值才渲染。

strict 语义（impl.strict，loader 缺省 true）：变量缺失（含被缺失的正向
section 守卫的子变量）抛 ``TemplateRenderError`` → Failed(schema_mismatch)
——模板与数据不匹配的设计期错误在运行时暴露；strict=False 缺失变量
渲染空字符串。语法非法（超出受限子集/未闭合 section）与 strict 无关
——一律 ``TemplateRenderError``，由执行器映射 infra_failure（impl 资产
缺陷属部署错误，不静默）。
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass

from stepagent import JsonValue
from stepagent.dsl.flow import TemplateImpl
from stepagent.dsl.path import parse_path
from stepagent.dsl.refs import parse_ref
from stepagent.engine.protocol import (
    ExecutionContext,
    ExecutorOutcome,
    Failed,
    Produced,
)
from stepagent.executors.base import MissingField, Snapshot, snapshot_lookup
from stepagent.persistence.records import WriteOp

_TAG = re.compile(r"\{\{(.+?)\}\}", re.DOTALL)

# 受限子集唯一引擎名（impl.engine；其他渲染引擎加载期应被拒，运行期防御）。
_SUPPORTED_ENGINES: frozenset[str] = frozenset({"mustache"})


class TemplateRenderError(Exception):
    """模板渲染失败（语法超出受限子集 / strict 变量缺失）。"""


# ---- 模板语法解析（与 validator.template_vars 共享同一变量语法）----


@dataclass(frozen=True)
class _TextNode:
    text: str


@dataclass(frozen=True)
class _VarNode:
    path: str


@dataclass(frozen=True)
class _SectionNode:
    path: str
    inverted: bool
    children: tuple[_Node, ...]


_Node = _TextNode | _VarNode | _SectionNode

# token 流项：(kind, name, literal)——kind: var/section/inverted/close/空（文本段）。
_Token = tuple[str, str, str]


def _tokens(text: str) -> list[_Token]:
    """标签流扫描：文本字面段与标签分类交替出现。"""
    tokens: list[_Token] = []
    pos = 0
    for match in _TAG.finditer(text):
        literal = text[pos : match.start()]
        if literal:
            tokens.append(("", "", literal))
        pos = match.end()
        tag = match.group(1).strip()
        if tag.startswith("!"):
            continue
        if tag.startswith("#"):
            tokens.append(("section", tag[1:].strip(), ""))
        elif tag.startswith("^"):
            tokens.append(("inverted", tag[1:].strip(), ""))
        elif tag.startswith("/"):
            tokens.append(("close", tag[1:].strip(), ""))
        else:
            if (
                tag.startswith("{")
                or tag.startswith(">")
                or tag.startswith("&")
                or not tag
                or tag == "."
            ):
                raise TemplateRenderError(f"模板语法超出受限子集: {tag!r}")
            tokens.append(("var", tag, ""))
    tail = text[pos:]
    if tail:
        tokens.append(("", "", tail))
    return tokens


def _check_name(name: str) -> None:
    if not name:
        raise TemplateRenderError("模板变量名为空")
    try:
        parse_path(name)
    except ValueError as exc:
        raise TemplateRenderError(f"模板变量名 {name!r} 非法: {exc}") from exc


def _parse(text: str) -> tuple[_Node, ...]:
    """标签流解析为渲染树（栈式构建；闭合不匹配/未闭合即抛错）。"""
    root: list[_Node] = []
    # 栈项：(name, inverted, children_list, 宿主列表)——占位节点在宿主列表
    # 尾部，闭合时原地替换为完整 _SectionNode（嵌套安全）。
    stack: list[tuple[str, bool, list[_Node], list[_Node]]] = []
    open_order: list[str] = []
    for kind, name, literal in _tokens(text):
        host = stack[-1][2] if stack else root
        if literal:
            host.append(_TextNode(literal))
            continue
        if kind == "section" or kind == "inverted":
            _check_name(name)
            host.append(_SectionNode(name, kind == "inverted", ()))
            stack.append((name, kind == "inverted", [], host))
            open_order.append(name)
        elif kind == "close":
            if not stack or stack[-1][0] != name:
                raise TemplateRenderError(f"section 闭合不匹配: {name!r}")
            open_name, inverted, children, parent = stack.pop()
            open_order.pop()
            parent[-1] = _SectionNode(open_name, inverted, tuple(children))
        else:
            _check_name(name)
            host.append(_VarNode(name))
    if stack:
        raise TemplateRenderError(f"section 未闭合: {open_order[-1]!r}")
    return tuple(root)


def template_paths(text: str) -> tuple[str, ...]:
    """提取模板引用的全部路径（变量 + section 名，去重保序）。

    渲染与静态校验共享同一变量语法的交叉验证锚点：与
    validator.template_vars.extract_vars 的提取集合同构（existence_only
    与否不影响路径集合）。
    """
    ordered: list[str] = []
    seen: set[str] = set()
    for kind, name, _literal in _tokens(text):
        if not kind or kind == "close":
            continue
        _check_name(name)
        if name not in seen:
            seen.add(name)
            ordered.append(name)
    return tuple(ordered)


# ---- 渲染求值 ----


def _truthy(value: JsonValue | None) -> bool:
    """section 真值：非 None、非 False、非空 list、非空 dict。"""
    if value is None or value is False:
        return False
    if isinstance(value, (list, dict)) and not value:
        return False
    return True


def _stringify(value: JsonValue | None) -> str:
    """变量渲染为文本：标量原样（bool → true/false，null → 空），集合
    序列化为紧凑 JSON（确定性、无损——受限子集不做 HTML 转义）。"""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return json.dumps(value)
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _resolve(nodes: tuple[_Node, ...], snapshot: Snapshot, strict: bool) -> str:
    """渲染树求值；strict 下引用路径缺失抛 TemplateRenderError。"""
    out: list[str] = []
    for node in nodes:
        if isinstance(node, _TextNode):
            out.append(node.text)
        elif isinstance(node, _VarNode):
            value = snapshot_lookup(snapshot, node.path)
            if isinstance(value, MissingField):
                if strict:
                    raise TemplateRenderError(f"strict 模式变量缺失: {node.path}")
                out.append("")
            else:
                out.append(_stringify(value))
        else:
            found = snapshot_lookup(snapshot, node.path)
            if isinstance(found, MissingField):
                present = False
                truthy = False
            else:
                present = True
                truthy = _truthy(found)
            if truthy and not node.inverted:
                body = _resolve(node.children, snapshot, strict)
                out.append(body * len(found) if isinstance(found, list) else body)
            elif not truthy and node.inverted:
                out.append(_resolve(node.children, snapshot, strict))
            elif not present and not node.inverted and strict:
                # 正向 section 引用的路径整体缺失：子变量随之缺失——
                # strict 要求变量完备，缺失即失败（与变量同码）。
                referenced = _collect_paths(node.children)
                if referenced:
                    raise TemplateRenderError(
                        f"strict 模式变量缺失: {sorted(referenced)[0]}"
                    )
    return "".join(out)


def _collect_paths(nodes: tuple[_Node, ...]) -> set[str]:
    """收集渲染树引用的全部路径（含嵌套 section 名）。"""
    paths: set[str] = set()
    for node in nodes:
        if isinstance(node, _VarNode):
            paths.add(node.path)
        elif isinstance(node, _SectionNode):
            paths.add(node.path)
            paths |= _collect_paths(node.children)
    return paths


def render_mustache(text: str, snapshot: Snapshot, strict: bool) -> str:
    """mustache 纯替换渲染（TEMPLATE / prompt / 出站模板共用原语）。

    strict=True：任何引用路径缺失抛 TemplateRenderError；strict=False：
    缺失变量渲染空字符串、缺失 section 不渲染。语法非法与 strict 无关。
    """
    return _resolve(_parse(text), snapshot, strict)


class TemplateExecutor:
    """TEMPLATE 执行器（纯函数式渲染；idempotent 固定 true 由加载期固定）。"""

    def __init__(self, templates: Mapping[str, str]) -> None:
        self._templates: Mapping[str, str] = dict(templates)

    async def execute(self, ctx: ExecutionContext) -> ExecutorOutcome:
        try:
            return await self._run(ctx)
        except TemplateRenderError as exc:
            return Failed("schema_mismatch", f"节点 {ctx.node.id} 模板渲染失败: {exc}")
        except Exception as exc:  # 统一映射（与基座同构；BLE 语义即本层职责）
            return Failed(
                "infra_failure",
                f"节点 {ctx.node.id} 执行器内部异常: {type(exc).__name__}: {exc}",
            )

    async def _run(self, ctx: ExecutionContext) -> ExecutorOutcome:
        node = ctx.node
        if node.type != "TEMPLATE":
            return Failed("infra_failure", f"节点 {node.id} 类型 {node.type} 非 TEMPLATE")
        impl = node.impl
        if not isinstance(impl, TemplateImpl):
            return Failed("infra_failure", f"节点 {node.id} impl 非 TemplateImpl")
        if impl.engine not in _SUPPORTED_ENGINES:
            return Failed(
                "infra_failure",
                f"节点 {node.id} 渲染引擎 {impl.engine!r} 超出受限子集",
            )
        try:
            ref = parse_ref(impl.template)
        except Exception as exc:  # 引用解析防御（加载期已校验，运行期兜底）
            return Failed("infra_failure", f"节点 {node.id} 模板引用非法: {exc}")
        text = self._templates.get(ref.name)
        if text is None:
            return Failed(
                "infra_failure", f"节点 {node.id} 模板资产缺失: {impl.template}"
            )
        # loader 契约：strict None 缺省 true（§6.7 默认 strict）
        strict = True if impl.strict is None else impl.strict
        rendered = render_mustache(text, ctx.snapshot, strict)
        if len(node.writes) != 1:
            return Failed(
                "infra_failure",
                f"节点 {node.id} 渲染产物要求单一 writes 路径，声明 {len(node.writes)} 条",
            )
        target = node.writes[0]
        return Produced(writes=(WriteOp(path=target, value=rendered),))
