# HANDOFF：设计一致性修复（第一批）

> 日期：2026-12-21 · 状态：A 类全修完成 + B 类进行中（8/16 项完成）
> 背景：四路独立上下文对比（dsl/validator、engine/persistence、executors/channel、canvas/横切）发现代码实现与权威设计 `../design/StepAgent-Design.md` 的差异。用户决策：**A+B 类全修（代码），A6 按豁免处理，C 类（设计文档回填）暂缓另行安排**。

## 已完成（全绿）

| 项 | 内容 | 关键改动 |
|---|---|---|
| A1+B7a | 缺/空 id 静默放行 + snake_case 缺失 | `dsl/loader.py` id 必填 + `[a-z][a-z0-9_]*` 校验，规则 1 通道；测试 `test_loader.py` |
| A2 | TEMPLATE engine 未限定 mustache | `dsl/loader.py` `_ENGINES` 枚举；canvas fixture jinja→mustache |
| A3 | IO_INGRESS mapping 左值缺失→失败终态 | `validator/basic/r14_impl_exprs.py` 左值逐段 ⊆ input_schema required（anyOf/allOf 全分支保守判定；内容不可得跳过——Guard schema_unknown 拒收使缝隙不可达） |
| A4 | 回填不对应"报成功实际失败" | `engine/protocol.py` RejectReason+schema_mismatch；`engine/scheduler.py` land_submission 挂载对应性前置（无 await 点保持原子裁决），拒绝返回 Rejected、凭证可重提；测试 test_engine_api.py + test_channel_dedup.py |
| A5 | 派发材料缺 decision_schema | `executors/judge_human.py` materials 携带 decision_schema（与 IO_WAIT question_schema 对称） |
| A6 | SCRIPT 确定性豁免 | `executors/script.py`/`script_executor.py` docstring 统一豁免口径（2026-12-20 用户决策，与 REQ-DFX-006 同源；seccomp 白名单保持现状） |
| B7b | 无显式 IO_EGRESS 检查 | `validator/r03_structure.py` 显式规则 3 检查；测试 test_rule03_structure.py |
| B4 | 规则 14 组装引用检查（**实现完成，测试有残留，见下**） | `r14_impl_exprs.py` task_schema/question_schema 内容 mustache 变量 ⊆ reads（守卫管道复用；纯 JSON 零检查；内容不可得跳过） |

## 未完成

### 立即修复（当前红灯，诊断已明确）

1. **2 个测试失败**（`tests/unit/test_rule14.py` TestSchema组装引用检查）：
   - `test_task_schema组装变量越界被拒` / `test_question_schema组装变量越界被拒`：断言 `len(hits)==1` 实得 0——**越界变量 {{ghost}} 未报错，根因待查**。正例（变量在 reads 中）通过，说明 extract_vars+guard_expr 管道工作；疑似 `guard_expr` 对顶层未声明变量的报错行为与模板文本路径（r08 既有越界测试可过）不一致，或 check_expr 对 exists 形式的 optional 判定免除了顶层未声明路径。排查入口：`dsl/expr/check.py` 的 check_expr + `validator/template_vars.py` 的 guard_expr，对照 r08 既有越界用例的差异。
   - `test_纯JSONSchema零检查`、`test_内容不可得跳过`：已被同文件 `egress(...)` target 对齐修复 + wait import 修复解决（本次验证已过），若仍红则同因 1。
2. **ruff 4 处 E501 行超长**：`tests/unit/test_loader.py:314`（snake_case 用例循环行）、`test_rule14.py` 长行——机械换行。
3. **commit 前**必须：`ruff check . && mypy && pytest && bash tools/discipline_scan.sh` 全绿。

### B 类剩余（按优先级）

4. **B1【高】非幂等崩溃窗口人工裁决 API**：`engine/recovery.py:184` 非幂等节点凭 node_started 跳过重放后停在 exec 态，实例永久滞留 running。方案：Engine 增加节点级裁决 API（如 `resolve_node(instance_id, node_id, decision: fail|complete)`），fail 走 on_failure 跳转、complete 提交产出过契约写黑板；恢复时已有 warnings。
5. **B2【中】人工留痕缺"谁"**：`engine/scheduler.py` land_submission decision 只有 {at,payload}；`channel/api.py` submit_reply 签名无提交者参数。方案：submit_reply 增加 submitter 参数（可选），land_submission 落盘 {"who","at","payload"}，填充 DecisionTrace.who（`persistence/records.py:58` 结构已就绪）。
6. **B3【中】channel dispatch 无对外投递**：`channel/api.py:246` DefaultChannel.dispatch 仅内存记录，adapters 未覆盖。方案：注入 DispatchSink（类似 SendTransport 协议），dispatch 经 sink 出站；缺省 NullSink（组合根注入真实通道，wecom 等仍超范围）。
7. **B6【中】运行时告警落盘**：dropped activation/warnings 仅内存（`engine/instance.py:54-55`），崩溃后丢失。方案：`persistence/records.py` LogKind 增告警类条目，scheduler 落盘，recovery 重放重建。
8. **B7c【低】error 内置 schema**：设计 §8 要求框架内置 schema（code 枚举已有 `engine/activation.py:17`），缺 schema 文档与注入自校验。方案：内置 ERROR_SCHEMA 常量 + build_snapshot 注入时自校验。
9. **B7d【低】timeout 生效**：`executors/io_egress.py` 不读 node.timeout（send 无时限）；`judge_model.py` 不应用 timeout（依赖 ModelClient）。对照 api_client.py:182 与 script_executor.py:151 的既有实现补齐。
10. **B7e【低】on_failure 优先于 on_timeout 显式化**：现由凭证生命周期互斥近似（§7"同时触发"不可构造）。方案：scheduler 超时裁决处显式检查失败跳转在途 + 测试锁定裁决序。
11. **B5【中】RuntimeView 适配层**：canvas 运行时叠加无数据来源（engine 仅导出 status）。方案：engine/api.py 增只读导出（node_states+written_paths），canvas/runtime.py 增 from_engine_state 适配（canvas→engine import 需确认 importlinter 契约允许，规范 §3 允许"canvas 只读 dsl+engine"）。

### 收尾

12. **全量验证 + 独立 subagent review**：按用户纪律，全部修改后派全新上下文 subagent 对本轮 16 项修复做独立评审（对照权威设计逐项核验），提炼汇报。
13. **C 类回填设计（用户已定暂缓）**：C1 图版本化（内容寻址+实例绑定已实现，需设计补决策）、C2 severity 格式、C3 触发载荷不落盘语义、C4 挂起恢复 SLA 全额重算——回填 `../design/StepAgent-Design.md` §13 或补决策记录。

## 已知豁免（非缺陷，勿"修复"）

- SCRIPT 沙箱隔离与确定性（REQ-DFX-006 + §6.6 确定性）：用户 2026-12-20 决策豁免，seccomp 白名单保持现状。
- C 类实现先行（flow_version/severity/触发载荷语义）：等设计侧定案，不回改代码。