# StepAgent

图先于执行的通用流程编排框架：流程图先于执行定义，AI 只出现在图上显式声明的判断节点，其余步骤全部由确定性的脚本、API、模板完成。

- 权威设计：`../design/StepAgent-Design.md`（v1.0 正式版，唯一权威设计）
- 开发规范：`../design/StepAgent-Dev-Spec.md`（模块划分、里程碑 M0–M5、测试规范）
- 需求规格：`../design/StepAgent-Requirements.md`（v1.1，163 条 EARS 需求）
- 技术方案：`../design/StepAgent-Tech-Design.md`（v1.1，已通过独立评审）
- 任务规划：`../design/tasks.md`

## 目录结构

```
src/stepagent/
├── dsl/          # M0a：Flow 装载、字段路径原语、表达式、策略（最底层）
├── validator/    # M0b/M1：14 条校验规则、符号化 may/must 分析（项目地基）
├── engine/       # M2b/M3b：调度内核（激活集/就绪/隔离复活/终态/恢复重放）
├── executors/    # M4b：八种执行器 + Channel 协议（io_port）
├── channel/      # M4c：Guard 拦截、凭证代际去重、渠道适配器
├── persistence/  # M2a/M3a：Store 协议、memory/sqlite 实现（engine 唯一写入口）
└── canvas/       # M5：edges 推导与渲染（纯渲染，零调度参与，任何模块不得依赖）
```

模块依赖严格单向（规范 §3）：`dsl ← validator ← engine ← executors ← channel`，persistence 服务 engine（唯一写入口），canvas 只读 dsl + engine。

## 开发工作流

- 里程碑顺序 M0→M5，每模块在独立 git worktree（`work/<module>` 分支）开发，合入 main 前置条件 = review 通过 + 里程碑验收测试全绿。
- commit 格式：`<模块名>: <摘要>（规则/REQ 引用）`，实现与测试同 commit。
- 本地验证：`ruff check . && mypy && lint-imports && pytest && bash tools/discipline_scan.sh`