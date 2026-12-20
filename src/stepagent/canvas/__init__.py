"""M5 画布渲染（REQ-CVS-001–005；Tech-Design §2.5.2(7)）。

edges 推导与渲染——纯渲染、零调度参与：只读 dsl（Flow 声明）与运行时
只读视图（RuntimeView，canvas 侧自定义 frozen 结构，不 import engine）；
任何业务模块不得依赖 canvas（import-linter 全程断言）。
"""
