"""StepAgent——图先于执行的通用流程编排框架。

流程图先于执行定义，AI 只出现在图上显式声明的判断节点，其余步骤全部由
确定性的脚本、API、模板完成（设计 §1）。
"""

from typing import TypeAlias

JsonValue: TypeAlias = (
    bool | int | float | str | list["JsonValue"] | dict[str, "JsonValue"] | None
)
