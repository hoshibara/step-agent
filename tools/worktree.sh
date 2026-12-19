#!/usr/bin/env bash
# worktree 管理脚本（REQ-COL-010–013；Tech-Design §2.10 操作序列）
# 用法：
#   tools/worktree.sh create <module> [基线]   # 创建 ../step-agent-<module>（分支 work/<module>）
#   tools/worktree.sh merge  <module>          # review 通过 + 验收通过后合入 main
#   tools/worktree.sh clean  <module>          # 清理 worktree 与分支（REQ-COL-013）
# 前置约定：
#   - 主 worktree = step-agent/（main 集成分支，唯一合入目标）
#   - worktree 创建基线 = 上游已合入的 main（REQ-COL-012）；缺省为当前 main HEAD
#   - merge 前置：review 通过 + 里程碑验收测试全绿（REQ-COL-034）——由调用方保证
set -euo pipefail
cd "$(dirname "$0")/.."

cmd=${1:?用法: tools/worktree.sh create|merge|clean <module>}
module=${2:?缺少模块名（如 dsl/validator/engine/executors/channel/persistence/canvas）}

case "$cmd" in
create)
    baseline=${3:-main}
    git -C . fetch --all --quiet 2>/dev/null || true
    git worktree add "../step-agent-${module}" -b "work/${module}" "${baseline}"
    echo "已创建 worktree ../step-agent-${module}（分支 work/${module}，基线 ${baseline}）"
    ;;
merge)
    # 在主 worktree（main）合并模块分支
    current=$(git branch --show-current)
    if [ "$current" != "main" ]; then
        echo "合入必须在主 worktree 的 main 分支执行（当前：${current}）" >&2
        exit 1
    fi
    git merge "work/${module}"
    echo "已合入 work/${module} → main；验收测试请在 main 上复跑"
    ;;
clean)
    git worktree remove "../step-agent-${module}"
    git branch -d "work/${module}"
    echo "已清理 worktree 与分支 work/${module}（REQ-COL-013）"
    ;;
*)
    echo "未知命令: ${cmd}" >&2
    exit 1
    ;;
esac