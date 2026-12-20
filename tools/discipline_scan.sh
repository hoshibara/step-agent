#!/usr/bin/env bash
# 纪律静态检查（REQ-COL-050/054、REQ-DFX-012；Tech-Design §2.9）
# 1) 场景词扫描：engine/ 与 validator/ 源码中（注释以外的部分）禁止出现
#    场景词与 stage/颜色——引擎只认节点声明，不读任何标注。
#    白名单：行内 '#' 之后的部分（注释中的规则引用）。
# 2) 兜底机制扫描：全仓库禁止 max_iterations/max_duration/watchdog
#    ——死锁/活性问题一律校验器设计期拦截，运行时零兜底（REQ-COL-054）。
set -uo pipefail
cd "$(dirname "$0")/.."

fail=0

# ---- 场景词扫描 ----
pattern='confidence|工单|审批|stage|颜色'
# 文件级白名单：语义标注 lint 规则是唯一合法消费点（设计 §12 规则 10——
# 校验标注矩阵必须读写标注名；其余 validator/engine 代码零容忍）
whitelist='src/stepagent/validator/basic/r10_phase_matrix.py'
while IFS= read -r line; do
    file=${line%%:*}
    if [ "$file" = "$whitelist" ]; then
        continue
    fi
    rest=${line#*:}
    # 去掉行内注释（'#' 之后）再判定
    code=${rest%%#*}
    if printf '%s' "$code" | grep -qiE "$pattern"; then
        echo "纪律违例（场景词/stage/颜色）: $line" >&2
        fail=1
    fi
done < <(grep -rniIE "$pattern" --include='*.py' src/stepagent/engine src/stepagent/validator || true)

# ---- 兜底机制扫描 ----
# 全仓库受控文件（git ls-files）扫描；排除本脚本自身（脚本内含关键词字面量，非机制实现）
if git ls-files | grep -v '^tools/discipline_scan.sh$' | tr '\n' '\0' | xargs -0 grep -niE 'max_iterations|max_duration|watchdog' 2>/dev/null; then
    echo "纪律违例（运行时兜底机制：max_iterations/max_duration/watchdog）" >&2
    fail=1
fi

if [ "$fail" -ne 0 ]; then
    echo "纪律静态检查未通过（REQ-COL-050/054）" >&2
    exit 1
fi
echo "纪律静态检查通过"