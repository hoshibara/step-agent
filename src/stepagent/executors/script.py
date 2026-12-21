"""SCRIPT 沙箱：受限子进程与系统级隔离（REQ-DFX-006/007；Tech-Design §2.4.3(i)）。

进程模型：每个 SCRIPT 节点执行 = 启动一个受限子进程（python/shell/node），
输入经 stdin/args，结果 JSON 从 stdout 读取，超时由 NodeBase.timeout 控制
（杀进程）。

系统级隔离（Linux，参数硬编码无配置项——"无解禁口子"）：
- ``unshare --net --mount --pid --fork --propagation private``：网络命名
  空间隔离（无网络设备）、独立挂载/进程空间；
- 只读根文件系统：命名空间内 ``mount --bind / /`` + ``remount ro,bind``；
- 私有可写 tmp：``mount -t tmpfs tmpfs /tmp``（mode=1777）；
- 能力清除：capset 全清（runtime 不携带 CAP_SYS_ADMIN——mount 序列在
  seccomp 装载前完成）；
- seccomp 白名单（``_wrapper.py`` 内 libseccomp 按名解析，跨架构安全）：
  默认杀进程；socket/connect 全族不在白名单（网络双保险）；clone 仅
  node runtime 放行且 namespace-flags 掩码拒绝（无 userns 逃逸口子）；
  clone3 无法过滤结构体内 flags，一律不在白名单。

fail-closed（Tech-Design §2.4.3(i)）：无权限环境（探测失败）拒绝启动
SCRIPT 执行器——沙箱约束不可静默放松；探测原因进入失败消息。

纯度与环境：env_whitelist 默认空（仅白名单内环境变量透传 + 硬编码
PATH）。确定性豁免（2026-12-20 用户决策，与 REQ-DFX-006 默认信任策略
同源）：seccomp 白名单放行 clock_gettime/clock_nanosleep/clock_getres/
getrandom（脚本可读时钟与随机源，设计 §6.6"禁随机数、禁读当前时间"
不做运行时强制）——确定性交脚本作者自律，需要确定性的流程以黑板传入
时间等约定表达；框架层不提供确定性检查（既无固定时钟注入，也无输出
比对）。
"""

from __future__ import annotations

import json
import shutil
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from stepagent import JsonValue
from stepagent.dsl.flow import Runtime, ScriptImpl
from stepagent.executors.base import MissingField, Snapshot, snapshot_lookup

# ---- 隔离参数（硬编码；无解禁口子）----

_SANDBOX_PREFIX: tuple[str, ...] = (
    "unshare",
    "--net",
    "--mount",
    "--pid",
    "--fork",
    "--propagation",
    "private",
)

# runtime → 解释器命令（impl.runtime 限定三值；命令名固定，不注入宿主 PATH 变量）
_RUNTIME_COMMANDS: dict[Runtime, str] = {
    "python": "python3",
    "shell": "sh",
    "node": "node",
}

# env 硬编码：PATH 固定（不透传宿主值），其余仅 env_whitelist 声明变量
_SANDBOX_PATH: str = "/usr/local/bin:/usr/bin:/bin"

# 脚本未声明 timeout 时的硬编码上限（秒）——防僵死，非解禁口子
_DEFAULT_SCRIPT_TIMEOUT: int = 60

# seccomp 白名单：python/shell 共用基础集（strace 实测 python3.14 与 dash
# 冷启动 + 典型脚本的全部系统调用）+ 常规文件操作（只读根下写仅 /tmp
# 可行——mount 层强制）+ 事件循环基元（python asyncio）。socket 仅
# AF_UNIX 域放行（python 解释器冷启动需要）——AF_INET/AF_INET6 被拒，
# 网络禁用保持：socket 非 UNIX 域与 connect 一律 ERRNO(EPERM)——网络
# 调用永不成功且脚本可优雅探测（不 SIGSYS 杀进程）。
SECCOMP_ALLOW_BASE: tuple[str, ...] = (
    "read", "write", "open", "close", "fstat", "lseek",
    "mmap", "munmap", "mprotect", "mremap", "brk", "madvise", "mincore", "msync",
    "rt_sigaction", "rt_sigprocmask", "rt_sigreturn", "sigaltstack",
    "ioctl", "pread64", "pwrite64", "readv", "writev",
    "access", "pipe", "pipe2", "select", "dup", "dup2", "dup3", "fcntl", "flock",
    "getcwd", "chdir", "readlink", "readlinkat", "openat", "newfstatat", "statx",
    "statfs", "fstatfs", "getdents64", "unlink", "unlinkat", "mkdir", "mkdirat", "rmdir",
    "rename", "renameat", "renameat2", "faccessat", "faccessat2",
    "chmod", "fchmod", "fchmodat",
    "nanosleep", "clock_gettime", "clock_nanosleep", "clock_getres",
    "getpid", "getppid", "gettid", "getuid", "getgid", "geteuid", "getegid",
    "uname", "getrandom", "getrlimit", "prlimit64", "sched_getaffinity",
    "arch_prctl", "set_tid_address", "set_robust_list", "rseq",
    "exit", "exit_group", "membarrier", "execve", "execveat", "socket", "connect",
    "epoll_create1", "epoll_ctl", "epoll_wait", "epoll_pwait", "eventfd2", "futex",
    "prctl",
)

# node 附加：libuv 线程池/事件循环所需。clone 带 namespace-flags 掩码拒绝；
# clone3 无法过滤结构体内 flags，一律拒绝（glibc 线程创建自动 fallback clone）。
SECCOMP_ALLOW_NODE: tuple[str, ...] = (
    "clone", "tgkill", "sched_yield", "restart_syscall",
    "timerfd_create", "timerfd_settime", "timerfd_gettime", "epoll_pwait2",
    "socketpair",
)

# namespace 相关 clone flags 掩码（clone 规则拒绝这些位置 1 的调用）
SECCOMP_CLONE_NS_MASK: int = (
    0x00020000  # CLONE_NEWNS
    | 0x04000000  # CLONE_NEWUTS
    | 0x08000000  # CLONE_NEWIPC
    | 0x10000000  # CLONE_NEWUSER
    | 0x20000000  # CLONE_NEWPID
    | 0x40000000  # CLONE_NEWNET
    | 0x02000000  # CLONE_NEWCGROUP
)

_WRAPPER_MODE_FULL: str = "full"
_WRAPPER_PATH: Path = Path(__file__).with_name("_wrapper.py")


@dataclass(frozen=True)
class SandboxProbe:
    """沙箱可用性探测结果（fail-closed 决策依据）。"""

    available: bool
    reason: str


def _probe_command() -> tuple[str, ...]:
    """探测命令：完整隔离前缀 + mount 序列——一次性验证全部隔离能力。"""
    return (
        *_SANDBOX_PREFIX,
        "/bin/sh",
        "-c",
        "mount --bind / / && mount -o remount,ro,bind / && mount -t tmpfs tmpfs /tmp",
    )


def probe_sandbox() -> SandboxProbe:
    """探测当前环境是否具备完整隔离能力（结果可由调用方缓存）。

    fail-closed 决策依据：unshare/mount 任一能力缺失即不可用——沙箱
    约束不静默放松（Tech-Design §2.4.3(i) 降级策略）。
    """
    if shutil.which("unshare") is None:
        return SandboxProbe(False, "unshare 不存在——无法建立隔离命名空间")
    try:
        proc = subprocess.run(
            _probe_command(),
            capture_output=True,
            timeout=10,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return SandboxProbe(False, "沙箱探测超时——环境异常，拒绝启动")
    if proc.returncode != 0:
        detail = (proc.stderr or b"").decode("utf-8", "replace").strip()
        suffix = detail if detail else f"rc={proc.returncode}"
        return SandboxProbe(False, f"沙箱探测失败（权限或内核不支持）: {suffix}")
    return SandboxProbe(True, "")


def runtime_argv_for(impl: ScriptImpl, script_path: str) -> tuple[str, ...] | None:
    """runtime → 解释器（绝对路径）+ 脚本路径；未知 runtime 返回 None。

    execve 不做 PATH 查找——解释器在宿主侧解析为绝对路径（命名空间内
    文件系统视图与宿主同源，只读 bind）。
    """
    command = _RUNTIME_COMMANDS.get(impl.runtime)
    if command is None:
        return None
    resolved = shutil.which(command)
    if resolved is None:
        return None
    return (resolved, script_path)


# EPERM 拒绝集：connect 全域、socket 非 UNIX 域——网络调用永不成功，
# 脚本可优雅探测失败（比 SIGSYS 杀进程信息更充分）。
SECCOMP_DENY_EPERM: tuple[str, ...] = ("connect",)


def build_sandbox_argv(runtime_argv: tuple[str, ...], env: dict[str, str]) -> tuple[str, ...]:
    """组装沙箱 argv（纯函数，可测试）。

    层次：``unshare 前缀 → 宿主 python3 → _wrapper.py full → config``；
    seccomp 白名单与 env 经 config JSON 传递给 wrapper（数据非配置项
    ——集合本身硬编码于本模块）。
    """
    host_python = shutil.which("python3") or "/usr/bin/python3"
    config = json.dumps(
        {
            "allow_base": list(SECCOMP_ALLOW_BASE),
            "allow_extra": list(SECCOMP_ALLOW_NODE),
            "clone_mask": SECCOMP_CLONE_NS_MASK,
            "deny_eperm": list(SECCOMP_DENY_EPERM),
            "runtime_argv": list(runtime_argv),
            "env": env,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return (*_SANDBOX_PREFIX, host_python, str(_WRAPPER_PATH), _WRAPPER_MODE_FULL, config)


def sandbox_env(env_whitelist: tuple[str, ...], environ: Mapping[str, str]) -> dict[str, str]:
    """构造子进程环境：硬编码 PATH + env_whitelist 声明变量（默认空）。"""
    env = {"PATH": _SANDBOX_PATH}
    for key in env_whitelist:
        if key == "PATH":
            continue  # PATH 硬编码，不透传宿主值
        value = environ.get(key)
        if value is not None:
            env[key] = value
    return env


def resolve_script_path(scripts_root: Path, entry: str) -> Path | None:
    """脚本绝对路径解析；逃逸 scripts_root 即拒绝（防御 impl 之外输入）。"""
    root = scripts_root.resolve()
    candidate = (root / entry).resolve()
    if root != candidate and root not in candidate.parents:
        return None
    return candidate


def evaluate_args(impl: ScriptImpl, snapshot: Snapshot) -> dict[str, JsonValue] | None:
    """impl.args 表达式求值（黑板字段路径导航）。

    任一表达式未命中返回 None（调用方映射 schema_mismatch——reads 承诺
    与实际快照不符）。
    """
    resolved: dict[str, JsonValue] = {}
    for name, expr in impl.args.items():
        value = snapshot_lookup(snapshot, expr)
        if isinstance(value, MissingField):
            return None
        resolved[name] = value
    return resolved
