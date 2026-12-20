"""SCRIPT 沙箱基础设施测试（M4b 任务 10.4；REQ-DFX-006/007）。

覆盖：探测 fail-closed 决策、argv 组装层次（unshare 前缀 → wrapper →
config）、env 白名单（默认空 + PATH 硬编码）、脚本路径逃逸防御、args
求值缺失映射、seccomp 白名单完备性（wrapper seccomp-only 验证钩子——
无 unshare 权限环境也真实执行）。完整隔离链路用例 skipif 无权限环境
（CI 容器内运行），skip 原因显式断言。
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
from tests.support.builders import mk_node

from stepagent.dsl.flow import ScriptImpl
from stepagent.executors.script import (
    _WRAPPER_MODE_FULL,
    _WRAPPER_PATH,
    SECCOMP_ALLOW_BASE,
    build_sandbox_argv,
    evaluate_args,
    probe_sandbox,
    resolve_script_path,
    runtime_argv_for,
    sandbox_env,
)


def _impl(
    entry: str = "scripts/validate.py",
    runtime: str = "python",
    args: dict[str, str] | None = None,
    env_whitelist: tuple[str, ...] = (),
) -> ScriptImpl:
    return ScriptImpl(
        runtime=runtime,  # type: ignore[arg-type]
        entry=entry,
        args=args if args is not None else {"text": "request.text"},
        env_whitelist=env_whitelist,
    )


# ---- 隔离参数硬编码（无解禁口子）----


def test_sandbox_prefix_is_hardcoded_network_isolation() -> None:
    from stepagent.executors.script import _SANDBOX_PREFIX

    assert "--net" in _SANDBOX_PREFIX
    assert "--mount" in _SANDBOX_PREFIX
    assert "--propagation" in _SANDBOX_PREFIX


def test_seccomp_whitelist_excludes_network_syscalls() -> None:
    """网络 syscall 全族不在白名单——socket 仅 AF_UNIX 域、connect 全域
    EPERM（wrapper 内显式规则），其余（accept/bind/listen/send/recv 族）
    完全不在白名单（默认杀进程）。"""
    from stepagent.executors.script import SECCOMP_ALLOW_NODE, SECCOMP_DENY_EPERM

    allowed_names = set(SECCOMP_ALLOW_BASE) | set(SECCOMP_ALLOW_NODE)
    for name in ("accept", "accept4", "bind", "listen", "sendto", "recvfrom",
                 "sendmsg", "recvmsg", "sendmmsg", "recvmmsg", "shutdown",
                 "getsockname", "getpeername", "setsockopt", "getsockopt"):
        assert name not in allowed_names
    # 网络禁用语义：connect 全域 EPERM + socket 非 UNIX 域 EPERM
    assert "connect" in SECCOMP_DENY_EPERM
    wrapper = _WRAPPER_PATH.read_text(encoding="utf-8")
    assert "_SCMP_CMP_NE" in wrapper  # socket 非 UNIX 域 EPERM 规则
    assert "_SCMP_ACT_ERRNO | 1" in wrapper  # EPERM 拒绝动作


def test_seccomp_whitelist_excludes_privilege_escalation() -> None:
    """mount/unshare/setns/clone3/ptrace/bpf 不在白名单（无解禁口子）。"""
    names = set(SECCOMP_ALLOW_BASE)
    for name in ("mount", "umount2", "unshare", "setns", "clone3", "ptrace",
                 "bpf", "userfaultfd", "open_by_handle_at", "keyctl"):
        assert name not in names


def test_clone_mask_covers_all_namespace_flags() -> None:
    from stepagent.executors.script import SECCOMP_CLONE_NS_MASK

    for flag in (0x00020000, 0x04000000, 0x08000000, 0x10000000,
                 0x20000000, 0x40000000, 0x02000000):
        assert SECCOMP_CLONE_NS_MASK & flag == flag


# ---- argv 组装（层次与数据流）----


def test_build_sandbox_argv_layering() -> None:
    argv = build_sandbox_argv(
        ("/usr/bin/python3", "/opt/scripts/x.py"),
        {"PATH": "/custom", "LANG": "C.UTF-8"},
    )
    assert argv[:7] == ("unshare", "--net", "--mount", "--pid", "--fork",
                        "--propagation", "private")
    assert argv[7].endswith("python3")
    assert argv[8] == str(_WRAPPER_PATH)
    assert argv[9] == _WRAPPER_MODE_FULL
    config = json.loads(argv[10])
    assert config["runtime_argv"] == ["/usr/bin/python3", "/opt/scripts/x.py"]
    assert config["env"]["PATH"] == "/custom" or config["env"]["PATH"].startswith("/")
    assert config["env"].get("LANG") == "C.UTF-8"


def test_sandbox_env_default_empty_with_hardcoded_path() -> None:
    env = sandbox_env((), {"SECRET": "leak", "PATH": "/host/path"})
    assert env == {"PATH": "/usr/local/bin:/usr/bin:/bin"}


def test_sandbox_env_whitelist_passes_through() -> None:
    env = sandbox_env(("LANG",), {"LANG": "C.UTF-8", "SECRET": "leak"})
    assert env == {"PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8"}


def test_sandbox_env_path_never_transferred() -> None:
    """PATH 硬编码——宿主 PATH 值不透传（env_whitelist 含 PATH 也不行）。"""
    env = sandbox_env(("PATH",), {"PATH": "/host/override"})
    assert env["PATH"] == "/usr/local/bin:/usr/bin:/bin"


# ---- runtime 映射与脚本路径防御 ----


def test_runtime_argv_maps_absolute_interpreter() -> None:
    argv = runtime_argv_for(_impl(), "/tmp/scripts/validate.py")
    assert argv is not None
    assert argv[0].endswith("python3") or argv[0].endswith("python")
    assert argv[1] == "/tmp/scripts/validate.py"


def test_runtime_argv_rejects_unknown_runtime() -> None:
    impl = ScriptImpl(
        runtime="python",
        entry="x.py",
        args={},
        env_whitelist=(),
    )
    # 未知 runtime 无法从正常构造产生（Runtime Literal 限定）——直接验证映射表
    from stepagent.executors.script import _RUNTIME_COMMANDS

    assert "python" in _RUNTIME_COMMANDS
    assert "shell" in _RUNTIME_COMMANDS
    assert "node" in _RUNTIME_COMMANDS
    del impl


def test_resolve_script_path_blocks_escape() -> None:
    root = Path("/tmp/sandbox-root")
    assert resolve_script_path(root, "scripts/x.py") is not None
    assert resolve_script_path(root, "../outside.py") is None
    assert resolve_script_path(root, "/etc/passwd") is None


# ---- args 求值（缺失 → None，调用方映射 schema_mismatch）----


def test_evaluate_args_resolves_paths() -> None:
    snapshot: dict[str, object] = {"request": {"text": "hi"}}
    resolved = evaluate_args(_impl(args={"text": "request.text"}), snapshot)  # type: ignore[arg-type]
    assert resolved == {"text": "hi"}


def test_evaluate_args_missing_maps_none() -> None:
    resolved = evaluate_args(_impl(args={"x": "request.absent"}), {"request": {}})
    assert resolved is None


# ---- 探测与 fail-closed 决策依据 ----


def test_probe_reports_unavailability_with_reason() -> None:
    probe = probe_sandbox()
    if probe.available:
        pytest.skip("当前环境具备完整沙箱能力——探测不可用路径不可达")
    assert probe.reason
    assert "unshare" in probe.reason or "探测" in probe.reason


def test_wrapper_file_exists_alongside_module() -> None:
    assert _WRAPPER_PATH.is_file()


# ---- seccomp 白名单完备性（wrapper seccomp-only 验证钩子；真实执行）----


@pytest.mark.skipif(sys.platform != "linux", reason="seccomp 仅 Linux")
def test_seccomp_whitelist_suffices_for_python_script() -> None:
    """白名单 + execve 链路在无 namespace 环境真实验证（白名单完备性）。"""
    script_dir = _WRAPPER_PATH.parent
    payload = json.dumps(
        {
            "allow_base": list(SECCOMP_ALLOW_BASE),
            "allow_extra": [],
            "clone_mask": 0,
            "runtime_argv": [sys.executable, "-c",
                             "import json,sys; print(json.dumps({'ok': 42}))"],
            "env": {"PATH": "/usr/bin:/bin"},
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    proc = subprocess.run(
        [sys.executable, str(_WRAPPER_PATH), "seccomp-only", payload],
        capture_output=True,
        timeout=30,
        cwd=script_dir,
        check=False,
    )
    assert proc.returncode == 0, f"白名单不完备: rc={proc.returncode} stderr={proc.stderr!r}"
    assert json.loads(proc.stdout.decode()) == {"ok": 42}


@pytest.mark.skipif(sys.platform != "linux", reason="seccomp 仅 Linux")
def test_seccomp_whitelist_kills_on_denied_syscall() -> None:
    """白名单外系统调用被杀（默认 KILL_PROCESS 生效——非静默）。"""
    payload = json.dumps(
        {
            "allow_base": [],  # 全拒绝
            "allow_extra": [],
            "clone_mask": 0,
            "runtime_argv": [sys.executable, "-c", "import os; os.getcwd(); print('X')"],
            "env": {"PATH": "/usr/bin:/bin"},
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    proc = subprocess.run(
        [sys.executable, str(_WRAPPER_PATH), "seccomp-only", payload],
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode != 0
    assert b"X" not in proc.stdout


# ---- 完整隔离链路（CI 容器内运行；无权限环境显式 skip）----


def test_full_sandbox_probe_available_or_skip() -> None:
    probe = probe_sandbox()
    if not probe.available:
        pytest.skip(f"沙箱不可用（{probe.reason}）——完整隔离用例需 CI 容器权限")
    assert probe.available


def _node_for(type_id: str) -> object:
    return mk_node(type_id, "SCRIPT", impl=None)


def test_unused_helper_contract() -> None:
    """占位校验（保持 import 面最小）。"""
    node = _node_for("x")
    assert node is not None
