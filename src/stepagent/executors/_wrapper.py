"""命名空间内沙箱 wrapper（SCRIPT 沙箱组件；script.py 调用）。

在 ``unshare --net --mount --pid --fork`` 建立的隔离命名空间内执行：
mount 只读根 + 私有 tmpfs → 能力清除 → seccomp 白名单装载 → execve
目标 runtime。全部步骤硬编码——无解禁口子。

argv 约定：``python3 _wrapper.py <mode> <config-json>``；
mode: full（生产唯一路径：mount+capdrop+seccomp+exec）/ seccomp-only
（白名单完备性验证钩子，测试专用——跳过 mount/capdrop）。
"""

from __future__ import annotations

import ctypes
import ctypes.util
import json
import os
import sys

_wrapper_mode_full = "full"
_wrapper_mode_seccomp_only = "seccomp-only"

_SCMP_ACT_KILL_PROCESS = 0x80000000
_SCMP_ACT_ALLOW = 0x7FFF0000

_MS_BIND = 4096
_MS_REC = 16384
_MS_REMOUNT = 32
_MS_RDONLY = 1

_SCMP_CMP_MASKED_EQ = 7
_SCMP_CMP_NE = 5
_AF_UNIX = 1

_SCMP_ACT_ERRNO = 0x00050000  # | errno 低 16 位——EPERM=1

_LINUX_CAPABILITY_VERSION_3 = 3
_CAP_U32S_3 = 2


def _die(msg: str) -> None:
    sys.stderr.write("sandbox wrapper: " + msg + "\n")
    sys.stderr.flush()
    os._exit(126)


def _mount_ro_root_and_tmp() -> None:
    """只读根文件系统（bind + remount ro）+ 私有可写 tmpfs /tmp。"""
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.mount("/", "/", None, _MS_BIND | _MS_REC, None) != 0:
        _die(f"mount bind / failed errno={ctypes.get_errno()}")
    if libc.mount("/", "/", None, _MS_BIND | _MS_REMOUNT | _MS_RDONLY, None) != 0:
        _die(f"remount ro / failed errno={ctypes.get_errno()}")
    if libc.mount("tmpfs", "/tmp", "tmpfs", 0, "mode=1777") != 0:
        _die(f"mount tmpfs /tmp failed errno={ctypes.get_errno()}")


def _drop_capabilities() -> None:
    """capset 全清——runtime 不携带 CAP_SYS_ADMIN（mount 已完成）。"""
    libc = ctypes.CDLL(None, use_errno=True)

    class _CapHeader(ctypes.Structure):
        _fields_ = [("version", ctypes.c_uint32), ("pid", ctypes.c_int32)]

    class _CapData(ctypes.Structure):
        _fields_ = [
            ("effective", ctypes.c_uint32),
            ("permitted", ctypes.c_uint32),
            ("inheritable", ctypes.c_uint32),
        ]

    hdr = _CapHeader(_LINUX_CAPABILITY_VERSION_3, 0)
    data = (_CapData * _CAP_U32S_3)()
    for item in data:
        item.effective = item.permitted = item.inheritable = 0
    if libc.capset(ctypes.byref(hdr), data) != 0:
        _die(f"capset failed errno={ctypes.get_errno()}")


def _seccomp_load(
    allow_base: list[str],
    allow_extra: list[str],
    clone_mask: int,
    deny_eperm: list[str],
) -> None:
    """装载 seccomp 白名单（libseccomp 按名解析；默认杀进程）。

    clone 规则：namespace-flags 掩码比较（位置 1 即杀）——无 userns 逃逸
    口子；socketpair 仅 AF_UNIX；clone3 一律不在白名单（无法过滤结构体
    内 flags；glibc 自动 fallback clone）。
    """
    lib_name = ctypes.util.find_library("seccomp")
    if lib_name is None:
        _die("libseccomp not found")
    seccomp = ctypes.CDLL(lib_name)

    class _ScmpArgCmp(ctypes.Structure):
        _fields_ = [
            ("arg", ctypes.c_uint),
            ("op", ctypes.c_int),
            ("datum_a", ctypes.c_uint64),
            ("datum_b", ctypes.c_uint64),
        ]

    seccomp.seccomp_init.argtypes = [ctypes.c_uint32]
    seccomp.seccomp_init.restype = ctypes.c_void_p
    seccomp.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    seccomp.seccomp_syscall_resolve_name.restype = ctypes.c_int
    seccomp.seccomp_rule_add.argtypes = [
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_int,
        ctypes.c_uint,
    ]
    seccomp.seccomp_rule_add_array.argtypes = [
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_int,
        ctypes.c_uint,
        ctypes.POINTER(_ScmpArgCmp),
    ]
    seccomp.seccomp_load.argtypes = [ctypes.c_void_p]
    seccomp.seccomp_load.restype = ctypes.c_int

    ctx = seccomp.seccomp_init(_SCMP_ACT_KILL_PROCESS)
    if not ctx:
        _die("seccomp_init failed")
    for name in sorted(set(allow_base) | set(allow_extra)):
        nr = seccomp.seccomp_syscall_resolve_name(name.encode())
        if nr < 0:
            continue  # 本机内核不存在的系统调用（跨版本容忍）
        if name == "clone":
            cmp_ = _ScmpArgCmp(0, _SCMP_CMP_MASKED_EQ, clone_mask, 0)
            rc = seccomp.seccomp_rule_add_array(
                ctx, _SCMP_ACT_ALLOW, nr, 1, ctypes.byref(cmp_)
            )
        elif name == "socket":
            # 仅 AF_UNIX 域放行；其余域（AF_INET/AF_INET6 等）EPERM——
            # 网络域 socket 永不成功且脚本可优雅探测（网络禁用语义保持）
            allow_cmp = _ScmpArgCmp(0, _SCMP_CMP_MASKED_EQ, 0xFFFF, _AF_UNIX)
            rc = seccomp.seccomp_rule_add_array(
                ctx, _SCMP_ACT_ALLOW, nr, 1, ctypes.byref(allow_cmp)
            )
            if rc == 0:
                deny_cmp = _ScmpArgCmp(0, _SCMP_CMP_NE, _AF_UNIX, 0)
                rc = seccomp.seccomp_rule_add_array(
                    ctx, _SCMP_ACT_ERRNO | 1, nr, 1, ctypes.byref(deny_cmp)
                )
        elif name == "connect":
            # connect 的 sockaddr 域在指针内不可掩码——全域 EPERM
            rc = seccomp.seccomp_rule_add(ctx, _SCMP_ACT_ERRNO | 1, nr, 0)
        elif name == "socketpair":
            cmp_ = _ScmpArgCmp(0, _SCMP_CMP_MASKED_EQ, 0xFFFF, _AF_UNIX)
            rc = seccomp.seccomp_rule_add_array(
                ctx, _SCMP_ACT_ALLOW, nr, 1, ctypes.byref(cmp_)
            )
        else:
            rc = seccomp.seccomp_rule_add(ctx, _SCMP_ACT_ALLOW, nr, 0)
        if rc != 0:
            _die(f"seccomp_rule_add {name} failed rc={rc}")
    if seccomp.seccomp_load(ctx) != 0:
        _die("seccomp_load failed")


def main() -> None:
    if len(sys.argv) < 3:
        _die("usage: _wrapper.py <mode> <config-json>")
    mode = sys.argv[1]
    config = json.loads(sys.argv[2])
    def _load() -> None:
        _seccomp_load(
            config["allow_base"],
            config["allow_extra"],
            config["clone_mask"],
            config.get("deny_eperm", []),
        )

    if mode == _wrapper_mode_full:
        _mount_ro_root_and_tmp()
        _drop_capabilities()
        _load()
    elif mode == _wrapper_mode_seccomp_only:
        _load()
    else:
        _die("unknown mode")
    runtime_argv = config["runtime_argv"]
    os.execve(runtime_argv[0], runtime_argv, config["env"])


if __name__ == "__main__":
    main()
