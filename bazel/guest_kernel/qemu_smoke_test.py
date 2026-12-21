"""Hermetic QEMU TCG boot smoke test for the Bazel-built Firecracker guest kernel."""

from __future__ import annotations

import argparse
import hashlib
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from python.runfiles import runfiles
from sysroot import extract_deb_flat_tar, sysroot_ld_so, sysroot_lib_dirs

_KERNEL_VERSION = "6.1.155"
_VFS_HANDOFF_MARKER = "Kernel panic - not syncing: VFS: Unable to mount root fs"

_REQUIRED_NETFILTER_CONFIGS = (
    "CONFIG_NF_TABLES",
    "CONFIG_NF_TABLES_IPV4",
    "CONFIG_NF_TABLES_IPV6",
    "CONFIG_NF_TABLES_INET",
    "CONFIG_NFT_CT",
    "CONFIG_NFT_COMPAT",
    "CONFIG_NFT_REJECT",
    "CONFIG_NFT_REJECT_IPV4",
    "CONFIG_NFT_REJECT_IPV6",
    "CONFIG_NFT_NAT",
    "CONFIG_NFT_MASQ",
    "CONFIG_NFT_REDIR",
    "CONFIG_IP_NF_RAW",
    "CONFIG_IP6_NF_RAW",
    "CONFIG_NETFILTER_XT_MATCH_COMMENT",
    "CONFIG_NETFILTER_XT_MATCH_MULTIPORT",
    "CONFIG_NETFILTER_XT_MATCH_OWNER",
    "CONFIG_NETFILTER_XT_MATCH_MARK",
)


def _verify_sha256(vmlinux: Path, sha256_file: Path) -> str:
    expected_line = sha256_file.read_text(encoding="utf-8").strip()
    parts = expected_line.split()
    if len(parts) != 2 or parts[1] != "vmlinux.bin":
        raise AssertionError(
            f"Unexpected vmlinux.bin.sha256 format: {expected_line!r}"
        )
    digest = hashlib.sha256()
    with vmlinux.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    actual = digest.hexdigest()
    if actual != parts[0]:
        raise AssertionError(
            f"vmlinux.bin sha256 mismatch: expected {parts[0]}, got {actual}"
        )
    return actual


def _verify_config(config_path: Path) -> None:
    lines = set(config_path.read_text(encoding="utf-8").splitlines())
    missing = [
        sym for sym in _REQUIRED_NETFILTER_CONFIGS if f"{sym}=y" not in lines
    ]
    if missing:
        raise AssertionError(
            f"Resolved kernel config missing required netfilter options: {missing}"
        )


def _qemu_command(arch: str, qemu_root: Path, vmlinux: Path) -> list[str]:
    firmware_dirs = [
        qemu_root / "usr/share/qemu",
        qemu_root / "usr/share/seabios",
        qemu_root / "usr/lib/ipxe/qemu",
    ]
    fw_args: list[str] = []
    for directory in firmware_dirs:
        if directory.is_dir():
            fw_args.extend(["-L", str(directory)])

    if arch == "x86_64":
        return [
            str(qemu_root / "usr/bin/qemu-system-x86_64"),
            *fw_args,
            "-machine",
            "pc,accel=tcg",
            "-cpu",
            "max",
            "-m",
            "512M",
            "-nodefaults",
            "-no-reboot",
            "-display",
            "none",
            "-serial",
            "stdio",
            "-kernel",
            str(vmlinux),
            "-append",
            "console=ttyS0 root=/dev/vda reboot=t panic=1",
        ]
    return [
        str(qemu_root / "usr/bin/qemu-system-aarch64"),
        *fw_args,
        "-machine",
        "virt,accel=tcg",
        "-cpu",
        "max",
        "-m",
        "512M",
        "-nodefaults",
        "-no-reboot",
        "-display",
        "none",
        "-chardev",
        "stdio,id=char0",
        "-device",
        "virtio-serial-device",
        "-device",
        "virtconsole,chardev=char0",
        "-kernel",
        str(vmlinux),
        "-append",
        "console=hvc0 root=/dev/vda reboot=t panic=1",
    ]


def _qemu_timeout_seconds() -> int:
    """Return a QEMU subprocess deadline safely below Bazel's TEST_TIMEOUT."""
    raw = os.environ.get("TEST_TIMEOUT", "60")
    try:
        bazel_timeout = int(raw)
    except ValueError:
        bazel_timeout = 60
    return max(10, bazel_timeout - 15)


def _resolve_runfile(rloc: str) -> Path:
    r = runfiles.Create()
    if r is None:
        raise RuntimeError("Bazel runfiles library could not be initialized")
    resolved = r.Rlocation(rloc)
    if not resolved or not Path(resolved).exists():
        raise FileNotFoundError(f"Runfile not found: {rloc} (resolved={resolved!r})")
    return Path(resolved).resolve()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arch", required=True, choices=("x86_64", "aarch64"))
    parser.add_argument("--qemu-tar", required=True)
    parser.add_argument("--vmlinux", required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--config", required=True)
    args = parser.parse_args()

    vmlinux = _resolve_runfile(args.vmlinux)
    sha256_hex = _verify_sha256(vmlinux, _resolve_runfile(args.sha256))
    _verify_config(_resolve_runfile(args.config))
    qemu_tar = _resolve_runfile(args.qemu_tar)

    with tempfile.TemporaryDirectory(prefix="space-guest-kernel-qemu-") as tmp:
        qemu_root = Path(tmp) / "qemu"
        extract_deb_flat_tar(qemu_tar, qemu_root)

        cmd = [
            str(sysroot_ld_so(qemu_root)),
            "--library-path",
            sysroot_lib_dirs(qemu_root),
            *_qemu_command(args.arch, qemu_root, vmlinux),
        ]
        env = {
            "PATH": f"{qemu_root}/usr/bin:{qemu_root}/bin",
            "QEMU_MODULE_DIR": str(qemu_root / "usr/lib/x86_64-linux-gnu/qemu"),
            "LC_ALL": "C",
            "HOME": tmp,
        }
        try:
            proc = subprocess.run(
                cmd,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                errors="replace",
                timeout=_qemu_timeout_seconds(),
                check=False,
            )
            boot_log = proc.stdout
            rc = proc.returncode
        except subprocess.TimeoutExpired as exc:
            if isinstance(exc.stdout, bytes):
                boot_log = exc.stdout.decode("utf-8", errors="replace")
            elif isinstance(exc.stdout, str):
                boot_log = exc.stdout
            else:
                boot_log = ""
            rc = 124

    sys.stdout.write(boot_log)
    sys.stdout.flush()

    if rc not in (0, 124):
        print(f"ERROR: QEMU exited unexpectedly with status {rc}", file=sys.stderr)
        return rc
    version_markers = (
        (f"Linux version {_KERNEL_VERSION}",)
        if args.arch == "x86_64"
        else (
            f"Linux version {_KERNEL_VERSION}",
            f"Not tainted {_KERNEL_VERSION} ",
        )
    )
    if not any(marker in boot_log for marker in version_markers):
        print(
            f"ERROR: guest kernel ({args.arch}) did not report Linux {_KERNEL_VERSION}",
            file=sys.stderr,
        )
        return 1
    if _VFS_HANDOFF_MARKER not in boot_log:
        print(
            f"ERROR: guest kernel ({args.arch}) did not reach the expected VFS handoff",
            file=sys.stderr,
        )
        return 1

    print(
        f"Guest kernel {_KERNEL_VERSION} ({args.arch}) reached the VFS handoff under hermetic QEMU "
        f"(vmlinux.bin={vmlinux.stat().st_size} bytes, sha256={sha256_hex})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
