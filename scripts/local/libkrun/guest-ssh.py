"""Run OpenSSH on the private guest NIC; netgtw owns host ingress."""
import os
from pathlib import Path
import subprocess


def main():
    # This read-only block device contains the host key and the operator's
    # PUBLIC login key. The operator's private key never enters the VM.
    with open("/dev/vdb", "rb", buffering=0) as seed:
        login, host = seed.read(4096).rstrip(b"\0").split(b"\n", 1)
    # The development ext4 builder imports staging-directory ownership from
    # macOS. OpenSSH requires the whole authorized_keys path to be trusted.
    run = os.open("/run", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fchown(run, 0, 0)
        os.fchmod(run, 0o755)
    finally:
        os.close(run)
    base = Path("/run/space-ssh")
    base.mkdir(mode=0o755, exist_ok=True)
    (base / "authorized_keys").write_bytes(login + b"\n")
    os.chmod(base / "authorized_keys", 0o644)
    with open(os.open(base / "host", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "wb") as key:
        key.write(host)
    Path("/run/sshd").mkdir(mode=0o755, exist_ok=True)
    pts = Path("/dev/pts")
    pts.mkdir(exist_ok=True)
    if not os.path.ismount(pts):
        subprocess.run(["mount", "-t", "devpts", "-o", "gid=5,mode=620,ptmxmode=666", "devpts", str(pts)], check=True)
    config = base / "config"
    config.write_text(
        "ListenAddress 169.254.0.25:22\n"
        "HostKey /run/space-ssh/host\nAuthorizedKeysFile /run/space-ssh/authorized_keys\n"
        "AllowUsers user\nPermitRootLogin no\nAuthenticationMethods publickey\n"
        "PasswordAuthentication no\nKbdInteractiveAuthentication no\nUsePAM no\n"
        "DisableForwarding yes\nPermitTunnel no\nPermitUserRC no\nUseDNS no\n"
    )
    args = ["/usr/sbin/sshd", "-f", str(config)]
    subprocess.run([*args, "-t"], check=True)
    os.execv(args[0], [*args, "-D", "-e"])


if __name__ == "__main__":
    main()
