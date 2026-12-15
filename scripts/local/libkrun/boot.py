"""Trusted entrypoint inside the Linux disk. Never runs on the host."""
import os
import signal
from pathlib import Path
import select
import subprocess
import sys


def main():
    for nic in Path("/sys/class/net").glob("eth*"):
        subprocess.run(["/usr/local/lib/space/guest-link", nic.name], check=True)
        with open("/etc/resolv.conf", "w") as resolv:
            resolv.write("nameserver 1.1.1.1\nnameserver 8.8.8.8\n")
    os.makedirs("/workspace/.tmp", exist_ok=True)
    for path in ["/workspace", "/workspace/.tmp"]:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fchown(fd, 2000, 2000)
            os.fchmod(fd, 0o700)
        finally:
            os.close(fd)
    # The hypervisor power button is a lifecycle device, not a vsock service.
    events = [p.name for p in Path("/sys/class/virtio-ports").glob("vport*")
              if (p / "name").exists() and (p / "name").read_text().strip() == "space.power"]
    if len(events) != 1:
        raise RuntimeError(f"expected one libkrun power button; found {events}")
    with open("/dev/" + events[0], "rb", buffering=0) as power:
        ssh = None
        if os.path.exists("/dev/vdb"):
            ssh = subprocess.Popen([sys.executable, "/usr/local/lib/space/guest-ssh.py"])
        daemon = subprocess.Popen(["/usr/local/sbin/spaced-svc"])
        while daemon.poll() is None:
            if ssh is not None and ssh.poll() is not None:
                return 1
            if not select.select([power], [], [], .25)[0]:
                continue
            if power.read(1) != b"S":
                continue
            daemon.send_signal(signal.SIGTERM)
            try:
                daemon.wait(timeout=3)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait()
            os.sync()
            return 0
        return daemon.returncode or 1


if __name__ == "__main__":
    sys.exit(main())
