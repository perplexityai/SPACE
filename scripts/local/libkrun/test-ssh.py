"""Real local SSH regression. Uses only a temporary deployment and new VM disks."""
from __future__ import annotations
import argparse
import os
from pathlib import Path
import pty
import select
import signal
import subprocess
import tempfile
import time


def smoke(root: Path, bundle: Path, legacy: Path | None) -> None:
    installed = root / "libkrun"
    subprocess.run(["/bin/cp", "-cR", bundle, installed], check=True)
    bundle = installed
    binaries = Path(os.environ.get("CARGO_TARGET_DIR", "target")).resolve() / "debug"
    sock = root / "api.sock"
    env = dict(os.environ, SPACE_LOCAL_SOCKET=str(sock))
    ids: list[str] = []

    def run(name, *args, code=0):
        p = subprocess.run([binaries / name, *args], env=env, capture_output=True,
                           text=True, timeout=45)
        assert p.returncode == code, (name, args, p.returncode, p.stdout, p.stderr)
        return p

    def cli(*args):
        return run("space-local", *args).stdout.strip()

    def create(template):
        sandbox = cli("create", "--template", template)
        ids.append(sandbox)
        return sandbox

    def controller(image):
        proc = subprocess.Popen([binaries / "space-local-svc", "--socket", sock,
                                 "--runtimes", "seatbelt,libkrun", "--libkrun-bundle", image,
                                 "--controller-grace", "30s"], stdout=subprocess.DEVNULL)
        try:
            for _ in range(100):
                if proc.poll() is not None:
                    raise AssertionError("controller exited")
                if sock.exists():
                    try:
                        cli("runtimes")
                        return proc
                    except AssertionError:
                        pass
                time.sleep(.05)
            raise AssertionError("controller not ready")
        except BaseException:
            proc.kill()
            proc.wait()
            raise

    def stop(proc):
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=12)

    ctl = controller(legacy or bundle)
    try:
        if legacy:
            old = create("linux:local")
            cli("start", old)
            stop(ctl)
            ctl = controller(bundle)
            assert "disk has no SSH provisioning" in run("space-ssh", old, code=1).stderr
            cli("stop", old)
            incompatible = run("space-local", "start", old, code=1)
            assert "different guest lifecycle protocols" in incompatible.stderr
            print("old disk retained without SSH after bundle upgrade", flush=True)
        host = create("host:default")
        assert "Seatbelt" in run("space-ssh", host, code=1).stderr
        vm = create("linux:local")
        assert "not running" in run("space-ssh", vm, code=1).stderr
        cli("start", vm)
        command = "id -u; pwd; uname -s; exit 37"
        assert run("space-ssh", vm, command, code=37).stdout.splitlines() == ["2000", "/workspace", "Linux"]
        assert "operator-managed" in run("space-ssh", vm, "spaced active-for --for 1s").stdout
        # Listen only on the operator NIC (169.254.0.25), never wildcard or the workload NIC.
        tcp = cli("exec", vm, "--", "/bin/cat", "/proc/net/tcp", "/proc/net/tcp6")
        assert [f[1] for line in tcp.splitlines() if len(f := line.split()) > 3 and f[1].endswith(":0016") and f[3] == "0A"] == ["1900FEA9:0016"]
        child, terminal = pty.fork()
        if child == 0:
            os.execve(binaries / "space-ssh", ["space-ssh", vm], env)
        try:
            prompt = b""
            deadline = time.monotonic() + 8
            while not prompt.endswith(b"$ "):
                assert select.select([terminal], [], [], max(0, deadline-time.monotonic()))[0], prompt
                prompt += os.read(terminal, 4096)
            os.write(terminal, b"test -t 0 && test -t 1 && exit 42; exit 1\n")
            output = bytearray()
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                pid, status = os.waitpid(child, os.WNOHANG)
                if pid:
                    child = 0
                    assert os.waitstatus_to_exitcode(status) == 42
                    break
                if select.select([terminal], [], [], .1)[0]:
                    try:
                        output.extend(os.read(terminal, 4096))
                    except OSError:
                        pass  # PTY closed; reap on the next iteration.
            else:
                raise AssertionError(f"interactive shell did not exit: {output!r}")
        finally:
            os.close(terminal)
            if child:
                os.kill(child, signal.SIGKILL)
                os.waitpid(child, 0)
        print("interactive PTY, command exit 37, non-root user, TCP :22 on the operator NIC only", flush=True)
        # Kill a real gateway and withhold its replacement in this disposable bundle.
        gateway = bundle / "space-netgtw-svc"
        withheld = bundle / "held-for-test"
        pid = next(int(line.split()[-1]) for line in cli("health", vm).splitlines()
                   if line.split()[:2] == ["net-gateway", "ready"])
        with subprocess.Popen([binaries / "space-ssh", vm, 'echo ready; read word; echo "$word"'],
                              env=env, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as session:
            try:
                assert select.select([session.stdout], [], [], 8)[0] and session.stdout.readline() == "ready\n"
                gateway.rename(withheld)
                os.kill(pid, signal.SIGKILL)
                for _ in range(60):
                    if "restarting" in cli("health", vm):
                        break
                    time.sleep(.05)
                else:
                    raise AssertionError("gateway outage not observed")
                session.stdin.write("still-connected\n")
                session.stdin.flush()
                assert select.select([session.stdout], [], [], 8)[0] and session.stdout.readline() == "still-connected\n"
                assert run("space-ssh", vm, "id -u").stdout.strip() == "2000"
                assert "restarting" in cli("health", vm)
                print("netgtw absent: existing SSH session exchanged data; fresh authenticated login succeeded", flush=True)
            finally:
                if withheld.exists():
                    withheld.rename(gateway)
                session.stdin.close()
        peer = create("linux:local")
        cli("start", peer)
        def auth(sandbox):
            return root / "workspaces" / sandbox / "ssh"
        def endpoint(sandbox):
            aliases = [p for p in (root / "workers").glob("*.auth") if p.resolve() == auth(sandbox).resolve()]
            assert len(aliases) == 1
            return aliases[0].with_suffix(".ssh")
        first = endpoint(vm)
        assert endpoint(peer) != first
        assert "Permission denied" in run("space-ssh", "-i", auth(peer) / "identity", vm, "true", code=255).stderr
        assert "Permission denied" in run("space-ssh", "--user", "root", vm, "true", code=255).stderr
        pin = auth(vm) / "known_hosts"
        original = pin.read_bytes()
        pin.write_bytes((auth(peer) / "known_hosts").read_bytes())
        try:
            assert "Host key verification failed" in run("space-ssh", vm, "true", code=255).stderr
        finally:
            pin.write_bytes(original)
        with subprocess.Popen([binaries / "space-ssh", vm, 'echo ready; read word; echo "reply:$word"'],
                              env=env, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as session:
            assert select.select([session.stdout], [], [], 8)[0] and session.stdout.readline() == "ready\n"
            stop(ctl)
            session.stdin.write("offline\n")
            session.stdin.flush()
            assert select.select([session.stdout], [], [], 8)[0] and session.stdout.readline() == "reply:offline\n"
            assert session.wait(timeout=5) == 0
            ctl = controller(bundle)
        assert run("space-ssh", vm, "id -u").stdout.strip() == "2000"
        cli("stop", vm)
        assert not first.exists() and not first.with_suffix(".auth").is_symlink()
        assert "not running" in run("space-ssh", vm, code=1).stderr
        cli("start", vm)
        assert endpoint(vm) != first and pin.read_bytes() == original
        assert run("space-ssh", vm, "id -u").stdout.strip() == "2000"
        print("cross-VM key and wrong pin rejected; direct session survives controller shutdown; fresh activation fenced", flush=True)
    finally:
        if ctl.poll() is not None:
            ctl = controller(bundle)
        try:
            for sandbox in reversed(ids):
                cli("delete", sandbox)
        finally:
            stop(ctl)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--legacy-bundle", type=Path)
    args = parser.parse_args()
    # Exercise spaces and shell metacharacters without exceeding Darwin's UDS path limit.
    with tempfile.TemporaryDirectory(prefix="ssh $;", dir="/tmp") as tmp:
        smoke(Path(tmp), args.bundle.resolve(), args.legacy_bundle and args.legacy_bundle.resolve())
