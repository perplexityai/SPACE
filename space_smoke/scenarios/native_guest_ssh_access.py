"""Owner-controlled SSH policy, short-lived CA user cert minting, and revocation."""

from __future__ import annotations

import concurrent.futures
import os
import select
import shlex
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

from space_smoke.native_hardening import NativeHardeningFixture
from space_smoke.registry import scenario

APPLY_TIMEOUT_SECONDS = 30
COMMAND_TIMEOUT_SECONDS = 60


# An OpenSSH ProxyCommand over the relay. The token comes from the environment,
# as `space-ssh --proxy` reads it, so it is in no process's arguments.
_PROXY = """
import os, sys, threading
from websockets.sync.client import connect
headers = {"Authorization": "Bearer " + os.environ["SPACE_API_KEY"]}
with connect(sys.argv[1], additional_headers=headers, max_size=None, proxy=None) as socket:
    def upload():
        while data := os.read(0, 16384):
            socket.send(data)
        socket.close()
    threading.Thread(target=upload, daemon=True).start()
    for data in socket:
        view = memoryview(data)
        while view:
            view = view[os.write(1, view):]
"""


@dataclass
class _SshClient:
    """OpenSSH arguments that sign in with one minted certificate and accept
    only the host key the control plane pinned."""

    options: list[str]
    environment: dict[str, str]

    def run(self, *command: str, tty: bool = False) -> subprocess.CompletedProcess[str]:
        flags = ["-tt"] if tty else []
        return subprocess.run(
            ["ssh", *self.options, *flags, "sandbox", *command],
            env=self.environment, stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=COMMAND_TIMEOUT_SECONDS,
        )

    def start(self, *command: str) -> subprocess.Popen[str]:
        return subprocess.Popen(
            ["ssh", *self.options, "sandbox", *command],
            env=self.environment, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
        )

    def sftp(self, batch: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["sftp", "-b", "-", *self.options, "sandbox"],
            env=self.environment, input=batch,
            capture_output=True, text=True, timeout=COMMAND_TIMEOUT_SECONDS,
        )


def _ssh_client(
    test: NativeHardeningFixture, directory: Path, session: dict[str, object]
) -> _SshClient:
    (directory / "id_ed25519-cert.pub").write_text(str(session["certificate"]) + "\n")
    (directory / "known_hosts").write_text(f"sandbox {session['host_key_public']}\n")
    proxy = directory / "proxy.py"
    proxy.write_text(_PROXY)
    url = test.config.api_url.rstrip("/") + str(session["relay_url"])
    url = url.replace("http://", "ws://", 1).replace("https://", "wss://", 1)
    options = {
        "BatchMode": "yes",
        "CertificateFile": str(directory / "id_ed25519-cert.pub"),
        "ConnectTimeout": "30",
        "GlobalKnownHostsFile": "/dev/null",
        "IdentitiesOnly": "yes",
        "IdentityAgent": "none",
        "IdentityFile": str(directory / "id_ed25519"),
        "LogLevel": "ERROR",
        "ProxyCommand": shlex.join([sys.executable, str(proxy), url]),
        "StrictHostKeyChecking": "yes",
        "User": str(session["user"]),
        "UserKnownHostsFile": str(directory / "known_hosts"),
    }
    arguments = ["-F", "none"]
    for name, value in options.items():
        arguments += ["-o", f"{name}={value}"]
    return _SshClient(arguments, {**os.environ, "SPACE_API_KEY": test.config.token})


def _generate_keypair(directory: Path) -> str:
    key_path = directory / "id_ed25519"
    subprocess.run(
        ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key_path)],
        check=True,
    )
    return key_path.with_suffix(".pub").read_text(encoding="utf-8").strip()


def _verify_session(test: NativeHardeningFixture, ssh: _SshClient, directory: Path) -> None:
    """A login, a terminal and SFTP all act as the certificate's user."""
    login = ssh.run("id -un; echo err >&2; exit 7")
    assert (login.returncode, login.stdout, login.stderr) == (7, "user\n", "err\n"), login

    terminal = ssh.run("test -t 0 && echo terminal", tty=True)
    assert terminal.returncode == 0 and "terminal" in terminal.stdout, terminal

    upload, download = directory / "upload", directory / "download"
    upload.write_bytes(os.urandom(300_000))
    copied = ssh.sftp(f"put {upload} /tmp/ssh-smoke\nget /tmp/ssh-smoke {download}\n")
    assert copied.returncode == 0, copied
    assert download.read_bytes() == upload.read_bytes(), "SFTP changed the file"
    owner = ssh.run("stat -c %U /tmp/ssh-smoke")
    assert owner.stdout == "user\n", f"SFTP wrote as {owner.stdout!r}"
    # The daemon behind SFTP runs as root; the session must not.
    shadow = ssh.sftp(f"get /etc/shadow {directory / 'shadow'}\n")
    assert shadow.returncode != 0 and not (directory / "shadow").exists(), shadow


def _start_ready_session(test: NativeHardeningFixture, ssh: _SshClient) -> subprocess.Popen[str]:
    """Hold a session open, failing if its command does not start in time."""
    process = ssh.start("echo ready; exec sleep 600")

    def stop() -> None:
        process.kill()
        process.wait(timeout=COMMAND_TIMEOUT_SECONDS)

    test.context.scope.defer("stop an SSH client", stop)
    assert process.stdout is not None
    readable, _, _ = select.select([process.stdout], [], [], COMMAND_TIMEOUT_SECONDS)
    assert readable, f"the SSH session was not ready within {COMMAND_TIMEOUT_SECONDS}s"
    line = process.stdout.readline()
    assert line == "ready\n", f"the SSH session started with {line!r}"
    return process


def _record_end(
    test: NativeHardeningFixture, process: subprocess.Popen[str]
) -> concurrent.futures.Future[float]:
    """Note when a session ends, even while the scenario waits for something else."""

    def wait() -> float:
        process.wait()
        return time.monotonic()

    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    test.context.scope.defer("stop watching an SSH client", lambda: executor.shutdown(wait=False))
    return executor.submit(wait)


def _wait_for_guest_config_applied(
    test: NativeHardeningFixture,
    sandbox_id: str,
    target_generation: int,
) -> dict[str, object]:
    deadline = time.monotonic() + APPLY_TIMEOUT_SECONDS
    last_body: dict[str, object] = {}
    while time.monotonic() < deadline:
        resp = test.request("GET", f"/v1/sandboxes/{sandbox_id}/guest-config")
        assert resp.status == 200, f"GET guest-config failed: {resp.status} {resp.body}"
        last_body = resp.body
        applied = int(last_body.get("applied_generation") or 0)
        if applied >= target_generation and last_body.get("apply_state") == "applied":
            return last_body
        time.sleep(0.5)
    raise AssertionError(
        f"guest-config generation {target_generation} did not apply within "
        f"{APPLY_TIMEOUT_SECONDS}s: {last_body}"
    )


@scenario(
    "native_contract.guest_ssh_access",
    api_surfaces=("native",),
    required_tools=("ssh", "sftp", "ssh-keygen"),
)
def run_native_guest_ssh_access(test: NativeHardeningFixture) -> None:
    """SSH opens for its owner, works with stock OpenSSH, and closes a live session."""
    sandbox_id = test.create_ready()

    # 1. Default state is disabled; minting an SSH session is rejected (409).
    initial = test.request("GET", f"/v1/sandboxes/{sandbox_id}/guest-config")
    assert initial.status == 200, f"GET guest-config failed: {initial.status} {initial.body}"
    assert initial.body["effective"]["access"]["ssh"]["value"]["state"] == "disabled"

    with tempfile.TemporaryDirectory() as raw_dir:
        directory = Path(raw_dir)
        pubkey = _generate_keypair(directory)

        denied = test.request(
            "POST",
            f"/v1/sandboxes/{sandbox_id}/ssh-sessions",
            body={"user": "user", "public_key": pubkey},
        )
        assert denied.status == 409, f"expected 409 when SSH disabled, got {denied.status}: {denied.body}"

        # 2. Enable SSH for 5 minutes (time-bound default) and wait for apply.
        enabled = test.request(
            "PUT",
            f"/v1/sandboxes/{sandbox_id}/guest-config/ssh",
            body={"enabled": True, "timeout": 300},
        )
        assert enabled.status == 200, f"PUT guest-config/ssh failed: {enabled.status} {enabled.body}"
        assert enabled.body["effective"]["access"]["ssh"]["value"]["state"] == "enabled"
        assert enabled.body["effective"]["access"]["ssh"]["expires_at"] is not None

        applied = _wait_for_guest_config_applied(
            test,
            sandbox_id,
            int(enabled.body["generation"]),
        )
        fingerprint = applied.get("ssh_host_key_fingerprint")
        assert isinstance(fingerprint, str) and fingerprint.startswith("SHA256:"), (
            f"expected pinned SHA256 host key fingerprint, got {applied}"
        )

        # 3. Mint a short-lived OpenSSH User Certificate for `user`.
        session = test.request(
            "POST",
            f"/v1/sandboxes/{sandbox_id}/ssh-sessions",
            body={"user": "user", "public_key": pubkey, "ttl_seconds": 300},
        )
        assert session.status == 200, f"POST ssh-sessions failed: {session.status} {session.body}"
        cert = session.body.get("certificate", "")
        assert cert.startswith("ssh-ed25519-cert-v01@openssh.com "), (
            f"expected Ed25519 OpenSSH user cert, got {cert[:64]!r}"
        )
        assert session.body.get("host_key_fingerprint") == fingerprint
        assert session.body.get("relay_url") == f"/v1/sandboxes/{sandbox_id}/ssh/relay"

        # 4. Root login is rejected unless allow_root=true.
        root_denied = test.request(
            "POST",
            f"/v1/sandboxes/{sandbox_id}/ssh-sessions",
            body={"user": "root", "public_key": pubkey},
        )
        assert root_denied.status == 403, (
            f"expected 403 for root when allow_root=false, got {root_denied.status}: {root_denied.body}"
        )

        # 5. Stock OpenSSH signs in through the relay.
        ssh = _ssh_client(test, directory, session.body)
        _verify_session(test, ssh, directory)

        # Preserve one connection past the first deadline, then close it at
        # the renewed deadline without an explicit disable.
        expiring = _start_ready_session(test, ssh)
        ended = _record_end(test, expiring)
        path = f"/v1/sandboxes/{sandbox_id}/guest-config/ssh"
        for seconds in (15, 25):
            sent = time.monotonic()
            grant = test.request("PUT", path, body={"enabled": True, "timeout": seconds})
            assert grant.status == 200, grant.body
            _wait_for_guest_config_applied(test, sandbox_id, int(grant.body["generation"]))
        assert expiring.wait(timeout=35) != 0
        elapsed = ended.result(timeout=COMMAND_TIMEOUT_SECONDS) - sent
        assert 23 <= elapsed <= 32, f"renewed SSH session ended after {elapsed:.1f}s"
        assert ssh.run("true").returncode != 0, "expired access still admits a held certificate"

        reopened = test.request("PUT", path, body={"enabled": True, "timeout": 300})
        assert reopened.status == 200, reopened.body
        _wait_for_guest_config_applied(test, sandbox_id, int(reopened.body["generation"]))

        # Disabling SSH ends a live session and refuses new ones, although
        # the certificate is still valid.
        live = _start_ready_session(test, ssh)
        disabled = test.request(
            "PUT",
            f"/v1/sandboxes/{sandbox_id}/guest-config/ssh",
            body={"enabled": False},
        )
        assert disabled.status == 200, f"PUT disable ssh failed: {disabled.status} {disabled.body}"
        _wait_for_guest_config_applied(test, sandbox_id, int(disabled.body["generation"]))

        assert live.wait(timeout=APPLY_TIMEOUT_SECONDS) != 0, "the live session ended cleanly"
        assert ssh.run("true").returncode != 0, "a held certificate still signs in"

        denied_after = test.request(
            "POST",
            f"/v1/sandboxes/{sandbox_id}/ssh-sessions",
            body={"user": "user", "public_key": pubkey},
        )
        assert denied_after.status == 409, (
            f"expected 409 after disabling SSH, got {denied_after.status}: {denied_after.body}"
        )
