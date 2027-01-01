"""Opt-in qualification for a managed Linux template, never an ordinary seed."""

import os
import re
import time

from space_smoke.native_files import FileCalls
from space_smoke.native_hardening import NativeHardeningFixture
from space_smoke.registry import scenario
from space_smoke.runtime import SmokeConfigurationError, pause

RUNTIME = "SPACE_SMOKE_CONFINEMENT_RUNTIME"
LEVEL = "SPACE_SMOKE_CONFINEMENT_LEVEL"
SHELL = "/usr/bin/dash"


def _check(test: NativeHardeningFixture, sid: str, expected: str) -> None:
    files = FileCalls(test, sid, test.config.data_plane_url)
    deadline = time.monotonic() + test.config.ready_timeout_seconds
    # A previous acknowledgement can outlive a guest restart. Require a
    # successful operation against this daemon as well as the recorded level.
    while time.monotonic() < deadline:
        config = test.request("GET", f"/v1/sandboxes/{sid}/guest-config").require(200)
        if config.get("confinement_level") is not None:
            assert config["confinement_level"] == expected, config["confinement_level"]
            probe = files.call("read", {"path": SHELL, "length": 1})
            if probe.status == 200:
                assert probe.text == "\x7f", "expected the guest's ELF shell"
                break
            if probe.status not in (412, 503):
                probe.require(200)
        pause(test.config.poll_interval_seconds)
    else:
        raise TimeoutError("managed guest did not acknowledge and serve the profile")

    files.call("read", {"path": "/etc/passwd", "length": 1}).require(403)
    # Never emit file contents. Only a process-tree policy mediates this open.
    script = "if read -r line < /etc/passwd; then exit 0; else exit 7; fi"
    result = test.events(test.command(sid, [SHELL, "-c", script]).require(201))
    exits = [
        e.data.get("exit_code")
        for e in result.events
        if e.data.get("type") == "process_exited"
    ]
    assert exits == [7 if expected == "process_tree" else 0], exits
    denied = test.events(test.command(sid, ["/usr/bin/true"]).require(201))
    error = denied.body.get("error")
    assert denied.status == 400 and isinstance(error, dict), denied.status
    assert {"key": "reason", "value": "command_not_started"} in error.get("details", [])


@scenario(
    "native_contract.guest_confinement",
    api_surfaces=("native",),
    tier="manual",
    manual_reason="Requires a pinned managed Linux guest with merged /usr and an admitted build.",
    rerun_environment=(RUNTIME, LEVEL),
)
def guest_confinement(test: NativeHardeningFixture) -> None:
    """File and executable grants hold at the expected level after create, resume, restore and start."""
    runtime, expected = os.environ.get(RUNTIME), os.environ.get(LEVEL)
    if runtime not in ("firecracker", "cloud-hypervisor") or expected not in (
        "rpc_only",
        "process_tree",
    ):
        raise SmokeConfigurationError(f"set {RUNTIME} and {LEVEL} for this guest")
    # Managed builds publish BLAKE3 references. Both formats require a full digest.
    if not re.fullmatch(r"[^@]+@(?:sha256|blake3):[0-9a-f]{64}", test.config.template):
        raise SmokeConfigurationError("SPACE_TEMPLATE must pin a full artifact digest")
    profile = {
        "read_only": ["/usr"],
        "execute": [SHELL],
        "execute_roots": ["/usr/lib"],
        "minimum_level": "rpc_only",
    }
    sid = test.create_ready(
        {"runtime": runtime, "guest_config": {"confinement": profile}}
    )
    with test.context.phase("create"):
        _check(test, sid, expected)
    for action, state, wake in (
        ("pause", "paused", "resume"),
        ("suspend", "suspended", "restore"),
        ("stop", "stopped", "start"),
    ):
        with test.context.phase(f"{action} and {wake}"):
            for verb, target in ((action, state), (wake, "running")):
                accepted = test.request(
                    "POST",
                    f"/v1/sandboxes/{sid}:{verb}",
                    idempotency_key=test.key(verb),
                ).require(202)
                test.wait_operation(str(accepted["operation_id"]))
                test.wait_sandbox(sid, target)
            _check(test, sid, expected)
