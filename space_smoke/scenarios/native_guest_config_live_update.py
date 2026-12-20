"""Native live guest_config privilege_elevation enforcement and suspend/restore persistence."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Protocol, cast

import space_smoke as smoke
from space_smoke.capabilities import CommandSandbox


class _GuestConfigSandbox(CommandSandbox, Protocol):
    def patch_guest_config(self, patch: Mapping[str, object]) -> None: ...

    def get_guest_config(self) -> dict[str, object]: ...

    def suspend(self) -> None: ...

    def wake(self) -> None: ...


ALLOWED = "allowed"
DENIED = "denied"

_CONVERGENCE_TIMEOUT_SECONDS = 15.0
_POLL_INTERVAL_SECONDS = 0.5
_BOOT_ID_COMMAND = "cat /proc/sys/kernel/random/boot_id"
_SUDO_PROBE_COMMAND = (
    f"if sudo -n id -u >/dev/null 2>&1; then printf {ALLOWED}; else printf {DENIED}; fi"
)


def _effective_privilege_elevation(document: Mapping[str, object]) -> str | None:
    effective = document.get("effective")
    access = effective.get("access") if isinstance(effective, dict) else None
    elevation = access.get("privilege_elevation") if isinstance(access, dict) else None
    value = elevation.get("value") if isinstance(elevation, dict) else None
    return value if isinstance(value, str) else None


def _setting_patch(privilege_elevation: str | None) -> dict[str, object]:
    if privilege_elevation is None:
        return {"mode": "inherit_template_default"}
    return {"mode": "set", "value": privilege_elevation}


def _wait_for_guest_config_converged(
    test: smoke.CommandSandboxFixture,
    sandbox: _GuestConfigSandbox,
    *,
    privilege_elevation: str | None,
    expected_effective: str,
) -> dict[str, object]:
    deadline = time.monotonic() + _CONVERGENCE_TIMEOUT_SECONDS
    last_document: dict[str, object] = {}
    while True:
        last_document = sandbox.get_guest_config()
        effective_value = _effective_privilege_elevation(last_document)
        override_ok = (
            last_document.get("sandbox_override") is None
            if privilege_elevation is None
            else True
        )
        if (
            effective_value == expected_effective
            and last_document.get("apply_state") == "applied"
            and last_document.get("applied_generation") == last_document.get("generation")
            and override_ok
        ):
            return last_document
        if time.monotonic() >= deadline:
            break
        time.sleep(_POLL_INTERVAL_SECONDS)

    test.verify(
        False,
        "GET guest-config did not converge to the applied privilege_elevation setting",
        expected_effective=expected_effective,
        guest_config=last_document,
    )
    return last_document


def _patch_and_verify(
    test: smoke.CommandSandboxFixture,
    sandbox: _GuestConfigSandbox,
    *,
    privilege_elevation: str | None,
    expected_probe: str,
    expected_effective: str,
) -> None:
    sandbox.patch_guest_config(
        {"access": {"privilege_elevation": _setting_patch(privilege_elevation)}}
    )
    test.wait_until_command_matches(
        _SUDO_PROBE_COMMAND,
        stdout=expected_probe,
        timeout=int(_CONVERGENCE_TIMEOUT_SECONDS),
        failure_message=(
            f"sudo probe did not converge to {expected_probe} after "
            f"guest_config patch ({privilege_elevation!r})"
        ),
    )
    _wait_for_guest_config_converged(
        test,
        sandbox,
        privilege_elevation=privilege_elevation,
        expected_effective=expected_effective,
    )


@smoke.scenario("native.guest_config_live_update", api_surfaces=("native",))
def guest_config_live_update(test: smoke.CommandSandboxFixture) -> None:
    """PATCHing a running sandbox's guest_config toggles sudo in place without
    rebooting, reflects applied state on GET guest-config, persists across
    suspend/restore, and supports clearing the override back to template default.
    """

    sandbox = cast(_GuestConfigSandbox, test.sandbox)

    with test.phase("record guest boot identity and initial template default"):
        before = test.run_command_when_ready(_BOOT_ID_COMMAND)
        test.verify(
            before.exit_code == 0 and bool(before.stdout.strip()),
            "guest boot id was unreadable",
            command_stdout=before.stdout,
            command_stderr=before.stderr,
        )
        boot_id = before.stdout.strip()
        test.record("boot_id", boot_id)

        initial_document = sandbox.get_guest_config()
        initial_effective = _effective_privilege_elevation(initial_document)
        test.verify(
            initial_effective in ("enabled", "disabled"),
            "initial GET guest-config did not report a valid effective privilege_elevation",
            guest_config=initial_document,
        )
        assert initial_effective is not None
        initial_probe = ALLOWED if initial_effective == "enabled" else DENIED
        test.record("initial_privilege_elevation", initial_effective)

    with test.phase("live update disables privilege_elevation"):
        _patch_and_verify(
            test,
            sandbox,
            privilege_elevation="disabled",
            expected_probe=DENIED,
            expected_effective="disabled",
        )

    with test.phase("live update enables privilege_elevation"):
        _patch_and_verify(
            test,
            sandbox,
            privilege_elevation="enabled",
            expected_probe=ALLOWED,
            expected_effective="enabled",
        )

    with test.phase("live update disables privilege_elevation without rebooting"):
        _patch_and_verify(
            test,
            sandbox,
            privilege_elevation="disabled",
            expected_probe=DENIED,
            expected_effective="disabled",
        )
        after = test.run_command(_BOOT_ID_COMMAND)
        test.verify(
            after.exit_code == 0 and after.stdout.strip() == boot_id,
            "guest rebooted during live guest_config updates",
            before_boot_id=boot_id,
            after_boot_id=after.stdout.strip(),
        )

    with test.phase("disabled privilege_elevation persists across suspend and restore"):
        sandbox.suspend()
        sandbox.wake()
        restored = test.run_command_when_ready(_BOOT_ID_COMMAND)
        test.verify(
            restored.exit_code == 0 and restored.stdout.strip() == boot_id,
            "wake did not restore the suspended guest",
            before_boot_id=boot_id,
            restored_boot_id=restored.stdout.strip(),
        )
        test.wait_until_command_matches(
            _SUDO_PROBE_COMMAND,
            stdout=DENIED,
            timeout=int(_CONVERGENCE_TIMEOUT_SECONDS),
            failure_message="disabled privilege_elevation did not persist after suspend/restore",
        )

    with test.phase("clear override to inherit template default"):
        _patch_and_verify(
            test,
            sandbox,
            privilege_elevation=None,
            expected_probe=initial_probe,
            expected_effective=initial_effective,
        )

    with test.phase("time-bound privilege_elevation automatically revokes on expiry"):
        _patch_and_verify(
            test,
            sandbox,
            privilege_elevation="disabled",
            expected_probe=DENIED,
            expected_effective="disabled",
        )
        sandbox.patch_guest_config(
            {
                "access": {
                    "privilege_elevation": {
                        "mode": "set",
                        "value": "enabled",
                        "timeout": 8,
                    }
                }
            }
        )
        timed_doc = sandbox.get_guest_config()
        effective = timed_doc.get("effective")
        access = effective.get("access") if isinstance(effective, dict) else None
        setting = access.get("privilege_elevation") if isinstance(access, dict) else None
        expires_at = setting.get("expires_at") if isinstance(setting, dict) else None
        test.verify(
            isinstance(expires_at, str) and bool(expires_at),
            "time-bound privilege_elevation grant did not expose expires_at on GET guest-config",
            guest_config=timed_doc,
        )
        test.wait_until_command_matches(
            _SUDO_PROBE_COMMAND,
            stdout=ALLOWED,
            timeout=int(_CONVERGENCE_TIMEOUT_SECONDS),
            failure_message="sudo probe did not converge to allowed during time-bound grant",
        )
        test.wait_until_command_matches(
            _SUDO_PROBE_COMMAND,
            stdout=DENIED,
            timeout=30,
            failure_message="time-bound privilege_elevation did not automatically revoke to denied after expiry",
        )
        _wait_for_guest_config_converged(
            test,
            sandbox,
            privilege_elevation="disabled",
            expected_effective="disabled",
        )
