"""Native AWS Secrets Manager credential-injection smoke."""

from __future__ import annotations

import hashlib
import os
import re
import shlex
import time
from collections.abc import Mapping
from importlib.resources import files
from typing import Protocol, cast
from urllib.parse import urlsplit

import space_smoke as smoke
from space_smoke.capabilities import CommandSandbox
from space_smoke.runtime import SmokeConfigurationError


class _CredentialInjectionSandbox(CommandSandbox, Protocol):
    def register_credential_reference(self, secret_arn: str) -> str: ...

    def set_network_policy(self, policy: Mapping[str, object]) -> None: ...

    def retire_credential_reference(self, credential_reference_id: str) -> None: ...


_GUEST_DIGEST_PATH = "/tmp/space-smoke-credential-header-digest.py"


def _required_environment(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        raise SmokeConfigurationError(f"{name} is required")
    return value


def _header_digest_command(url: str, echo_format: str, *, post: bool = False) -> str:
    if echo_format not in {"digest", "json-headers"}:
        raise SmokeConfigurationError(
            "SPACE_SMOKE_ECHO_FORMAT must be 'digest' or 'json-headers'"
        )
    # An empty body makes curl send POST with Content-Length: 0.
    method = "--data ''" if post else "--request GET"
    return (
        "curl --fail --silent --show-error --http1.1 --noproxy '*' "
        f"{method} --globoff "
        "--max-time 10 --header 'Cache-Control: no-store' "
        "--header 'Authorization: smoke-guest-placeholder' "
        f"{shlex.quote(url)} | python3 {shlex.quote(_GUEST_DIGEST_PATH)} "
        f"{shlex.quote(echo_format)}"
    )


def _install_header_digest_script(test: smoke.CommandSandboxFixture) -> None:
    source = (
        files("space_smoke.guest")
        .joinpath("credential_header_digest.py")
        .read_text(encoding="utf-8")
    )
    installed = test.run_command_when_ready(
        f"umask 077 && printf %s {shlex.quote(source)} > "
        f"{shlex.quote(_GUEST_DIGEST_PATH)}",
        failure_message="credential digest script could not be installed",
    )
    test.expect_command(installed, stdout="")


@smoke.scenario(
    "native.aws_secret_network_credential_injection",
    api_surfaces=("native",),
    # Both echo origins and the dummy secret are caller-owned fixtures.
    tier="manual",
    manual_reason="Requires a provisioned AWS test secret and two HTTPS echo origins.",
    rerun_environment=(
        "SPACE_SMOKE_SECRET_ARN",
        "SPACE_SMOKE_ECHO_URL",
        "SPACE_SMOKE_ECHO_OTHER_ORIGIN",
        "SPACE_SMOKE_ECHO_FORMAT",
        "SPACE_SMOKE_SECRET_HEADER_SHA256",
    ),
)
def aws_secret_network_credential_injection(
    test: smoke.CommandSandboxFixture,
) -> None:
    """Injection matches HTTPS origin, path prefix and method and eventually stops on removal."""

    secret_arn = _required_environment("SPACE_SMOKE_SECRET_ARN")
    echo_url = _required_environment("SPACE_SMOKE_ECHO_URL")
    other = urlsplit(_required_environment("SPACE_SMOKE_ECHO_OTHER_ORIGIN"))
    expected_digest = _required_environment("SPACE_SMOKE_SECRET_HEADER_SHA256")
    if not re.fullmatch(
        r"arn:aws:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:[^\s]+", secret_arn
    ):
        raise SmokeConfigurationError(
            "SPACE_SMOKE_SECRET_ARN must be a full Secrets Manager ARN"
        )
    if not re.fullmatch(r"[0-9a-f]{64}", expected_digest):
        raise SmokeConfigurationError(
            "SPACE_SMOKE_SECRET_HEADER_SHA256 must be lowercase SHA-256 hex"
        )
    echo = urlsplit(echo_url)
    if (
        echo.scheme != "https"
        or echo.hostname is None
        or echo.port not in (None, 443)
        or echo.username is not None
        or echo.password is not None
        or echo.query
        or echo.fragment
    ):
        raise SmokeConfigurationError(
            "SPACE_SMOKE_ECHO_URL must be a credential-free HTTPS base URL "
            "on port 443 without a query or fragment"
        )
    if (
        other.scheme != "https"
        or other.hostname is None
        or other.hostname.rstrip(".") == echo.hostname.rstrip(".")
        or other.port not in (None, 443)
        or other.username is not None
        or other.password is not None
        or other.path not in ("", "/")
        or other.query
        or other.fragment
    ):
        raise SmokeConfigurationError(
            "SPACE_SMOKE_ECHO_OTHER_ORIGIN must be a distinct HTTPS origin on "
            "port 443 without credentials, path, query or fragment"
        )
    guest_digest = hashlib.sha256(b"smoke-guest-placeholder").hexdigest()
    if expected_digest == guest_digest:
        raise SmokeConfigurationError(
            "the injected digest must differ from the guest-provided header digest"
        )

    sandbox = cast(_CredentialInjectionSandbox, test.sandbox)
    baseline_policy: dict[str, object] = {
        "version": "v1",
        "egress": {
            "default_action": "deny",
            # Both origins must be reachable, even when no credential matches.
            "allow": [
                {"ip": "8.8.8.8"},
                {"ip": "1.1.1.1"},
                {"domain": echo.hostname},
                {"domain": other.hostname},
            ],
        },
        "tls_interception": "on",
    }
    echo_format = os.environ.get("SPACE_SMOKE_ECHO_FORMAT", "digest")
    target = echo._replace(path=echo.path.rstrip("/") + "/bound")
    command = _header_digest_command(target.geturl(), echo_format)
    other_host = target._replace(netloc=other.netloc)
    # A shared string prefix is not a match across a path segment boundary.
    sibling = target._replace(path=target.path + "-sibling")

    def check_once(phase: str, probe: str, digest: str) -> None:
        # Never poll away a successful response with the wrong header.
        with test.phase(phase):
            test.expect_command(test.run_command(probe), stdout=digest)

    def check_bound_requests() -> None:
        test.wait_until_command_matches(
            command,
            stdout=expected_digest,
            timeout=90,
            failure_message="origin did not observe the injected secret header",
        )
        check_once(
            "same GET on another allowed origin keeps the guest header",
            _header_digest_command(other_host.geturl(), echo_format),
            guest_digest,
        )
        check_once(
            "GET on a sibling path keeps the guest header",
            _header_digest_command(sibling.geturl(), echo_format),
            guest_digest,
        )
        check_once(
            "POST on the bound path keeps the guest header",
            _header_digest_command(target.geturl(), echo_format, post=True),
            guest_digest,
        )
        # Bracket the negative checks so losing the rule cannot explain them.
        check_once(
            "bound GET still receives the injected header", command, expected_digest
        )

    def observe_removal() -> None:
        # Operation success means saved, not enforced. Measure what the client
        # sees immediately and retry only the known, previously injected value.
        start = time.monotonic()
        deadline = start + 90
        stale = 0
        while (remaining := deadline - time.monotonic()) > 0:
            result = test.run_command(command, timeout=max(1, int(remaining)))
            test.verify(
                result.exit_code == 0 and result.stdout in (guest_digest, expected_digest),
                "post-PATCH GET failed or returned an unexpected header",
                command_exit_code=result.exit_code,
            )
            injected = result.stdout == expected_digest
            if stale == 0:
                test.record("first_get_after_patch_injected", injected)
            if not injected:
                test.record("stale_gets_after_patch", stale)
                test.record("first_clean_get_seconds", time.monotonic() - start)
                return
            stale += 1
            test.wait(min(test.lifecycle_poll_interval, max(0, deadline - time.monotonic())))
        test.verify(False, "injection persisted after removal", stale_gets_after_patch=stale)

    def detach() -> None:
        try:
            with test.phase("detach credential reference"):
                sandbox.set_network_policy(baseline_policy)
        except Exception:
            # Delete the run-owned sandbox if the reference may still be attached.
            with test.phase("delete sandbox after failed detach"):
                test.delete_sandbox()
            raise

    with test.phase("install credential digest script"):
        _install_header_digest_script(test)

    with test.phase("apply baseline network policy"):
        sandbox.set_network_policy(baseline_policy)
    test.wait_until_command_matches(
        command,
        stdout=guest_digest,
        timeout=90,
        failure_message="origin did not observe the guest-provided header",
    )

    with test.phase("register AWS secret reference"):
        reference_id = sandbox.register_credential_reference(secret_arn)
    test.record("credential_reference_id", reference_id)
    try:
        injected_policy = dict(baseline_policy)
        injected_policy["network_credential_rules"] = [
            {
                "rule_id": "aws-secret-smoke",
                "destination": {
                    "exact_host": echo.hostname,
                    "path_prefix": target.path,
                },
                "credential_header_bindings": [
                    {
                        "header_name": "authorization",
                        "credential_reference_id": reference_id,
                    }
                ],
                "supported_http_methods": ["GET"],
            }
        ]
        try:
            with test.phase("bind reference in sandbox network policy"):
                sandbox.set_network_policy(injected_policy)
            check_bound_requests()
        finally:
            detach()
        with test.phase("observe removal on the original GET after PATCH success"):
            observe_removal()
        # Once the client sees removal, any recurrence fails immediately.
        for attempt in ("first", "second"):
            check_once(
                f"{attempt} GET after observed removal keeps the guest header", command, guest_digest
            )
    finally:
        with test.phase("retire credential reference"):
            sandbox.retire_credential_reference(reference_id)
