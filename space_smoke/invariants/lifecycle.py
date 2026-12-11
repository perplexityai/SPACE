"""Reusable ECW lifecycle invariant proofs."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import NoReturn

from space_smoke.capabilities import EcwSandbox, EcwSandboxState
from space_smoke.runtime import (
    InvariantViolation,
    ScenarioContext,
    ScenarioTimedOut,
    SmokeConfigurationError,
)

_MARKER = "space-smoke-idle-deadline-reset-ok"
_MIN_COMPLETION_HEADROOM_SECONDS = 10
# sbx-manager's auto-lifecycle scheduler acts on a deadline at its next tick,
# every 5 s (`AUTO_LIFECYCLE_RECONCILE_INTERVAL`, sbx/mgr/server/src/service/
# reconcile.rs), and the suspend it starts reads as running until it lands.
# A behaviour check waits a deadline out by a whole tick plus that margin, so
# a deadline that an update or refresh failed to move has certainly been acted on.
AUTO_LIFECYCLE_SCHEDULER_TICK_SECONDS = 5
AUTO_LIFECYCLE_DEADLINE_MARGIN_SECONDS = 3
_MIN_ORIGINAL_DEADLINE_MARGIN_SECONDS = (
    AUTO_LIFECYCLE_SCHEDULER_TICK_SECONDS + AUTO_LIFECYCLE_DEADLINE_MARGIN_SECONDS
)


def prove_idle_deadline_reset(
    context: ScenarioContext,
    sandbox: EcwSandbox,
    *,
    sandbox_timeout: int,
    reset_after: float,
    verify_after_reset: float,
    reset: Callable[[], None],
    additional_resets: Sequence[tuple[EcwSandbox, Callable[[], None]]] = (),
) -> None:
    """Prove independent reset actions against one shared observation window."""

    resets = ((sandbox, reset), *additional_resets)

    _validate_window(
        sandbox_timeout=sandbox_timeout,
        reset_after=reset_after,
        verify_after_reset=verify_after_reset,
    )
    context.record("timeout_seconds", sandbox_timeout)
    context.record("reset_after_seconds", reset_after)
    context.record("verify_after_reset_seconds", verify_after_reset)
    context.record(
        "original_deadline_exceeded_by_seconds",
        reset_after + verify_after_reset - sandbox_timeout,
    )
    context.record(
        "renewed_deadline_remaining_seconds",
        sandbox_timeout - verify_after_reset,
    )

    with context.phase("wait before resetting sandbox idle deadline"):
        context.wait(reset_after)

    for sandbox, action in resets:
        with context.phase("reset sandbox idle deadline"):
            try:
                action()
            except (InvariantViolation, ScenarioTimedOut, SmokeConfigurationError):
                raise
            except Exception as error:  # noqa: BLE001 - public rejection fails invariant
                _fail_operation(
                    context,
                    sandbox,
                    "sandbox idle deadline reset failed",
                    operation="reset idle deadline",
                    error=error,
                )

    with context.phase("wait beyond original sandbox deadline"):
        context.wait(verify_after_reset)

    for sandbox, _ in resets:
        with context.phase("observe sandbox after original deadline"):
            try:
                observed = sandbox.get_info()
            except (InvariantViolation, ScenarioTimedOut, SmokeConfigurationError):
                raise
            except Exception as error:  # noqa: BLE001 - public rejection fails invariant
                _fail_operation(
                    context,
                    sandbox,
                    "sandbox state was unavailable after its idle deadline was reset",
                    operation="read sandbox state",
                    error=error,
                )
            context.verify(
                observed.state is EcwSandboxState.RUNNING,
                "sandbox was not running after its idle deadline was reset",
                expected_state=EcwSandboxState.RUNNING.value,
                observed_state=(
                    observed.state.value if observed.state is not None else "unknown"
                ),
            )

        with context.phase("verify sandbox remains usable after idle deadline reset"):
            try:
                result = sandbox.run(f"printf %s {_MARKER}")
            except (InvariantViolation, ScenarioTimedOut, SmokeConfigurationError):
                raise
            except Exception as error:  # noqa: BLE001 - public rejection fails invariant
                _fail_operation(
                    context,
                    sandbox,
                    "sandbox was not usable after its idle deadline was reset",
                    operation="run marker command",
                    error=error,
                )
            context.verify(
                (result.exit_code, result.stdout) == (0, _MARKER),
                "sandbox was not usable after its idle deadline was reset",
                expected=(0, _MARKER),
                actual=(result.exit_code, result.stdout),
                command_stderr=result.stderr,
            )


def _validate_window(
    *,
    sandbox_timeout: int,
    reset_after: float,
    verify_after_reset: float,
) -> None:
    if sandbox_timeout <= 0:
        raise SmokeConfigurationError("sandbox timeout must be positive")
    if reset_after <= 0:
        raise SmokeConfigurationError("idle deadline reset delay must be positive")
    if verify_after_reset <= 0:
        raise SmokeConfigurationError(
            "idle deadline verification delay must be positive"
        )
    if (
        reset_after + verify_after_reset
        < sandbox_timeout + _MIN_ORIGINAL_DEADLINE_MARGIN_SECONDS
    ):
        raise SmokeConfigurationError(
            "idle deadline proof must wait at least "
            f"{_MIN_ORIGINAL_DEADLINE_MARGIN_SECONDS} seconds past the "
            "original timeout"
        )
    if (
        sandbox_timeout - verify_after_reset
        < _MIN_COMPLETION_HEADROOM_SECONDS
    ):
        raise SmokeConfigurationError(
            "idle deadline proof must reserve at least "
            f"{_MIN_COMPLETION_HEADROOM_SECONDS} seconds before the renewed timeout"
        )


def _fail_operation(
    context: ScenarioContext,
    sandbox: EcwSandbox,
    message: str,
    *,
    operation: str,
    error: Exception,
) -> NoReturn:
    context.verify(
        False,
        message,
        operation=operation,
        operation_error_type=type(error).__name__,
        operation_error=str(error),
        **_public_state_evidence(sandbox),
    )
    raise AssertionError("unreachable lifecycle invariant failure") from error


def _public_state_evidence(sandbox: EcwSandbox) -> dict[str, object]:
    try:
        observed = sandbox.get_info()
    except Exception as error:  # noqa: BLE001 - diagnostics never mask failure
        return {
            "observed_state": "unavailable",
            "state_error_type": type(error).__name__,
            "state_error": str(error),
        }
    return {
        "observed_state": observed.state.value
        if observed.state is not None
        else "unknown"
    }
