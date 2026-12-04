"""User restores with the restore dispatch fence on, proven on a real cluster.

With `SPACE_RESTORE_DISPATCH_FENCE_ENABLED` on, the owner of a Kubernetes user
restore checks, just before it sends its Wake, that it still holds the
restore (`confirm_user_restore_dispatch`). A restore pod's runtime activates
as the pod starts, often before that check: once the owner records the pod's
address the node's report of the running runtime moves the row from
`restoring` to `started`, which clears the restore's lease token. A check
that required `restoring` under the owner's token then read the restore as
taken over and refused the Wake: the restore had succeeded, but its first
request answered a retryable error and only the client's retry landed.

The race needs no fault: the window is every restore's own, from the pod's
address being recorded to the owner's Wake, so the module repeats ordinary
suspend and resume cycles and judges each cycle's first request. The routes
alternate, because each owner runs in a different process: an ECW `connect`
is restored by the public API that answers it, a native `:wake` by the
cluster controller's operation dispatcher. The fence's switch is written on
both through the typed env override, captured first and put back in the
scenario's own phase; the control surface is [`RestoreDispatchFenceControl`].
"""

from __future__ import annotations

import secrets
import shlex
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal, cast

from space_smoke.capabilities import (
    NativeWakeOutcome,
    RestoreCallerOutcome,
    RestoreDispatchFenceControl,
    RestoreRacer,
)
from space_smoke.runtime import Compensation, ResourceScope

if TYPE_CHECKING:
    from space_smoke.fixtures import KindEcw

SCENARIO_ID = "local.restore_dispatch_fence_in_place_activation"
FENCE_ENV = "SPACE_RESTORE_DISPATCH_FENCE_ENABLED"
FENCE_ON_LITERALS = frozenset({"1", "true", "yes", "on", "enabled"})
STATE_PATH = "/tmp/space-smoke-restore-dispatch-fence.txt"
# Native operation events that mean an attempt did not finish the wake: the
# dispatcher handed it back to retry, or recorded an attempt's error.
RETRIED_EVENT_TYPES = frozenset({"operation.requeued", "operation.error"})

Route = Literal["ecw_connect", "native_wake"]
ROUTES: tuple[Route, ...] = ("ecw_connect", "native_wake")


def fence_on(value: str | None) -> bool:
    """Whether a literal turns the fence on, as the services parse it."""

    return value is not None and value.strip().lower() in FENCE_ON_LITERALS


def route_for_cycle(index: int) -> Route:
    """Cycles alternate routes, starting with ECW `connect`."""

    return ROUTES[index % len(ROUTES)]


def ecw_first_request_failure(outcome: RestoreCallerOutcome) -> str | None:
    """None when the first `connect` was answered 2xx; else why it was not."""

    if 200 <= outcome.status < 300:
        return None
    if outcome.status == 0:
        return f"transport failure: {outcome.detail}"
    return f"HTTP {outcome.status}: {outcome.detail}"


def native_first_attempt_failure(outcome: NativeWakeOutcome) -> str | None:
    """None when the `:wake` was accepted and its operation succeeded on its first attempt."""

    if outcome.status != 202:
        return f"`:wake` answered HTTP {outcome.status}: {outcome.detail}"
    if outcome.state != "succeeded":
        return (
            f"operation {outcome.operation_id} ended {outcome.state or 'unfinished'}"
            f" ({outcome.terminal_error_code}): {outcome.detail}"
        )
    retried = [event for event in outcome.event_types if event in RETRIED_EVENT_TYPES]
    if retried:
        return f"operation {outcome.operation_id} succeeded only after {retried}"
    return None


@dataclass(frozen=True)
class CycleResult:
    """One create, suspend and resume cycle: its route, the first request's
    failure if any, and the seconds that first request took."""

    index: int
    route: Route
    sandbox_id: str
    failure: str | None
    seconds: float


@dataclass
class CycleTally:
    """Cycles and first-request failures, by route."""

    cycles: dict[str, int] = field(default_factory=lambda: {route: 0 for route in ROUTES})
    failures: dict[str, int] = field(default_factory=lambda: {route: 0 for route in ROUTES})

    def add(self, result: CycleResult) -> None:
        self.cycles[result.route] += 1
        if result.failure is not None:
            self.failures[result.route] += 1

    def summary(self) -> str:
        return ", ".join(
            f"{route} {self.failures[route]}/{self.cycles[route]} refused" for route in ROUTES
        )


def tally(results: Sequence[CycleResult]) -> CycleTally:
    counts = CycleTally()
    for result in results:
        counts.add(result)
    return counts


class RestoreDispatchFenceAssertions:
    """Turn the fence on, run suspend and resume cycles, judge each first request."""

    def __init__(
        self,
        fixture: KindEcw,
        control: RestoreDispatchFenceControl,
        scope: ResourceScope,
    ) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._standing: dict[str, str | None] | None = None
        self._restore_env: Compensation | None = None
        self._release_lease: Compensation | None = None
        self._run = secrets.token_hex(4)

    # --- the switch -----------------------------------------------------------

    def enable_fence(self, *, rollout_timeout: float = 300) -> None:
        """Turn the fence on for the public API and the cluster controller; its restore armed first."""

        release = self._control.acquire_public_api_mutation()
        self._release_lease = self._scope.defer("release the public API mutation lease", release)
        standing = self._control.restore_dispatch_fence_env()
        self._standing = dict(standing)
        self._fixture.record("standing_fence_env", dict(standing))

        def restore() -> None:
            self._control.restore_restore_dispatch_fence_env(standing)
            self._control.wait_public_api_ready(timeout=rollout_timeout)
            # Recorded from teardown too, so a RESULT that ends before the
            # restore phase still says whether the bench was handed back.
            self._fixture.record("restored_fence_env_by_teardown", dict(standing))

        self._restore_env = self._scope.defer("restore the restore dispatch fence env", restore, critical=True)
        self._control.set_restore_dispatch_fence(enabled=True)
        self._control.wait_public_api_ready(timeout=rollout_timeout)
        applied = self._control.restore_dispatch_fence_env()
        self._fixture.verify(
            all(fence_on(applied.get(key)) for key in standing),
            "the public API or the cluster controller does not carry the fence switch just written",
            applied=dict(applied),
        )

    def restore(self) -> None:
        """Put the standing switch back now and verify it; the scope no longer needs to."""

        for slot in ("_restore_env", "_release_lease"):
            compensation = getattr(self, slot)
            if compensation is not None:
                setattr(self, slot, None)
                compensation.release()
        if self._standing is not None:
            applied = self._control.restore_dispatch_fence_env()
            self._fixture.verify(
                applied == self._standing,
                "the public API or the cluster controller does not carry its standing fence switch after the restore",
                applied=dict(applied),
                wanted=dict(self._standing),
            )
            self._fixture.record("restored_fence_env", dict(self._standing))

    # --- the cycles -----------------------------------------------------------

    def run_cycles(self, count: int) -> list[CycleResult]:
        """`count` create, suspend and resume cycles, routes alternating; every outcome, not raised."""

        results = [self._cycle(index, route_for_cycle(index)) for index in range(count)]
        counts = tally(results)
        self._fixture.record("cycles_by_route", dict(counts.cycles))
        self._fixture.record("first_request_failures_by_route", dict(counts.failures))
        self._fixture.record(
            "first_request_seconds",
            {route: [round(r.seconds, 1) for r in results if r.route == route] for route in ROUTES},
        )
        return results

    def _cycle(self, index: int, route: Route) -> CycleResult:
        sandbox = self._fixture.sandboxes.create(
            metadata={"space_smoke_role": "restore-dispatch-fence-cycle"}
        )
        marker = f"space-smoke-fence-{self._run}-{index}"
        written = sandbox.run(f"printf %s {shlex.quote(marker)} > {shlex.quote(STATE_PATH)}")
        self._fixture.verify(
            written.exit_code == 0,
            f"cycle {index}: could not write state before the suspend",
            sandbox_id=sandbox.sandbox_id,
            stderr=written.stderr,
        )
        sandbox.pause()
        failure: str | None
        if route == "ecw_connect":
            answer = cast(RestoreRacer, sandbox).race_connect(timeout=180)
            failure = ecw_first_request_failure(answer)
            seconds = answer.elapsed_seconds
        else:
            woken = self._control.native_wake(sandbox.sandbox_id, timeout=240)
            failure = native_first_attempt_failure(woken)
            seconds = woken.elapsed_seconds
        if failure is not None:
            self._fixture.record(f"cycle_{index}_{route}_first_request", failure)
        # Whatever the first request answered, the SDK's own connect (which
        # retries) must reach the restored sandbox and its state must be the
        # one written before the suspend: a refused first request is the
        # defect, a lost restore would be another.
        sandbox.connect()
        observed = sandbox.run(f"cat {shlex.quote(STATE_PATH)}")
        self._fixture.verify(
            observed.exit_code == 0 and observed.stdout == marker,
            f"cycle {index} ({route}): the resumed sandbox does not run a command or lost its state",
            sandbox_id=sandbox.sandbox_id,
            exit_code=observed.exit_code,
            stdout=observed.stdout[:200],
            stderr=observed.stderr[:200],
            first_request=failure,
        )
        sandbox.kill()
        return CycleResult(index, route, sandbox.sandbox_id, failure, seconds)

    def expect_every_first_request_succeeded(self, results: Sequence[CycleResult]) -> None:
        counts = tally(results)
        failed = [r for r in results if r.failure is not None]
        # Every cycle already proved the restore itself landed: the SDK's
        # connect, which retries, reached the sandbox with its state.
        self._fixture.verify(
            not failed,
            f"a resume's first request was refused with the fence on ({counts.summary()});"
            " a retry reached the restored sandbox each time",
            failures=[
                {"cycle": r.index, "route": r.route, "sandbox_id": r.sandbox_id, "first_request": r.failure}
                for r in failed
            ],
        )
