"""Inline work survives losing its API pod and losing the controller leader."""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

from space_smoke.native_inline import (
    claims,
    expect_ordered_wake,
    inline_execution,
    lifecycle,
    operation,
    operation_after_api_loss,
    queue_suspend_then_wake,
    suspended_sandbox,
    terminal_events,
    wait_state,
)
from space_smoke.native_recovery import (
    RECOVERY_ENVIRONMENT,
    KindNativeHardeningFixture,
    NativeRecoveryControl,
    attach_after_recovery,
    expect_response,
    expect_success,
    stdout_bytes,
)
from space_smoke.registry import scenario
from space_smoke.runtime import PathOutcomes

API_POD_KILL = "api pod kill"
LEADER_FAILOVER = "leader failover"
# The inline wake waits this long before it starts, so it is still running
# when its API pod dies however fast the runner restores: the kill, which
# waits out the replacement pods, takes seconds. Only the API pods' own
# executions are held; the dispatcher's re-drive is not. The same hold keeps
# the failover's inline claims live under the new leader until the run
# releases them, and bounds them if it cannot.
INLINE_HOLD_SECONDS = 300
# The dispatcher's default claim staleness is 60 s; the re-driven restore
# itself takes seconds.
REDRIVE_TIMEOUT = 300
CREATES = 2
WAKES = 2
# Admission claims an inline operation before it answers; this bounds the
# read that sees it running.
INLINE_START_TIMEOUT = 15
# How long the failover waits for the new leader to dispatch, and the slack
# past it for each released operation: the controller's return and the
# suspend take seconds; this also covers a new leader that waits out the old
# one's 60 s Lease.
DISPATCH_TIMEOUT = 120


@scenario(
    "native_recovery.inline_work_survives_api_pod_kill_and_leader_failover",
    api_surfaces=("native",),
    required_tools=("kubectl", "kind"),
    rerun_environment=RECOVERY_ENVIRONMENT,
    test_hooks=(
        "SPACE_NATIVE_INLINE_TEST_HOLD_SECS, which holds the inline wake running until its pod dies "
        "and keeps the inline claims live under the new leader"
    ),
)
def inline_work_survives_api_pod_kill_and_leader_failover(fixture: KindNativeHardeningFixture) -> None:
    """With the API running creates and wakes inline under one rollout of its
    inline switches, a wake the API is running when every API pod is killed
    is taken over by the dispatcher once its claim goes stale, ends once, and
    leaves a sandbox that runs commands; and creates and wakes the API runs
    inline while no controller runs are each claimed once and end once under
    a newly elected leader, which runs a queued suspend while their claims
    are live.

    API pod kill: a wake the API is running when every API pod is killed is
    not lost: once its claim goes stale the dispatcher takes the same
    operation over, ends it once, and the sandbox runs commands.

    Leader failover: creates and wakes the API runs inline while no
    controller runs, with a suspend queued behind them for the dispatcher,
    then a new controller leader elected, which runs the suspend while their
    claims are live: each create and wake is claimed once and ends once, and
    every operation succeeds as requested. On a separate sandbox, a wake
    admitted behind a queued suspend stays queued and later leaves its guest
    running.

    The kill runs first: its wake must be held, and the failover's release of
    the hold would let it run through. A failure names the path that failed.
    """

    control = fixture.recovery
    # The paths run in turn: a failure ends the scenario, and the paths it
    # never reached say so in `path_outcomes`.
    path_outcomes = PathOutcomes(fixture.context.record, (API_POD_KILL, LEADER_FAILOVER))
    # Before inline execution is on, so these creates do not run inline and
    # wait out the hold.
    with fixture.context.phase("prepare suspended and running sandboxes"):
        with path_outcomes.step(API_POD_KILL, ends=False):
            killed = suspended_sandbox(fixture)
        with path_outcomes.step(LEADER_FAILOVER, ends=False):
            suspended = [suspended_sandbox(fixture) for _ in range(WAKES)]
            running = fixture.create_ready(timeout=120)
            ordering = fixture.create_ready(timeout=120)
    with (
        inline_execution(
            fixture, control, ("create_sandbox", "wake_sandbox"), hold=INLINE_HOLD_SECONDS
        ) as release_hold,
        control.owned_faults(),
    ):
        with path_outcomes.step(API_POD_KILL):
            wake_survives_api_pod_kill(fixture, control, killed)
        with path_outcomes.step(LEADER_FAILOVER):
            load_survives_leader_failover(fixture, control, release_hold, suspended, running, ordering)


def wake_survives_api_pod_kill(
    fixture: KindNativeHardeningFixture, control: NativeRecoveryControl, sandbox_id: str
) -> None:
    with fixture.context.phase("api pod kill: start an inline wake with no dispatcher running"):
        control.stop_controller()
        wake = lifecycle(fixture, sandbox_id, "wake")
        state = wait_state(fixture, wake, {"running"}, timeout=15)
        fixture.context.record("inline_wake_state_before_kill", state)
        fixture.context.verify(
            state == "running",
            "with inline execution on and no dispatcher running, the API must claim the wake and hold it running",
            inline_wake_state_before_kill=state,
        )
    with fixture.context.phase("api pod kill: kill every API pod mid-wake"):
        control.kill("space-api")
        after = operation_after_api_loss(fixture, wake)["state"]
        fixture.context.record("inline_wake_state_after_kill", after)
        fixture.context.verify(
            after == "running",
            "the wake must still be running, abandoned by its killed API pod",
            inline_wake_state_after_kill=after,
        )
    with fixture.context.phase("api pod kill: restore the dispatcher and await the re-driven wake"):
        control.restore_controller()
        fixture.wait_operation(wake, timeout=REDRIVE_TIMEOUT)
        ran = {"claims": claims(fixture, wake), "ends": terminal_events(fixture, wake)}
        fixture.context.record("inline_wake_run", ran)
        fixture.context.verify(
            ran["claims"] >= 2 and ran["ends"] == 1,
            "the abandoned wake must be claimed again, by the dispatcher, and end once",
            inline_wake_run=ran,
        )
        fixture.wait_sandbox(sandbox_id, timeout=120)
        command = expect_response(fixture, fixture.command(sandbox_id, ["sh", "-c", "printf woken"]), 201)
        events = attach_after_recovery(fixture, command)
        expect_success(fixture, events)
        fixture.context.verify(stdout_bytes(events) == b"woken", "the re-driven wake must leave a running sandbox")


def load_survives_leader_failover(
    fixture: KindNativeHardeningFixture,
    control: NativeRecoveryControl,
    release_hold: Callable[[], None],
    suspended: list[str],
    running: str,
    ordering: str,
) -> None:
    with fixture.context.phase("leader failover: stop the dispatcher"):
        control.stop_controller()
    # No held work has consumed inline permits yet. Queueing here must
    # follow the earlier suspend, not merely a full inline semaphore.
    ordered_suspend, ordered_wake = queue_suspend_then_wake(fixture, ordering)

    with fixture.context.phase("leader failover: run creates and wakes inline with no controller running"):
        def submit(index: int) -> tuple[str, str]:
            if index < CREATES:
                body = expect_response(fixture, fixture.create(), 202)
                return body["operation_id"], body["sandbox_id"]
            sandbox_id = suspended[index - CREATES]
            return lifecycle(fixture, sandbox_id, "wake"), sandbox_id

        with ThreadPoolExecutor(max_workers=CREATES + WAKES) as pool:
            inline_work = list(pool.map(submit, range(CREATES + WAKES)))
        # Only the API can move an operation past `queued` now.
        started = {
            operation_id: wait_state(fixture, operation_id, {"running"}, timeout=INLINE_START_TIMEOUT)
            for operation_id, _ in inline_work
        }
        fixture.context.record("inline_states_while_stopped", started)
        fixture.context.verify(
            all(state == "running" for state in started.values()),
            "with no controller running, the API must claim every create and wake and hold it running",
            inline_states_while_stopped=started,
        )
        suspend = lifecycle(fixture, running, "suspend")
        fixture.context.verify(
            operation(fixture, suspend)["state"] == "queued",
            "the suspend must wait for a dispatcher",
        )
    with fixture.context.phase("leader failover: elect a controller leader that dispatches under the inline claims"):
        control.restore_controller()
        # The suspend ending proves the new leader's dispatcher has run.
        fixture.wait_operation(suspend, timeout=DISPATCH_TIMEOUT)
        fixture.wait_sandbox(running, "suspended", timeout=120)
        live = {operation_id: operation(fixture, operation_id)["state"] for operation_id, _ in inline_work}
        fixture.context.record("inline_states_after_dispatch", live)
        fixture.context.verify(
            all(state == "running" for state in live.values()),
            "every inline create and wake must still be running, its claim live, once the dispatcher has run",
            inline_states_after_dispatch=live,
        )
    release_hold()
    expect_ordered_wake(fixture, ordering, ordered_suspend, ordered_wake)
    with fixture.context.phase("leader failover: await every accepted operation"):
        for operation_id, sandbox_id in inline_work:
            fixture.wait_operation(operation_id, timeout=DISPATCH_TIMEOUT + 300)
            fixture.wait_sandbox(sandbox_id, "running", timeout=180)
        ran = {
            operation_id: {"claims": claims(fixture, operation_id), "ends": terminal_events(fixture, operation_id)}
            for operation_id, _ in inline_work
        }
        fixture.context.record("inline_runs", ran)
        fixture.context.verify(
            all(run == {"claims": 1, "ends": 1} for run in ran.values()),
            "each inline create and wake must be claimed once and end once: no dispatcher may take over a live "
            "inline claim",
            inline_runs=ran,
        )
