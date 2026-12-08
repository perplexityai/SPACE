"""User calls before and after a v2 drain's deadline: calls pass until the node suspends, activations wait for durability."""

import json
import time
from collections.abc import Mapping
from typing import cast
from urllib.error import HTTPError

import space_smoke as smoke
from space_smoke.capabilities import ProcessSandbox, RawCallSandbox, ResidentLifecycleSandbox
from space_smoke.drain_v2 import (
    CALLS_LEAD_SECONDS,
    NODE_SUSPEND_SECONDS,
    UPLOAD_RETRY_SECONDS,
    recovery_refused_by_the_drain,
    runtime_unreachable,
)

PATH = "/tmp/space-smoke-v2-calls.txt"
# The drain's first hold: the run's calls before the deadline (a delete, a
# Rollback, a pause and its wake elsewhere) fit inside it on any bench. Once
# they are done the run brings the deadline in (`LEAD_SECONDS`), rather than
# wait out the rest of a hold sized for the slowest bench.
HOLD_SECONDS = 900
# How far ahead the deadline lands once brought in, the uploads already
# cut: at least an 18 s watch of the sandbox held, three of its 5 s reads,
# until the calls start `CALLS_LEAD_SECONDS` before it; up to a tick more,
# as the deadline is put just past one of the controller's ticks so the
# calls have a few seconds past it before the node's suspend. Nothing tells
# the node of the new deadline (`bring_deadline_to`), so nothing here waits
# for that.
LEAD_SECONDS = CALLS_LEAD_SECONDS + 18
# The resident deleted as the drain began is long gone by the end: its
# delete, the node's report of it and the finalize, measured in seconds,
# with a minute's margin.
DELETED_SECONDS = 120
# The node's teardown of the VM it suspends: it stages the snapshot and
# tears the runtime down in under a second on Kind, so its row leaves
# `suspending` well inside this bound.
TEARDOWN_SECONDS = 60
# How long the process listings, or the stats calls, go on once the pod has
# ended, until one is answered the way only a placed row is. The first is,
# measured on Kind; each call is answered within the client's request timeout.
LISTING_SECONDS = 30
LISTING_INTERVAL_SECONDS = 3


def process_list_answer(sandbox: ProcessSandbox) -> object:
    """One `GET /v1/sandboxes/{id}/processes`: the number of processes
    listed, or the refusal's status, `Retry-After` and JSON body, or the
    transport error's type."""

    try:
        return len(sandbox.list_processes())
    except HTTPError as error:
        try:
            body = json.loads(error.read() or b"{}")
        except ValueError:
            body = {}
        return {"status": error.code, "retry_after": error.headers.get("Retry-After"), "body": body}
    except OSError as error:
        return {"error": type(error).__name__}


def refused_by_the_recovery_gate(answer: object) -> bool:
    return isinstance(answer, Mapping) and recovery_refused_by_the_drain(answer)


# `native.v2_drain_evacuates_every_resident` is the drain with no user in the
# way. Here the calls meet a drain with a hold, the gate on either side of its
# deadline: a delete as the drain begins; before the deadline, a running
# sandbox's calls and a Rollback on it, which the sealed node refuses up
# front (E10), and a wake of one its user paused, which the drain makes
# durable first; past the deadline, calls to the running sandbox, which pass
# until the node suspends it, and a wake and a command while the suspend
# can't upload. A node-initiated suspend reaches the row only once it is
# durable, so the row still says `started`: the wake answers "already
# completed" and the command is accepted and waits, an accepted gap, and
# nothing may boot the sandbox elsewhere meanwhile. Process listings then
# reach the node's runtime through the API's runtime client, whose pod
# resolution meets the pod the suspend tore down; it must leave the row on
# the node, or the row is never projected `suspended`. The node suspends a
# paused VM too, even while it holds, and stats reach it through the
# non-recovering client, whose pod resolution must leave that row on the
# node as well. Each refusal's shape is the drain gate's tests
# (`drain_guard_postgres_tests.rs`, `drain_recovery_gate_tests.rs`) and the
# node's Rollback refusal the seal's (`activation_seal/tests.rs`).
@smoke.scenario(
    "native.v2_drain_meets_user_calls",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="timing-sensitive on Kind: its calls past the deadline race the controller's first evacuating tick",
)
def v2_drain_meets_user_calls(test: smoke.CommandSandboxFixture) -> None:
    """Of four residents of a worker v2-drained with a hold, one
    deleted as the drain begins is gone and doesn't hold the drain. Before
    the deadline the running one answers calls; a Rollback of it is refused
    on the sealed worker, and it keeps running there with its data intact.
    A wake of the one its user paused is told to retry with a 503, never a
    409, and lands it on the other worker once the drain made it durable.
    With the worker's uploads cut, another one its user pauses is suspended
    by the holding node, and once its pod is terminal or gone a stats call
    finds no runtime and its row still reads `paused` on the worker. The
    deadline is then brought in with a shorter hold; the node holds the
    running one until it, and from just before it each call that meets the
    running one passes until the node suspends it, and at least one meets
    it past the deadline, or the run ends
    inconclusive. Once the node suspends it, with its upload cut, a wake and
    a command of it are recorded; once its pod is terminal or gone, a process
    listing of it is refused by the API's recovery gate, its row still reads
    `started` on the worker, and no second execution of it runs off the
    worker. A pod that doesn't end in time ends the run inconclusive. Once
    the upload goes through, both rows read `suspended`, and wakes land them
    on the other worker, their data intact. The node reaches `drained`."""

    drain = test.drain_v2

    with drain.v2_controller():
        with test.phase("pin four residents to one worker; snapshot the running one's disk"):
            # A v2 drain needs the node's instance recorded; re-registering
            # under a fake one deletes the pods there, so the fixture's
            # worker is left alone.
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            serving = drain.create_resident()
            user_paused = drain.create_resident()
            deleted = drain.create_resident()
            held_paused = drain.create_resident()
            drain.write_file(serving, PATH, "before the snapshot")
            snapshot = drain.node_disk_snapshot(serving)
            drain.write_file(serving, PATH)
            drain.write_file(user_paused, PATH)
            drain.write_file(held_paused, PATH)
            test.sandbox.suspend()
            drain.release_other_worker()

        with test.phase("drain with a hold, then delete one resident"):
            drain.drain(hold=HOLD_SECONDS)
            test.delete_sandbox(deleted)
            drain.wait_for_reported()

        with test.phase("before the deadline: the running one answers; a Rollback of it is refused"):
            drain.expect_held(serving.sandbox_id)
            drain.expect_file(serving, PATH)
            drain.expect_rollback_refused(serving, snapshot)
            drain.expect_file(serving, PATH)

        with test.phase("before the deadline: a wake of a paused one is told to retry, then lands elsewhere"):
            cast(ResidentLifecycleSandbox, user_paused).pause()
            answer = drain.request_activation(user_paused)
            drain.expect_retried_never_conflict(answer)
            drain.expect_back_elsewhere(user_paused.sandbox_id, "started")
            drain.expect_file(user_paused, PATH)

        with test.phase("cut the drained worker's uploads"):
            uploads = drain.block("object-store")

        # The node suspends a paused VM while it holds, and its suspend reaches
        # the row only once its snapshot is durable: with the upload cut the
        # row still reads `paused` once the node has taken the VM down.
        with test.phase("while the upload is cut: a paused one the node suspends stays placed once its pod ends"):
            cast(ResidentLifecycleSandbox, held_paused).pause()
            suspended_by = time.monotonic() + NODE_SUSPEND_SECONDS
            while (state := drain.node_state(held_paused.sandbox_id)) != "suspended":
                test.verify(
                    time.monotonic() < suspended_by,
                    "the holding node never suspended the paused sandbox",
                    sandbox_id=held_paused.sandbox_id,
                    node_state=state,
                )
                test.wait(2)
            drain.expect_execution_pod_ended(held_paused.sandbox_id)
            stats: list[dict[str, object]] = []
            until = time.monotonic() + LISTING_SECONDS
            while True:
                answer = cast(RawCallSandbox, held_paused).stats_answer()
                stats.append({"status": answer.status, "retry_after": answer.retry_after, "body": answer.body})
                if runtime_unreachable(stats[-1]) or time.monotonic() >= until:
                    break
                test.wait(LISTING_INTERVAL_SECONDS)
            test.record("stats_of_the_paused_one_after_its_pod_ended", stats)
            test.verify(
                runtime_unreachable(stats[-1]),
                "no stats call of the paused sandbox resolved its ended pod and found no runtime",
                stats=stats,
            )
            drain.expect_placed_on_the_drained_node(held_paused.sandbox_id, "paused")

        with test.phase("bring the deadline in"):
            # The uploads were cut first, so the deadline is at least the lead
            # after the cut.
            drain.bring_deadline_to(LEAD_SECONDS, after_a_tick=True)
            drain.expect_started_until_deadline([serving.sandbox_id], margin=CALLS_LEAD_SECONDS)

        with test.phase("around the deadline: calls to the running one pass until the node suspends it"):
            calls = drain.expect_calls_pass_until_suspended(serving)

        # The node's suspend reaches the row only once its snapshot is
        # durable: with the upload cut the row still reads `started`, and the
        # node reports the sandbox pending, moving.
        with test.phase("the node suspends it; while its upload is cut nothing runs it elsewhere"):
            drain.expect_left_started(serving.sandbox_id)
            # The row still reads `started`, an accepted gap: what a wake and a
            # command get is recorded, not judged.
            woken = drain.request_activation(serving, timeout=60)
            test.record("wake_while_cut", woken)
            call = cast(RawCallSandbox, serving).command_answer("true")
            test.record(
                "command_while_cut",
                {"status": call.status, "retry_after": call.retry_after, "body": call.body},
            )
            # A listing goes through the API's runtime client, unlike the
            # command, and resolves the sandbox's pod. Once the node has taken
            # the VM down, its pod goes terminal while the row still reads
            # `started`. What the listings answer until then is recorded;
            # once the pod has ended, one must be the recovery gate's refusal,
            # which only a row still placed on the worker gets, and the row
            # must still be there.
            teardown = time.monotonic() + TEARDOWN_SECONDS
            while drain.node_state(serving.sandbox_id) == "suspending":
                test.verify(
                    time.monotonic() < teardown,
                    "the node never finished taking the suspended sandbox's VM down",
                    sandbox_id=serving.sandbox_id,
                )
                test.wait(1)
            test.record("node_state_after_teardown", drain.node_state(serving.sandbox_id))
            before = drain.expect_execution_pod_ended(
                serving.sandbox_id,
                probe=lambda: process_list_answer(cast(ProcessSandbox, serving)),
            )
            test.record("process_lists_before_the_pod_ended", before)
            listings = []
            until = time.monotonic() + LISTING_SECONDS
            while True:
                listings.append(process_list_answer(cast(ProcessSandbox, serving)))
                if refused_by_the_recovery_gate(listings[-1]) or time.monotonic() >= until:
                    break
                test.wait(LISTING_INTERVAL_SECONDS)
            test.record("process_lists_after_the_pod_ended", listings)
            test.verify(
                refused_by_the_recovery_gate(listings[-1]),
                "no process listing after the pod ended was refused by the API's recovery gate",
                listings=listings,
            )
            drain.expect_placed_on_the_drained_node(serving.sandbox_id, "started")
            drain.expect_no_second_execution(serving.sandbox_id)

        with test.phase("the upload goes through: wakes land both elsewhere"):
            uploads.release()
            drain.expect_suspended_by_the_node(serving.sandbox_id, timeout=UPLOAD_RETRY_SECONDS)
            drain.expect_suspended_by_the_node(held_paused.sandbox_id, timeout=UPLOAD_RETRY_SECONDS)
            drain.wake_elsewhere(serving)
            drain.expect_file(serving, PATH)
            drain.wake_elsewhere(held_paused)
            drain.expect_file(held_paused, PATH)

        with test.phase("the deleted resident is gone and the node drains"):
            drain.expect_deleted(deleted.sandbox_id, timeout=DELETED_SECONDS)
            # The others were woken elsewhere before the drain ended, so the
            # last report names none of them.
            drain.expect_drained()
            test.sandbox.wake()

        with test.phase("undrain"):
            drain.undrain_and_expect_cancelled()

        # Last, so every check above still decides a failure: a run with no
        # call past the deadline judged none there, and passes nothing.
        drain.expect_sampled_past_deadline(calls)
