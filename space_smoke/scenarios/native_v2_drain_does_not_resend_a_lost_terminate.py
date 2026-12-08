"""A v2 drain whose terminate response was lost reads the instance terminating and sends it once."""

import space_smoke as smoke

TERMINATE = "TerminateInstanceInAutoScalingGroup"
DESCRIBE = "DescribeAutoScalingInstances"
# The group Kind's fake EC2 models for the drained worker's instance: room to
# shrink, so each decrementing terminate it accepts lowers desiredSize by one.
GROUP = "fixture-workers"
DESIRED = 3


# `native.v2_drain_terminates_its_worker` with the first terminate's answer
# lost on the way back. Kind's fake EC2 models the worker's instance as a
# member of an Auto Scaling group (`drain.fake_asg_groups`): its terminate
# moves it to Terminating:Wait, lowers the group's desired capacity, and keeps
# the instance running; its first response is dropped, the connection closed
# unanswered. The drain, started without replacement, so its terminate asks
# for the decrement, sees the call fail and tries again; before each send it
# reads the instance's Auto Scaling lifecycle, and on Terminating:Wait it
# records the dispatch without sending. A second send would lower desired
# capacity twice, shrinking the group by a node it never drained. Once the
# dispatch is recorded the fake's request log and model are read, the instance
# is marked terminated, and the run ends as the stock terminate does. It stops
# a worker, so it runs only by name.
@smoke.scenario(
    "native.v2_drain_does_not_resend_a_lost_terminate",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    backends=("kind",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="stops a Kind worker and replaces it, too invasive for the per-merge set",
)
def v2_drain_does_not_resend_a_lost_terminate(test: smoke.CommandSandboxFixture) -> None:
    """A v2-drained worker whose instance's Auto Scaling group accepts the
    decrementing terminate but loses its response is sent that terminate
    once: the drain reads the instance Terminating:Wait, records the dispatch
    under its generation and fence without sending again, and the group's
    desired capacity drops by one. Once the instance is terminated the drain
    deletes the node's row with no tombstone, and the worker comes back."""

    drain = test.drain_v2
    seen: dict[str, object] = {}

    with drain.v2_controller(aws=True):
        with test.phase("pin the worker the fixture is not on, under a fake AWS instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            instance = drain.give_fake_instance()
            test.sandbox.suspend()
            drain.release_other_worker()

        member = {"instance_id": instance, "lifecycle": "InService", "drop_terminate_responses": 1}
        group = {
            "name": GROUP,
            "asg": GROUP + "-asg",
            "scaling": {"minSize": 0, "desiredSize": DESIRED, "maxSize": DESIRED},
            "members": [member],
        }
        with drain.fake_asg_groups([group]) as watch:
            with test.phase("drain with engine v2, without replacement, until drained"):
                drain.drain(replace_after_terminate=False)
                drain.expect_drained()

            # The evidence is read before the mark; the mark runs even when
            # the read fails, so the drain can still finish.
            def after_dispatch() -> None:
                try:
                    seen.update(drain.fake_asg_evidence(watch, instance))
                finally:
                    drain.fake_ec2_terminate(instance)

            with test.phase(":terminate, its first answer lost: one send, then the row goes"):
                drain.terminate(after_dispatch=after_dispatch)

        with test.phase("the terminate was sent once, and the group shrank by one"):
            test.record("fake_asg_evidence", seen)
            requests = list(seen.get("requests") or [])
            sends = [r for r in requests if r.get("action") == TERMINATE]
            test.verify(
                len(sends) == 1
                and sends[0].get("decrement") is True
                and sends[0].get("disposition") == "dropped",
                "the drain did not send one decrementing terminate, its response lost",
                sends=sends,
            )
            reads_after = [
                r
                for r in requests
                if r.get("action") == DESCRIBE
                and r.get("disposition") == "answered"
                and r["seq"] > sends[0]["seq"]
            ]
            test.verify(
                bool(reads_after),
                "the drain never read the instance's lifecycle after the lost terminate",
                requests=requests,
            )
            held = seen.get("group") or {}
            members = held.get("members") or [{}]
            test.verify(
                held.get("scaling", {}).get("desiredSize") == DESIRED - 1
                and members[0].get("lifecycle") == "Terminating:Wait"
                and not members[0].get("drop_terminate_responses"),
                "the group's desired capacity or the instance's lifecycle isn't one terminate's",
                group=held,
            )
            test.verify(
                seen.get("ec2_state") == "running",
                "the accepted terminate did not leave the instance running until it was marked",
                ec2_state=seen.get("ec2_state"),
            )

        with test.phase("the fixture sandbox still wakes"):
            test.sandbox.wake()
