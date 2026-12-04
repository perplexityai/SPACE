"""With the restore dispatch fence on, a resume's first request succeeds though the restore pod activated in place."""

import space_smoke as smoke

CYCLES = 96


# The race is every restore's own: a restore pod's runtime starts as the pod
# does, and once the owner records the pod's address the node's report of it
# can move the row to `started` before the owner's pre-Wake check, which then
# refused a restore that had already landed. No fault widens the window, so
# the scenario repeats ordinary cycles. On a 32-CPU Kind bench, a build
# without the fix refused 6 of 86 native wakes' first attempts and none of 86
# ECW connects; 48 native wakes then miss the defect about 3% of the time.
# (Resuming several sandboxes at once did not raise the rate there.) Each
# cycle is a create, a write, a suspend, one resume request and a command
# (~6.5 s on Kind); the two env rollouts add ~30 s. Each suspend's uploads
# also take one-hour storage sessions from the Kind object store's IAM
# service, which stopped issuing them at 1000 live sessions on that bench: a
# run took about 380, so back-to-back runs within the hour can exhaust it, and
# the suspends then fail as uploads that never become durable.
@smoke.scenario(
    "local.restore_dispatch_fence_in_place_activation",
    tier="main",
    sandbox=smoke.SandboxConfig(timeout=1800),
)
def restore_dispatch_fence_in_place_activation(test: smoke.KindEcw) -> None:
    """With `SPACE_RESTORE_DISPATCH_FENCE_ENABLED` on for the public API and the
    cluster controller, every resume of a suspended sandbox succeeds on its
    first request, through ECW `connect` (restored by the API) and the native
    `:wake` (restored by the controller's dispatcher) alike: no 5xx, no
    requeued attempt, and the sandbox then runs a command with the state it
    was suspended with. The fence's switch is restored to what was captured."""

    fence = test.restore_dispatch_fence

    with test.phase("turn the restore dispatch fence on for the public API and the cluster controller"):
        fence.enable_fence()

    with test.phase(f"{CYCLES} cycles: create, suspend, resume once by ECW connect or native wake"):
        results = fence.run_cycles(CYCLES)

    with test.phase("restore the fence's standing env"):
        fence.restore()

    with test.phase("every first resume request succeeded"):
        fence.expect_every_first_request_succeeded(results)
