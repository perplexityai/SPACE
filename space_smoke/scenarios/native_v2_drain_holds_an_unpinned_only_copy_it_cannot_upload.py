"""A v2 drain whose upload of a sandbox's only copy fails holds the worker, never terminates it, and finishes once the upload can land."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import unpinned_only_copy_refused

SCENARIO = "native.v2_drain_holds_an_unpinned_only_copy_it_cannot_upload"


# `native.v2_drain_publishes_an_unpinned_only_copy` with the worker's path to
# the object store cut before the drain, so the drain's upload of the only
# copy fails. Nothing rescues or releases it: the drain must hold the worker
# across several ticks and `:terminate`s, never fence it, and keep its row;
# the stored report names the sandbox pending on work the drain drives
# (`moving`) with a reason given; and the sandbox's control-plane row and
# catalog stay as seeded. For the hold to be the upload's, not the
# publication colliding with the kept capture, the reason's category must be
# the upload's, an upload job of the sandbox must have run and failed, and
# once the path is back the drain must finish on its own. The same with the
# artifact row dropped too is
# `native.v2_drain_holds_an_unpinned_only_copy_it_cannot_upload_with_no_artifact_row`.
# The body is `unpinned_only_copy_refused`.
@smoke.scenario(
    SCENARIO,
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="edits a worker's sandbox-manager database and cuts its object store, too invasive for the per-merge set",
)
def v2_drain_holds_an_unpinned_only_copy_it_cannot_upload(test: smoke.CommandSandboxFixture) -> None:
    """With the object store cut, a v2 drain of a worker holding an
    unpinned only copy holds it, its stored report naming the sandbox
    pending on its upload with a reason, and fences nothing across the watch
    and two `:terminate`s; the sandbox's row and catalog stay as seeded. An
    upload job of it ran and failed; once the path is back the drain
    reaches `drained` on its own. `:undrain` cancels it."""

    unpinned_only_copy_refused(test, SCENARIO)
