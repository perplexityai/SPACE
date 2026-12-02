"""As the refused unpinned only copy, with the capture's artifact row dropped too, its directory kept."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import unpinned_only_copy_refused

SCENARIO = "native.v2_drain_holds_an_unpinned_only_copy_it_cannot_upload_with_no_artifact_row"


# `native.v2_drain_holds_an_unpinned_only_copy_it_cannot_upload` seeded as
# `native.v2_drain_publishes_an_unpinned_only_copy_with_no_artifact_row`: the
# pin cleared and the capture's artifact row dropped, its directory kept,
# with the object store cut. The same hold, for the upload's reason, and the
# same finish once the path is back. The body is
# `unpinned_only_copy_refused`.
@smoke.scenario(
    SCENARIO,
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="edits a worker's sandbox-manager database and cuts its object store, too invasive for the per-merge set",
)
def v2_drain_holds_an_unpinned_only_copy_it_cannot_upload_with_no_artifact_row(test: smoke.CommandSandboxFixture) -> None:
    """With the object store cut, a v2 drain of a worker holding an
    unpinned only copy holds it, its stored report naming the sandbox
    pending on its upload with a reason, and fences nothing across the watch
    and two `:terminate`s; the sandbox's row and catalog stay as seeded. An
    upload job of it ran and failed; once the path is back the drain
    reaches `drained` on its own. `:undrain` cancels it."""

    unpinned_only_copy_refused(test, SCENARIO)
