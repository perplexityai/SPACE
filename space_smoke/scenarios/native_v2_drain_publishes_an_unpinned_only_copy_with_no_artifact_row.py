"""A v2 drain uploads an unpinned only copy whose artifact row is gone, its directory kept."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import unpinned_only_copy_uploaded

SCENARIO = "native.v2_drain_publishes_an_unpinned_only_copy_with_no_artifact_row"


# `native.v2_drain_publishes_an_unpinned_only_copy` with the capture's
# artifact row on the worker dropped too, its directory kept: an unpinned
# suspended row over bytes no artifact row names. The drain must still
# publish and upload the only copy before it terminates the worker, and the
# sandbox wakes on the other worker with its file. The body is
# `unpinned_only_copy_uploaded`. It stops a worker, so it runs only by name.
@smoke.scenario(
    SCENARIO,
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="edits a worker's sandbox-manager database and terminates it, too invasive for the per-merge set",
)
def v2_drain_publishes_an_unpinned_only_copy_with_no_artifact_row(test: smoke.CommandSandboxFixture) -> None:
    """A resident suspended on a worker under a fake instance, its row there
    pinning nothing and the catalog holding no copy, holds its only copy,
    its capture's artifact row gone and its directory kept. A
    v2 drain reaches `drained`, its terminate is dispatched with a ready row
    of the capture the node reported, and the node's row is deleted; the
    resident's row then reads as `PIN_AFTER_NODE_GONE` says, and a wake
    lands it on the other worker with its file."""

    unpinned_only_copy_uploaded(test, SCENARIO)
