"""A v2 drain uploads a suspended sandbox's unpinned only copy before it terminates the worker."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import unpinned_only_copy_uploaded

SCENARIO = "native.v2_drain_publishes_an_unpinned_only_copy"


# A worker can hold a suspended sandbox whose row pins no capture and whose
# capture is the only copy. Seeded (`StaleState.unpinned_only_copy`) from a
# real durable suspend: the catalog's rows of the capture are removed, so the
# control plane holds no copy, and only the three pin columns of the
# worker's row are cleared, the capture's artifact row and files kept. A v2
# drain must publish (adopt) and upload it: its terminate is dispatched only
# with a ready row of the capture it reported, and the drain deletes the
# node's row. The sandbox holds a guest file and is not woken until the
# node's row is gone; its control-plane row is then judged against
# `PIN_AFTER_NODE_GONE`, and a real wake lands it on the other worker,
# restored from the remote copy, with its file. The same shape with the
# artifact row dropped too is
# `native.v2_drain_publishes_an_unpinned_only_copy_with_no_artifact_row`; the
# refused upload `native.v2_drain_holds_an_unpinned_only_copy_it_cannot_upload`,
# the missing bytes `native.v2_drain_holds_an_unpinned_copy_with_missing_bytes`.
# The body is `unpinned_only_copy_uploaded`. It stops a worker, so it runs only
# by name.
@smoke.scenario(
    SCENARIO,
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="edits a worker's sandbox-manager database and terminates it, too invasive for the per-merge set",
)
def v2_drain_publishes_an_unpinned_only_copy(test: smoke.CommandSandboxFixture) -> None:
    """A resident suspended on a worker under a fake instance, its row there
    pinning nothing and the catalog holding no copy, holds its only copy. A
    v2 drain reaches `drained`, its terminate is dispatched with a ready row
    of the capture the node reported, and the node's row is deleted; the
    resident's row then reads as `PIN_AFTER_NODE_GONE` says, and a wake
    lands it on the other worker with its file."""

    unpinned_only_copy_uploaded(test, SCENARIO)
