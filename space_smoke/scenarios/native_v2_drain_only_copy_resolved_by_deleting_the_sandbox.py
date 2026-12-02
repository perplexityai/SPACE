"""A v2 drain held on an only copy it can't upload is resolved by deleting the sandbox."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import only_copy_resolved_by_delete

SCENARIO = "native.v2_drain_only_copy_resolved_by_deleting_the_sandbox"


# A v2 drain holds a worker whose only copy of a suspended sandbox it can't
# upload; there is no rescue, and an operator resolves it by deleting the
# sandbox. This records, against the delete call's time, what that takes:
# each refusal of the admin force-delete, the control plane's row going,
# the node's own cleanup of the deleted sandbox while it is still sealed,
# the drain finishing, its terminate and the node row's deletion, and a
# wake answering not found. Its only copy is the unpinned one
# (`unpinned_only_copy`, D1u); the natural one, its own upload failing, is
# `native.v2_drain_natural_only_copy_resolved_by_deleting_the_sandbox`. The
# node's cluster-deleted quiescence is Kind's
# (`SPACE_SBX_CLUSTER_DELETED_QUIESCENCE_SECS=10`); the product's is
# `native.v2_drain_only_copy_resolved_by_deleting_the_sandbox_unshortened`.
# The body is `only_copy_resolved_by_delete`. It stops a worker, so it runs
# only by name.
@smoke.scenario(
    SCENARIO,
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=60,
    tier="manual",
    manual_reason="cuts a worker's object store, deletes a sandbox under its drain and terminates it",
)
def v2_drain_only_copy_resolved_by_deleting_the_sandbox(test: smoke.CommandSandboxFixture) -> None:
    """A v2 drain holds a worker on an only copy it can't upload; an admin
    force-delete of the sandbox, with the fault kept, succeeds, the control
    plane's row goes, the node removes its row and the capture while sealed,
    the drain finishes and the worker is terminated, and a wake answers not
    found. Each step is timed against the delete call."""

    only_copy_resolved_by_delete(test, SCENARIO)
