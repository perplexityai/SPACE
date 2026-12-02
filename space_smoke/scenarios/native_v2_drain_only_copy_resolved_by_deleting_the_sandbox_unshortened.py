"""As the delete-resolved only copy, with the node's cluster-deleted quiescence the product's."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import only_copy_resolved_by_delete

SCENARIO = "native.v2_drain_only_copy_resolved_by_deleting_the_sandbox_unshortened"


# A v2 drain holds a worker whose only copy of a suspended sandbox it can't
# upload; there is no rescue, and an operator resolves it by deleting the
# sandbox. This records, against the delete call's time, what that takes:
# each refusal of the admin force-delete, the control plane's row going,
# the node's own cleanup of the deleted sandbox while it is still sealed,
# the drain finishing, its terminate and the node row's deletion, and a
# wake answering not found. Kind's shortened quiescence is unset on the worker
# sandbox-manager for the run, so the node waits the product's 600 s. The body is
# `only_copy_resolved_by_delete`. It stops a worker, so it runs only by name.
@smoke.scenario(
    SCENARIO,
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=75,
    tier="manual",
    manual_reason="cuts a worker's object store, deletes a sandbox under its drain and terminates it",
)
def v2_drain_only_copy_resolved_by_deleting_the_sandbox_unshortened(test: smoke.CommandSandboxFixture) -> None:
    """As `native.v2_drain_only_copy_resolved_by_deleting_the_sandbox`, with
    the node's cluster-deleted quiescence the product's 600 s."""

    only_copy_resolved_by_delete(test, SCENARIO)
