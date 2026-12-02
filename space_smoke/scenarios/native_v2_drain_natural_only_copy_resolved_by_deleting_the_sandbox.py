"""A v2 drain held on a natural only copy, its own upload failing, is resolved by deleting the sandbox."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import only_copy_resolved_by_delete

SCENARIO = "native.v2_drain_natural_only_copy_resolved_by_deleting_the_sandbox"


# The natural only copy, with no seed: a resident's suspend on a worker under
# a fake instance runs with the worker's object store already cut, so its own
# upload fails, the worker keeps the capture pinned and the control plane's
# row stays on the worker with no remote copy anywhere. A v2 drain holds the
# worker for it; an admin force-delete of the sandbox, the fault kept,
# resolves it. Recorded against the delete call's time: each refusal of the
# delete beside the sandbox's snapshot attempts, the control plane's row
# (none, or a tombstone), the node's own cleanup while sealed and draining
# beside its upload jobs, the drain finishing, its terminate, and a wake
# answering not found. The node's cluster-deleted quiescence is the
# product's 600 s, Kind's shortened one unset for the run. The body is
# `only_copy_resolved_by_delete`. It stops a worker, so it runs only by name.
@smoke.scenario(
    SCENARIO,
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=75,
    tier="manual",
    manual_reason="cuts a worker's object store, deletes a sandbox under its drain and terminates it",
)
def v2_drain_natural_only_copy_resolved_by_deleting_the_sandbox(test: smoke.CommandSandboxFixture) -> None:
    """A suspend with the object store cut leaves a worker under a fake
    instance holding the only copy; a v2 drain holds the worker on it. An
    admin force-delete of the sandbox, the fault kept, succeeds, the control
    plane's row goes, the node removes its row and the cache while still
    sealed and draining, the drain finishes and the worker is terminated,
    and a wake answers not found. Each step is timed against the delete
    call, with whether each blocker was met."""

    only_copy_resolved_by_delete(test, SCENARIO)
