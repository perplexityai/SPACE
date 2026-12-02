"""A v2 drain finishes past a capture already uploaded whose stamp on the worker lags, the sandbox placed on the other worker."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import uploaded_capture_with_a_lagging_stamp

SCENARIO = "native.v2_drain_finishes_past_an_uploaded_capture_placed_elsewhere"


# The counterpart of `native.v2_drain_holds_for_a_capture_newer_than_the_marker`:
# there the upload was refused, here it is proven complete. The worker's
# capture of a suspended sandbox is ready in the catalog with a live storage
# location, while the worker's own backup-completed stamp on it is cleared
# (the stale seed's one write on the node) and the sandbox is placed
# on the other worker. A v2 drain must recognise the capture as uploaded, by the
# placement-independent backup lookup, stamp it, report the sandbox
# evacuated and finish, never holding or failing on a lookup scoped to the
# worker; then terminate, delete the node's row, and a real wake reads the
# guest file back. The body is `uploaded_capture_with_a_lagging_stamp`. It
# stops a worker, so it runs only by name.
@smoke.scenario(
    SCENARIO,
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="edits a worker's sandbox-manager database and terminates it, too invasive for the per-merge set",
)
def v2_drain_finishes_past_an_uploaded_capture_placed_elsewhere(test: smoke.CommandSandboxFixture) -> None:
    """A suspended sandbox's capture is ready and live in the catalog, its
    stamp on the worker cleared, the sandbox placed on the other worker. A
    v2 drain stamps it, reports the sandbox evacuated and reaches
    `drained`; the worker is terminated and its node row deleted, and a
    wake lands the sandbox on the other worker with its file."""

    uploaded_capture_with_a_lagging_stamp(test, SCENARIO)
