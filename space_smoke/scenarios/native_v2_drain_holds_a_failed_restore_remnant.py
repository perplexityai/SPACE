"""With the node cleanup switch and retirement off, a v2 drain holds a worker that keeps a failed restore's remnant."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import held_failed_restore_remnant

SCENARIO = "native.v2_drain_holds_a_failed_restore_remnant"


# A cross-node restore whose artifact staging fails on a worker leaves the
# row it wrote there `restoring`, with the failure, for a retry. It is driven
# for real: the worker's object-store path is cut the moment the restore's
# rootfs pull begins. The node-side cleanup of such a row ships behind a
# default-off sandbox-manager switch, so with it off the drain must hold the
# worker with the remnant pending. Abandoned-restore retirement is off here,
# its documented default;
# `native.v2_drain_holds_a_failed_restore_remnant_with_retirement` turns it
# on, and `native.v2_drain_cleans_a_failed_restore_remnant` the cleanup.
# The body, and the setting each scenario runs with, are
# `held_failed_restore_remnant` and `HELD_REMNANT_RETIREMENT`.
@smoke.scenario(
    SCENARIO,
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=75,
    tier="manual",
    manual_reason="cuts a worker's object store mid-restore and holds its drain, too invasive for the per-merge set",
)
def v2_drain_holds_a_failed_restore_remnant(test: smoke.CommandSandboxFixture) -> None:
    """With the remnant cleanup switch and abandoned-restore retirement off, a
    worker under a fake instance keeps a failed restore's row `restoring`.
    A v2 drain holds it, reporting the remnant pending, and fences nothing
    across the watch and two `:terminate`s; `:undrain` cancels it, and a
    wake reads the sandbox's file back."""

    held_failed_restore_remnant(test, SCENARIO)
