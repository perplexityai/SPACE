"""Exercise the older, pre-witness layout separately from a received instance."""

import space_smoke as smoke
from space_smoke.scenarios.native_v2_drain_releases_a_restore_download import drain_download


@smoke.scenario(
    "native.v2_drain_releases_unmarked_retry_inputs",
    api_surfaces=("native",),
    backends=("kind",),
    substrates=("kubernetes",),
    tier="manual",
    test_hooks="SPACE_NODE_DISK_ADMISSION_ALLOCATION_RESERVATION_BYTES",
    manual_reason="temporarily refuses instance allocations on an isolated Kind bench",
)
def v2_drain_releases_unmarked_retry_inputs(test: smoke.CommandSandboxFixture) -> None:
    """An older retry's verified inputs can be reclaimed without its pull history."""
    drain_download(test, retry_inputs=True)
