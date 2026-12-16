"""A worker can lose a split Create's caller before the first Wake."""

import space_smoke as smoke


@smoke.scenario(
    "native.v2_drain_releases_abandoned_initializations",
    api_surfaces=("native",),
    backends=("kind",),
    substrates=("kubernetes",),
    tier="manual",
    manual_reason="interrupts worker creates before Wake on an isolated Kind bench",
)
def v2_drain_releases_abandoned_initializations(test: smoke.CommandSandboxFixture) -> None:
    """A sealed worker disposes retired and ownerless initializations, not another worker's recovery."""
    source = test.drain_v2
    with source.v2_controller(aws=True):
        with test.phase("preserve a suspended sandbox on the source worker"):
            source.pin_to_resident_worker()
            resident = source.create_resident()
            digest = source.fill_memory(resident, mib=32)
            resident.suspend()
            source.expect_suspended_unplaced(resident.sandbox_id)
            source.expect_new_capture(resident.sandbox_id)
            target = source.companion()
            source.release_other_worker()
            target.give_fake_instance()
        with test.phase("drain two abandoned split creates and verify a fresh sealed inventory"):
            target.drain_abandoned_initializations(resident)
        with test.phase("terminate the reference-free worker and delete its node row"):
            target.terminate()
        with test.phase("wake the original sandbox with the original memory"):
            resident.wake()
            source.expect_memory(resident, digest)
