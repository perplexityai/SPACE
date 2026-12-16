"""An abandoned download cannot pin its worker or require a live object store."""

import space_smoke as smoke


@smoke.scenario(
    "native.v2_drain_releases_a_restore_download",
    api_surfaces=("native",),
    backends=("kind",),
    substrates=("kubernetes",),
    tier="manual",
    manual_reason="rolls worker services and interrupts a restore on an isolated Kind bench",
)
def v2_drain_releases_a_restore_download(test: smoke.CommandSandboxFixture) -> None:
    """A never-published restore loses its cache, not its suspended control-plane row."""
    drain_download(test, retry_inputs=False)


def drain_download(test: smoke.CommandSandboxFixture, *, retry_inputs: bool) -> None:
    source = test.drain_v2
    with source.v2_controller():
        with test.phase("prepare a resident and an empty drain destination"):
            source.pin_to_resident_worker()
            resident = source.create_resident()
            digest = source.fill_memory(resident, mib=32)
            target = source.companion()
            source.release_other_worker()
            target.give_fake_instance()
        with target.abandoned_download(resident, retry_inputs=retry_inputs):
            with test.phase("drain the download worker without object storage"):
                target.drain()
                target.expect_drained(timeout=180)
        with test.phase("the original sandbox still wakes with its memory"):
            resident.wake()
            source.expect_memory(resident, digest)
