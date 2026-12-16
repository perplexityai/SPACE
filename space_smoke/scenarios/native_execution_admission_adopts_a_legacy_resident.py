"""Fresh admission must not block acknowledged adoption of a legacy route."""

import space_smoke as smoke


@smoke.scenario(
    "native.execution_admission_adopts_a_legacy_resident",
    api_surfaces=("native",),
    backends=("kind",),
    substrates=("kubernetes",),
    tier="manual",
    manual_reason="rolls worker admission and recreates a legacy paused execution on isolated Kind",
)
def execution_admission_adopts_a_legacy_resident(test: smoke.CommandSandboxFixture) -> None:
    """A fresh placement and an unpublished resident route both activate with admission on."""
    workers = test.drain_v2
    workers.pin_to_resident_worker()
    with test.phase("admit a first placement and adopt the paused resident's route"):
        with workers.legacy_resident_admission(test.sandbox.sandbox_id, test.pause_resident, test.wake_from_resident_pause):
            workers.create_resident()
    test.expect_command(test.run_command_when_ready("printf awake"), stdout="awake")
