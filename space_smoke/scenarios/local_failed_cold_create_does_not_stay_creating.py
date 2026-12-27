"""A cold create its node gives up fails, and leaves nothing that stays `creating`."""

import space_smoke as smoke


# The fault holds node-manager on every sandbox worker for under a minute (see
# `space_smoke.failed_cold_create`). Do not run it beside another smoke on the
# same cluster: holding node-manager stalls every start and suspend.
@smoke.scenario(
    "local.failed_cold_create_does_not_stay_creating",
    sandbox=smoke.SandboxConfig(timeout=900),
)
def failed_cold_create_does_not_stay_creating(test: smoke.KindEcw) -> None:
    """A cold create whose start times out on its node, which rolls the node's row
    back to `created`, fails its operation; the sandbox is then gone or reported as
    failed, never still creating, and its pod is removed."""

    failed_create = test.failed_cold_create

    with test.phase("fail a cold create on its node"):
        failed_create.create_while_node_managers_held(template=test.sandbox_template_selector())

    with test.phase("the create operation fails"):
        failed_create.expect_create_failed(timeout=240)

    with test.phase("nothing is left creating"):
        failed_create.expect_nothing_left_creating(timeout=120)
