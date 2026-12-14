"""Temporary capture sandboxes are recoverable across a service restart."""

import space_smoke as smoke


@smoke.scenario("local.template_capture_restart_reclaims_sandbox", cleanup_timeout_seconds=360)
def template_capture_restart_reclaims_sandbox(test: smoke.KindTemplateCapture) -> None:
    """After template-manager dies mid-capture, its replacement reclaims the
    original sandbox without intervention, even if it starts another capture."""
    with test.phase("interrupt capture and confirm the original row survived the process"):
        node, sandbox_id = test.interrupt()
    with test.phase("observe automatic removal of that exact capture sandbox"):
        test.expect_reclaimed(node, sandbox_id)
