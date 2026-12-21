"""Exercise the console through its in-cluster Service, without a browser."""

import space_smoke as smoke


@smoke.scenario(
    "local.ui_service_serves_console",
    tier="manual",
    manual_reason="Selected by the Bazel Kind baseline, which deploys the UI image.",
)
def ui_service_serves_console(test: smoke.KindAdmin) -> None:
    """The console Service answers its health check and serves the nonempty
    JavaScript bundle referenced by its home page from inside the cluster."""

    with test.phase("fetch health, home page and script through the console Service"):
        test.console.expect_service_assets()
