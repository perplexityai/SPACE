import time

from space_smoke.native_hardening import NativeHardeningFixture
from space_smoke.openshell_gateway import ENDPOINT, WORKSPACE, OwnedSandbox
from space_smoke.registry import scenario


@scenario(
    "native.openshell_lifecycle",
    api_surfaces=("native",),
    backends=("kind",),
    tier="manual",
    manual_reason="Requires the OpenShell SDK and a port-forward to the Kind gateway.",
)
def openshell_lifecycle(test: NativeHardeningFixture) -> None:
    """Default and explicit SDK creates bind to running SPACE sandboxes, which the
    gateway reports Ready once the driver accepts their configuration.
    Deleting through the gateway removes both the binding and the native sandbox."""
    from openshell import SandboxClient
    from openshell._proto import openshell_pb2 as pb

    with SandboxClient(ENDPOINT, timeout=60) as client:
        explicit = pb.SandboxSpec()
        explicit.template.image = "seed:latest"
        for spec in (None, explicit):
            owned = OwnedSandbox(test)
            created_id = owned.create(client, spec)
            observed = client.get(owned.name, workspace=WORKSPACE)
            listed = [
                item.id
                for page in client.list(workspace=WORKSPACE)
                for item in page.items
                if item.name == owned.name
            ]
            test.context.verify(
                listed == [created_id] and observed.id == created_id,
                "OpenShell create, get and list disagree",
            )
            # With OPENSHELL_GATEWAY_ENDPOINT set, the
            # driver accepts the configuration once SPACE runs, so the gateway
            # reports Ready with the native sandbox as agent_pod.
            deadline = time.monotonic() + 60
            while not any(
                c.type == "Ready" and c.status == "True"
                for c in observed.status.conditions
            ):
                test.context.verify(
                    time.monotonic() < deadline,
                    "gateway never reported the running sandbox Ready",
                )
                time.sleep(0.5)
                observed = client.get(owned.name, workspace=WORKSPACE)
            test.context.verify(
                owned.space_id is not None and owned.space_id.startswith("sbx_"),
                "gateway did not name the SPACE sandbox",
            )
            owned.delete(client)
            test.context.verify(
                all(
                    item.id != created_id
                    for page in client.list(workspace=WORKSPACE)
                    for item in page.items
                ),
                "deleted sandbox is still listed",
            )
