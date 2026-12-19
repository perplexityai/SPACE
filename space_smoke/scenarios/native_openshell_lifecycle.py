"""The stock OpenShell gateway and SPACE agree on the sandbox binding."""

import time
from uuid import uuid4

import grpc

from space_smoke.native_hardening import NativeHardeningFixture
from space_smoke.registry import scenario

ENDPOINT = "127.0.0.1:18080"
WORKSPACE = "default"


@scenario(
    "native.openshell_lifecycle",
    api_surfaces=("native",),
    backends=("kind",),
    tier="manual",
    manual_reason="Requires the OpenShell SDK and a port-forward to the Kind gateway.",
)
def openshell_lifecycle(test: NativeHardeningFixture) -> None:
    """Default and explicit SDK creates bind to running SPACE sandboxes.
    Deleting through the gateway removes both the binding and the native sandbox."""
    # Only this opt-in scenario needs the pinned SDK. SandboxRef omits agent_pod,
    # so read that field through the generated service shipped with the SDK.
    from openshell import SandboxClient
    from openshell._proto import openshell_pb2 as pb
    from openshell._proto import openshell_pb2_grpc as rpc

    with (
        SandboxClient(ENDPOINT, timeout=60) as client,
        grpc.insecure_channel(ENDPOINT) as channel,
    ):
        gateway = rpc.OpenShellStub(channel)
        invalid = pb.SandboxSpec()
        invalid.template.image = "ghcr.io/example/sandbox:latest"
        configured = pb.SandboxSpec()
        configured.template.driver_config.update({"space": {"owner": "caller"}})
        for rejected, expected in (
            (invalid, grpc.StatusCode.INVALID_ARGUMENT),
            (configured, grpc.StatusCode.FAILED_PRECONDITION),
        ):
            name = f"smoke-{uuid4().hex[:12]}"
            try:
                client.create(name=name, workspace=WORKSPACE, spec=rejected)
            except grpc.RpcError as error:
                if error.code() != expected:
                    raise
            else:
                client.delete(name, workspace=WORKSPACE, timeout_seconds=60)
                raise AssertionError("gateway accepted an unsupported create")

        explicit = pb.SandboxSpec()
        explicit.template.image = "seed:latest"
        for spec in (None, explicit):
            name = f"smoke-{uuid4().hex[:12]}"
            request = pb.GetSandboxRequest(name=name)
            request.workspace_scope.workspace = WORKSPACE
            try:
                created = client.create(name=name, workspace=WORKSPACE, spec=spec)
                fetched = client.get(name, workspace=WORKSPACE)
                listed = [
                    item.id
                    for page in client.list(workspace=WORKSPACE)
                    for item in page.items
                    if item.name == name
                ]
                test.context.verify(
                    listed == [created.id] and fetched.id == created.id,
                    "OpenShell create, get and list disagree",
                )
                deadline = time.monotonic() + 60
                while True:
                    status = gateway.GetSandbox(request, timeout=10).sandbox.status
                    if status.agent_pod:
                        break
                    if time.monotonic() >= deadline:
                        raise AssertionError(
                            "gateway never reported a SPACE sandbox ID"
                        )
                    time.sleep(0.5)
                native = test.wait_sandbox(status.agent_pod)
                observed = client.get(name, workspace=WORKSPACE)
                test.context.verify(
                    not any(
                        c.type == "Ready" and c.status == "True"
                        for c in observed.status.conditions
                    ),
                    "native running must not imply policy readiness",
                )
                test.context.verify(
                    native["id"] == status.agent_pod
                    and native["metadata"]
                    == {
                        "openshell.sandbox_id": created.id,
                        "openshell.sandbox_name": name,
                        "openshell.workspace": WORKSPACE,
                        "openshell.template": "seed:latest",
                    },
                    "gateway and native binding disagree",
                )
            finally:
                client.delete(
                    name, workspace=WORKSPACE, allow_missing=True, timeout_seconds=60
                )
            test.wait_sandbox(status.agent_pod, "deleted")
            test.context.verify(
                all(
                    item.id != created.id
                    for page in client.list(workspace=WORKSPACE)
                    for item in page.items
                ),
                "deleted sandbox is still listed",
            )
