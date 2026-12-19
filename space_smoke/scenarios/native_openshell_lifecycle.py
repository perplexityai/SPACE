"""The stock OpenShell gateway and SPACE agree on the sandbox binding."""

import time
from dataclasses import dataclass, field
from uuid import uuid4

import grpc

from space_smoke.native_hardening import NativeHardeningFixture
from space_smoke.registry import scenario
from space_smoke.runtime import Compensation

ENDPOINT = "127.0.0.1:18080"
WORKSPACE = "default"


@dataclass
class _OwnedSandbox:
    """The SDK bypasses native create tracking and closes before teardown."""

    test: NativeHardeningFixture
    name: str = field(default_factory=lambda: f"smoke-{uuid4().hex[:12]}")
    space_id: str | None = None
    cleanup: Compensation = field(init=False)

    def __post_init__(self) -> None:
        self.cleanup = self.test.context.scope.defer(
            f"delete OpenShell sandbox {self.name}",
            self._retry_delete,
            critical=True,
            timeout_seconds=60,
        )

    def _retry_delete(self) -> None:
        from openshell import SandboxClient

        with SandboxClient(ENDPOINT, timeout=10) as client:
            for attempt in range(3):
                try:
                    client.delete(
                        self.name,
                        workspace=WORKSPACE,
                        allow_missing=True,
                        timeout_seconds=10,
                    )
                    break
                except grpc.RpcError as error:
                    if attempt == 2 or error.code() not in (
                        grpc.StatusCode.UNAVAILABLE,
                        grpc.StatusCode.DEADLINE_EXCEEDED,
                    ):
                        raise
                    time.sleep(1)
        if self.space_id:
            self.test.wait_sandbox(self.space_id, "deleted", timeout=20)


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
        other = pb.SandboxSpec()
        other.template.image = "private:latest"
        for rejected, expected in (
            (invalid, grpc.StatusCode.INVALID_ARGUMENT),
            (other, grpc.StatusCode.INVALID_ARGUMENT),
            (configured, grpc.StatusCode.FAILED_PRECONDITION),
        ):
            owned = _OwnedSandbox(test)
            try:
                client.create(name=owned.name, workspace=WORKSPACE, spec=rejected)
            except grpc.RpcError as error:
                if error.code() != expected:
                    raise
                owned.cleanup.disarm()
            else:
                raise AssertionError("gateway accepted an unsupported create")

        explicit = pb.SandboxSpec()
        explicit.template.image = "seed:latest"
        for spec in (None, explicit):
            owned = _OwnedSandbox(test)
            name = owned.name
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
                        owned.space_id = status.agent_pod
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
            owned.cleanup.disarm()
            test.context.verify(
                all(
                    item.id != created.id
                    for page in client.list(workspace=WORKSPACE)
                    for item in page.items
                ),
                "deleted sandbox is still listed",
            )
