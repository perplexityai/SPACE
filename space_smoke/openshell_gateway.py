"""The stock OpenShell gateway and SPACE agree on the sandbox binding."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING
from uuid import uuid4

import grpc

from space_smoke.native_hardening import NativeHardeningFixture
from space_smoke.runtime import Compensation

if TYPE_CHECKING:
    from openshell import SandboxClient
    from openshell._proto import openshell_pb2 as pb

ENDPOINT = "127.0.0.1:18080"
WORKSPACE = "default"


@dataclass
class OwnedSandbox:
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

        # Leave room for the SDK's final GET and polling interval within
        # the scope's 60-second deadline, even if create never returned an ID.
        deadline = time.monotonic() + 54

        def remaining() -> float:
            budget = deadline - time.monotonic()
            if budget <= 0:
                raise TimeoutError(f"cleanup timed out for {self.name}")
            return budget

        with SandboxClient(ENDPOINT, timeout=5) as client:
            for attempt in range(3):
                try:
                    client.delete(
                        self.name,
                        workspace=WORKSPACE,
                        allow_missing=True,
                        timeout_seconds=min(10, remaining()),
                    )
                    client.wait_deleted(
                        self.name, workspace=WORKSPACE, timeout_seconds=remaining()
                    )
                    break
                except grpc.RpcError as error:
                    if attempt == 2 or error.code() not in (
                        grpc.StatusCode.UNAVAILABLE,
                        grpc.StatusCode.DEADLINE_EXCEEDED,
                    ):
                        raise
                    time.sleep(min(1, remaining()))
        if self.space_id:
            self.test.wait_sandbox(self.space_id, "deleted", timeout=remaining())

    def create(self, client: SandboxClient, spec: pb.SandboxSpec | None = None) -> str:
        # SandboxRef omits agent_pod; use the RPC bundled with the SDK.
        from openshell._proto import openshell_pb2 as pb
        from openshell._proto import openshell_pb2_grpc as rpc

        created = client.create(name=self.name, workspace=WORKSPACE, spec=spec)
        request = pb.GetSandboxRequest(name=self.name)
        request.workspace_scope.workspace = WORKSPACE
        with grpc.insecure_channel(ENDPOINT) as channel:
            gateway = rpc.OpenShellStub(channel)
            deadline = time.monotonic() + 60
            while True:
                sandbox = gateway.GetSandbox(request, timeout=10).sandbox
                self.test.context.verify(
                    sandbox.metadata.id == created.id, "gateway binding changed"
                )
                if sandbox.status.agent_pod:
                    self.space_id = sandbox.status.agent_pod
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError("gateway never reported a SPACE sandbox ID")
                time.sleep(0.5)
        native = self.test.wait_sandbox(self.space_id)
        self.test.context.verify(
            native["id"] == self.space_id
            and native["metadata"]
            == {
                "openshell.sandbox_id": created.id,
                "openshell.sandbox_name": self.name,
                "openshell.workspace": WORKSPACE,
                "openshell.template": "seed:latest",
            },
            "gateway and native binding disagree",
        )
        return created.id

    def require_missing(self, client: SandboxClient) -> None:
        try:
            client.get(self.name, workspace=WORKSPACE)
        except grpc.RpcError as error:
            if error.code() != grpc.StatusCode.NOT_FOUND:
                raise
        else:
            raise AssertionError("gateway still returns the sandbox")

    def delete(self, client: SandboxClient) -> None:
        assert self.space_id is not None
        client.delete(self.name, workspace=WORKSPACE)
        self.test.wait_sandbox(self.space_id, "deleted")
        # Native deletion can finish before the gateway retires its record.
        client.wait_deleted(self.name, workspace=WORKSPACE, timeout_seconds=30)
        self.cleanup.disarm()
