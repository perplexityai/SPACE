import grpc

from space_smoke.native_hardening import NativeHardeningFixture
from space_smoke.openshell_gateway import ENDPOINT, WORKSPACE, OwnedSandbox
from space_smoke.registry import scenario


@scenario(
    "native.openshell_name_reuse",
    api_surfaces=("native",),
    backends=("kind",),
    tier="manual",
    manual_reason="Requires the OpenShell SDK and a port-forward to the Kind gateway.",
)
def openshell_name_reuse(test: NativeHardeningFixture) -> None:
    """A duplicate name cannot replace a live binding. After deletion the same name gets fresh IDs."""
    from openshell import SandboxClient

    with SandboxClient(ENDPOINT, timeout=60) as client:
        original = OwnedSandbox(test)
        first_id = original.create(client)
        try:
            client.create(name=original.name, workspace=WORKSPACE)
        except grpc.RpcError as error:
            if error.code() != grpc.StatusCode.ALREADY_EXISTS:
                raise
        else:
            raise AssertionError("gateway accepted a duplicate live name")
        test.context.verify(
            client.get(original.name, workspace=WORKSPACE).id == first_id,
            "duplicate create replaced the live sandbox",
        )
        original.delete(client)
        client.delete(original.name, workspace=WORKSPACE, allow_missing=True)
        replacement = OwnedSandbox(test, name=original.name)
        second_id = replacement.create(client)
        test.context.verify(
            second_id != first_id and replacement.space_id != original.space_id,
            "reusing the name resurrected a deleted binding",
        )
        replacement.delete(client)
