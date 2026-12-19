from space_smoke.native_hardening import NativeHardeningFixture
from space_smoke.openshell_gateway import ENDPOINT, WORKSPACE, OwnedSandbox
from space_smoke.registry import scenario


@scenario(
    "native.openshell_isolation",
    api_surfaces=("native",),
    backends=("kind",),
    tier="manual",
    manual_reason="Requires the OpenShell SDK and a port-forward to the Kind gateway.",
)
def openshell_isolation(test: NativeHardeningFixture) -> None:
    """Two live sandboxes appear once across one-item pages. Deleting one preserves the other."""
    from openshell import SandboxClient

    with SandboxClient(ENDPOINT, timeout=60) as client:
        first = OwnedSandbox(test)
        second = OwnedSandbox(test)
        first_id = first.create(client)
        second_id = second.create(client)
        test.context.verify(
            first_id != second_id and first.space_id != second.space_id,
            "two names share a sandbox",
        )
        listed = [
            (item.name, item.id)
            for page in client.list(workspace=WORKSPACE, page_size=1)
            for item in page.items
            if item.name in (first.name, second.name)
        ]
        test.context.verify(
            sorted(listed)
            == sorted([(first.name, first_id), (second.name, second_id)]),
            "paged list lost, duplicated or swapped a binding",
        )
        first.delete(client)
        test.context.verify(
            client.get(second.name, workspace=WORKSPACE).id == second_id,
            "deleting one sandbox disturbed its neighbor",
        )
        assert second.space_id is not None
        native = test.wait_sandbox(second.space_id)
        test.context.verify(
            native["metadata"]["openshell.sandbox_id"] == second_id,
            "surviving native sandbox changed binding",
        )
        second.delete(client)
