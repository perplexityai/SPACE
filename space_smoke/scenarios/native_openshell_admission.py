from urllib.parse import quote

import grpc

from space_smoke.native_hardening import NativeHardeningFixture
from space_smoke.openshell_gateway import ENDPOINT, WORKSPACE, OwnedSandbox
from space_smoke.registry import scenario


@scenario(
    "native.openshell_admission",
    api_surfaces=("native",),
    backends=("kind",),
    tier="manual",
    manual_reason="Requires the OpenShell SDK and a port-forward to the Kind gateway.",
)
def openshell_admission(test: NativeHardeningFixture) -> None:
    """Rejected templates and driver configuration leave no gateway or native binding."""
    from openshell import SandboxClient
    from openshell._proto import openshell_pb2 as pb

    with SandboxClient(ENDPOINT, timeout=60) as client:
        names: set[str] = set()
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
            owned = OwnedSandbox(test)
            try:
                client.create(name=owned.name, workspace=WORKSPACE, spec=rejected)
            except grpc.RpcError as error:
                if error.code() != expected:
                    raise
                owned.require_missing(client)
                names.add(owned.name)
            else:
                raise AssertionError("gateway accepted an unsupported create")

        test.context.verify(
            not any(
                item.name in names
                for page in client.list(workspace=WORKSPACE)
                for item in page.items
            ),
            "rejected create appeared in gateway inventory",
        )
        path = "/v1/sandboxes?limit=100"
        for _ in range(20):
            data = test.request("GET", path).require(200)
            rows = data["data"]
            assert isinstance(rows, list)
            for row in rows:
                test.context.verify(
                    (row.get("metadata") or {}).get("openshell.sandbox_name")
                    not in names,
                    "rejected create appeared in native inventory",
                )
            cursor = data.get("next_cursor")
            if not cursor:
                return
            path = f"/v1/sandboxes?limit=100&cursor={quote(str(cursor), safe='')}"
        raise AssertionError("native inventory exceeded 20 pages")
