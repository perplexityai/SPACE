"""The OpenShell chart starts the pinned gateway against the SPACE driver.

`infra/space/openshell/chart` runs NVIDIA's unmodified gateway and the SPACE
external compute driver in one pod. The gateway neither starts nor supervises
an external driver, so the chart has to start the driver first, give both
containers the same socket, and name that socket in `gateway.toml`. The gateway
release must also be the one the driver's protocol bindings are generated
from.
"""

from __future__ import annotations

import re
import subprocess
import tomllib

import pytest
import yaml
from kind_chart_render import HELM_BIN, REPO_ROOT, render

CHART = REPO_ROOT / "infra/space/openshell/chart"
PROTOCOL_LIB = REPO_ROOT / "crates/l20_domain/openshell/protocol/src/lib.rs"
KIND_VALUES = ["-f", str(CHART / "values-kind.yaml")]
SECRET_VALUES = [
    "--set",
    "driver.spaceApiEndpoint=https://space-api.example.com",
    "--set",
    "gateway.tls.secretName=gateway-tls",
    "--set",
    "gateway.jwt.secretName=gateway-jwt",
]


def _by_kind(documents: list[dict], kind: str) -> dict:
    (document,) = [document for document in documents if document["kind"] == kind]
    return document


def _env(container: dict) -> dict[str, dict]:
    return {entry["name"]: entry for entry in container["env"]}


def _mount_volume(container: dict, mount_path: str) -> str:
    (name,) = [m["name"] for m in container["volumeMounts"] if m["mountPath"] == mount_path]
    return name


def test_gateway_pin_matches_the_protocol_bindings_release() -> None:
    match = re.search(
        r"OPENSHELL_RELEASE_VERSION: semver::Version = semver::Version::new\((\d+), (\d+), (\d+)\)",
        PROTOCOL_LIB.read_text(),
    )
    assert match, f"OPENSHELL_RELEASE_VERSION not found in {PROTOCOL_LIB}"
    bindings_version = ".".join(match.groups())

    image = yaml.safe_load((CHART / "values.yaml").read_text())["gateway"]["image"]
    chart = yaml.safe_load((CHART / "Chart.yaml").read_text())
    assert image["tag"] == bindings_version
    assert chart["appVersion"] == bindings_version
    assert re.fullmatch(r"sha256:[0-9a-f]{64}", image["digest"])

    pod = _by_kind(render(CHART, "openshell", *KIND_VALUES), "Deployment")["spec"]["template"]
    (gateway,) = pod["spec"]["containers"]
    assert gateway["image"] == f"{image['repository']}:{bindings_version}@{image['digest']}"


@pytest.mark.parametrize("values", [KIND_VALUES, SECRET_VALUES], ids=["kind", "secrets"])
def test_driver_starts_first_and_shares_its_socket_with_the_gateway(values: list[str]) -> None:
    documents = render(CHART, "openshell", *values)
    pod = _by_kind(documents, "Deployment")["spec"]["template"]["spec"]
    (gateway,) = pod["containers"]
    driver = pod["initContainers"][-1]

    # A sidecar: started before the gateway, which waits for its startup probe.
    assert driver["name"] == "space-openshell-driver"
    assert driver["restartPolicy"] == "Always"
    socket_path = _env(driver)["OPENSHELL_DRIVER_SOCKET_PATH"]["value"]
    assert driver["startupProbe"]["exec"]["command"] == ["test", "-S", socket_path]

    socket_dir = socket_path.rsplit("/", 1)[0]
    volume = _mount_volume(driver, socket_dir)
    assert _mount_volume(gateway, socket_dir) == volume
    assert {"name": volume, "emptyDir": {}} in pod["volumes"]

    # The gateway opens the driver's owner-only socket as the same account.
    assert pod["securityContext"]["runAsUser"] == 1000

    config = tomllib.loads(_by_kind(documents, "ConfigMap")["data"]["gateway.toml"])["openshell"]
    assert config["version"] == 2
    assert config["gateway"]["compute_driver"] == "space"
    assert config["drivers"] == {"space": {"socket_path": socket_path}}
    assert "--config" in gateway["args"]


def test_secrets_are_referenced_and_never_rendered() -> None:
    documents = render(
        CHART,
        "openshell",
        *SECRET_VALUES,
        "--set",
        "gateway.tls.clientCaSecretName=gateway-client-ca",
        "--set",
        "gateway.database.existingSecret.name=gateway-db",
    )
    assert not [document for document in documents if document["kind"] == "Secret"]
    pod = _by_kind(documents, "Deployment")["spec"]["template"]["spec"]
    (gateway,) = pod["containers"]
    assert _env(gateway)["OPENSHELL_DB_URL"] == {
        "name": "OPENSHELL_DB_URL",
        "valueFrom": {"secretKeyRef": {"name": "gateway-db", "key": "url"}},
    }
    secrets = {v["secret"]["secretName"] for v in pod["volumes"] if "secret" in v}
    assert secrets == {"gateway-tls", "gateway-client-ca", "gateway-jwt"}

    gateway_config = tomllib.loads(_by_kind(documents, "ConfigMap")["data"]["gateway.toml"])
    gateway_config = gateway_config["openshell"]["gateway"]
    assert gateway_config["auth"] == {"allow_unauthenticated_users": False}
    assert "disable_tls" not in gateway_config
    assert set(gateway_config["tls"]) == {"cert_path", "key_path", "client_ca_path"}
    assert gateway_config["gateway_jwt"]["signing_key_path"].startswith("/etc/openshell-jwt/")


@pytest.mark.parametrize(
    ("values", "names"),
    [
        ([], "driver.spaceApiEndpoint"),
        (["--set", "driver.spaceApiEndpoint=http://space-api:8080"], "gateway.tls.secretName"),
        (
            [*SECRET_VALUES, "--set", "gateway.jwt.secretName="],
            "gateway.jwt.secretName",
        ),
        ([*SECRET_VALUES, "--set", "gateway.image.digest="], "gateway.image.digest"),
        ([*KIND_VALUES, "--set", "gateway.computeDriverName=kubernetes"], "reserved"),
    ],
)
def test_render_refuses_values_that_cannot_start_the_pair(values: list[str], names: str) -> None:
    assert HELM_BIN is not None, "helm is required to render the OpenShell chart"
    result = subprocess.run(
        [HELM_BIN, "template", "openshell", str(CHART), *values],
        cwd=REPO_ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode != 0
    assert names in result.stderr
