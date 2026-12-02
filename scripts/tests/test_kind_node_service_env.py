"""Single-service settings reach only the Kind pods whose code reads them.

Each Kind node service runs in its own pod, so a setting belongs to a service
exactly when that service's chart renders it. These checks render every node
service, per role, and the credential authority: authority database and AWS
settings reach the authority alone, and the static
object-store credentials no node service (volume-manager and build-manager,
the services that transfer objects, exchange their credentials by default).
The volume-manager budget check covers numeric formatting: zero stays zero
and YAML numbers must not become exponent notation. Node-manager's
network-slot count is unset by default, so the binary's default is the only
one, and renders exactly as set. The sandbox network namespace directory
reaches node-manager, build-manager and the debug shell only when set.
"""

import subprocess
import tempfile
from pathlib import Path

import pytest
from kind_chart_render import KIND_DIR, render

NODE_RELEASES = [
    line.split()
    for line in subprocess.run(
        ["bash", str(KIND_DIR / "lib/node-services.sh"), "releases"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    if line.strip()
]

AUTHORITY_CHART = KIND_DIR / "charts/space-credmgr-authority-local"

CREDENTIAL_AUTHORITY_ONLY = {
    "DATABASE_URL",
    "SPACE_DB_CREDS_PASSWORD",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "SPACE_CREDMGR_SECRETS_MANAGER_ROLE_ARN",
}
OBJECT_STORE_STATIC = {
    "SPACE_OBJECT_STORE_STATIC_ACCESS_KEY_ID",
    "SPACE_OBJECT_STORE_STATIC_SECRET_ACCESS_KEY",
}
STREAM_BUDGET = "SPACE_VOLUME_STREAM_PUSH_BUFFER_BUDGET_BYTES"
VOLUME_MANAGER_CHART = KIND_DIR / "charts/space-volume-manager-local"
MAX_SLOTS = "SPACE_NODEMGR_NETWORK_POOL_MAX_SLOTS"
NODE_MANAGER_CHART = KIND_DIR / "charts/space-node-manager-local"


def _rendered_env(manifests: list[dict]) -> set[str]:
    names = set()
    for document in manifests:
        spec = document.get("spec", {}).get("template", {}).get("spec", {})
        for container in spec.get("containers", []) + spec.get("initContainers", []):
            names.update(entry["name"] for entry in container.get("env", []))
    return names


def _node_service_env(release: str, role: str, service: str) -> set[str]:
    chart = KIND_DIR / f"charts/space-{service}-local"
    extra = ["--set", f"node.role={role}"]
    if (chart / "values-kind.yaml").exists():
        extra += ["-f", str(chart / "values-kind.yaml")]
    if role == "builder" and (chart / "values-builder.yaml").exists():
        extra += ["-f", str(chart / "values-builder.yaml")]
    return _rendered_env(render(chart, release, *extra))


@pytest.mark.parametrize(("release", "role", "service"), NODE_RELEASES)
def test_node_services_receive_no_credential_authority_settings(release, role, service):
    leaked = _node_service_env(release, role, service) & CREDENTIAL_AUTHORITY_ONLY
    assert not leaked, f"{release} {service} renders {sorted(leaked)}"


@pytest.mark.parametrize(("release", "role", "service"), NODE_RELEASES)
def test_no_node_service_receives_static_object_store_credentials_by_default(release, role, service):
    present = _node_service_env(release, role, service) & OBJECT_STORE_STATIC
    assert not present, f"{release} {service} renders {sorted(present)}"


def _volume_manager_budget(*extra: str) -> str | None:
    for document in render(VOLUME_MANAGER_CHART, "space", *extra):
        for container in document.get("spec", {}).get("template", {}).get("spec", {}).get("containers", []):
            for entry in container.get("env", []):
                if entry["name"] == STREAM_BUDGET:
                    return entry["value"]
    return None


@pytest.mark.parametrize(
    ("value", "expected"),
    [("0", "0"), ("134217728", "134217728")],
)
def test_volume_manager_renders_a_set_stream_upload_budget_exactly(value, expected):
    # A numeric 0 must still select file uploads, and a number from a values
    # file (parsed as a float) must not render in exponent form.
    assert _volume_manager_budget("--set-string", f"streamPushBufferBudgetBytes={value}") == expected
    assert _volume_manager_budget("--set", f"streamPushBufferBudgetBytes={value}") == expected
    with tempfile.TemporaryDirectory() as directory:
        values = Path(directory) / "values.yaml"
        values.write_text(f"streamPushBufferBudgetBytes: {value}\n")
        assert _volume_manager_budget("-f", str(values)) == expected


def test_the_authority_reads_the_secrets_manager_role_from_the_optional_aws_secret():
    # Only with static storage credentials: exchanged ones take the authority's
    # one default credential chain and STS endpoint for the vend role.
    manifests = render(AUTHORITY_CHART, "space", "--set", "storageCredentials=static")
    deployment = next(
        document for document in manifests
        if document.get("kind") == "Deployment" and document["metadata"]["name"] == "space-credmgr-authority"
    )
    env = {entry["name"]: entry for entry in deployment["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert CREDENTIAL_AUTHORITY_ONLY <= set(env)
    role = env["SPACE_CREDMGR_SECRETS_MANAGER_ROLE_ARN"]["valueFrom"]["secretKeyRef"]
    assert role == {
        "name": "space-aws-creds",
        "key": "SPACE_CREDMGR_SECRETS_MANAGER_ROLE_ARN",
        "optional": True,
    }
    assert not _rendered_env(manifests) & OBJECT_STORE_STATIC


def _node_manager_max_slots(*extra: str) -> str | None:
    for document in render(NODE_MANAGER_CHART, "space", *extra):
        for container in document.get("spec", {}).get("template", {}).get("spec", {}).get("containers", []):
            for entry in container.get("env", []):
                if entry["name"] == MAX_SLOTS:
                    return entry["value"]
    return None


def test_node_manager_leaves_an_empty_network_slot_count_unset():
    assert _node_manager_max_slots() is None
    assert _node_manager_max_slots("--set", "networkPoolMaxSlots=") is None


@pytest.mark.parametrize("value", ["2", "1000000"])
def test_node_manager_renders_a_set_network_slot_count_exactly(value):
    # A number from a values file is parsed as a float and must not render in
    # exponent form.
    assert _node_manager_max_slots("--set-string", f"networkPoolMaxSlots={value}") == value
    assert _node_manager_max_slots("--set", f"networkPoolMaxSlots={value}") == value
    with tempfile.TemporaryDirectory() as directory:
        values = Path(directory) / "values.yaml"
        values.write_text(f"networkPoolMaxSlots: {value}\n")
        assert _node_manager_max_slots("-f", str(values)) == value


SANDBOX_NETNS_DIR = "SPACE_NODEMGR_SANDBOX_NETNS_DIR"


def _sandbox_netns(chart: str, *extra: str) -> list[tuple]:
    """Per container naming the directory: its setting, mount propagation and hostPath."""
    found = []
    for document in render(KIND_DIR / f"charts/{chart}", "space", *extra):
        spec = document.get("spec", {}).get("template", {}).get("spec", {})
        volumes = {volume["name"]: volume for volume in spec.get("volumes", [])}
        for container in spec.get("containers", []):
            env = {entry["name"]: entry.get("value") for entry in container.get("env", [])}
            mounts = [m for m in container.get("volumeMounts", []) if m["name"] == "sandbox-netns"]
            if SANDBOX_NETNS_DIR not in env and not mounts:
                continue
            host = volumes.get("sandbox-netns", {}).get("hostPath", {})
            for mount in mounts:
                assert (mount["mountPath"], host.get("type")) == (host.get("path"), "DirectoryOrCreate")
            propagation = [mount["mountPropagation"] for mount in mounts]
            found.append((env.get(SANDBOX_NETNS_DIR), propagation, host.get("path")))
    return found


@pytest.mark.parametrize(
    ("chart", "extra", "propagation"),
    [
        ("space-node-manager-local", [], "Bidirectional"),
        ("space-build-manager-local", ["--set", "node.role=builder"], "HostToContainer"),
        ("space-node-debug", [], "HostToContainer"),
    ],
)
def test_the_sandbox_netns_dir_renders_only_when_set(chart, extra, propagation):
    # Unset keeps every pod on /var/run/netns alone; set, node-manager's binds
    # must reach the node and the others must see them.
    assert _sandbox_netns(chart, *extra) == []
    rendered = _sandbox_netns(chart, *extra, "--set", "sandboxNetnsDir=/run/space-netns")
    assert rendered == [("/run/space-netns", [propagation], "/run/space-netns")]
    with pytest.raises(subprocess.CalledProcessError):
        render(KIND_DIR / f"charts/{chart}", "space", *extra, "--set", "sandboxNetnsDir=run/space-netns")
