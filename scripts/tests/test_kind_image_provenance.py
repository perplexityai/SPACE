"""What the Kind image-provenance check refuses, against canned cluster output.

Never touches a cluster: `kubectl` and `crictl` answers are canned in the
shapes those tools print, and build records live in a temporary state dir.
"""

import copy
import hashlib
import importlib.util
import io
import json
import pathlib
import sys
import tarfile

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "infra/space/kind/scripts/image-provenance.py"
spec = importlib.util.spec_from_file_location("kind_image_provenance", SCRIPT)
provenance = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = provenance
spec.loader.exec_module(provenance)

CLUSTER = "space-local"
COMMIT = "c" * 40
LATEST = f"sha256:{1:064x}"
OLDER = f"sha256:{2:064x}"
API_REF = "docker.io/library/space-api:tilt-0000000000000001"


def api_pod(name: str, template: str, *, image_id: str | None, waiting: str | None = None) -> dict:
    """A space-api pod: started on `image_id`, or waiting for `waiting`."""
    status: dict = {"name": "api", "imageID": image_id or ""}
    if image_id:
        status["state"] = {"running": {}}
    elif waiting:
        status["state"] = {"waiting": {"reason": waiting}}
    else:
        status["state"] = {"waiting": {}}
    return {
        "metadata": {
            "name": f"space-api-{template}-{name}",
            "labels": {"pod-template-hash": template},
            "ownerReferences": [
                {"controller": True, "kind": "ReplicaSet", "name": f"space-api-{template}"}
            ],
        },
        "spec": {"nodeName": "space-local-worker3",
                 "containers": [{"name": "api", "image": API_REF}]},
        "status": {"phase": "Running" if image_id else "Pending",
                   "containerStatuses": [status]},
    }


@pytest.fixture
def cluster(tmp_path, monkeypatch):
    """Point the check at a canned cluster; returns the pod list to fill in."""
    monkeypatch.setattr(provenance, "PROVENANCE_DIR", tmp_path / "provenance")
    provenance.write_json(
        tmp_path / "provenance" / CLUSTER / "space-api.json",
        {"config_digest": LATEST, "identity": COMMIT},
    )
    monkeypatch.setattr(provenance, "local_image_names", lambda: ["space-api"])
    monkeypatch.setattr(provenance, "checkout_commit", lambda: COMMIT)
    monkeypatch.setattr(provenance, "worktree_status", lambda: "")
    pods: list[dict] = []

    def run(args, timeout=60):
        if args[0] == "kubectl":
            return json.dumps({"items": copy.deepcopy(pods)})
        if args[:4] == ["docker", "exec", "space-local-worker3", "crictl"]:
            return json.dumps({"info": {"imageSpec": {"config": {
                "Labels": {provenance.REVISION_LABEL: COMMIT}}}}})
        raise AssertionError(f"unexpected command {args}")

    monkeypatch.setattr(provenance, "run", run)
    return pods


def check(tmp_path) -> tuple[int, dict]:
    output = tmp_path / "provenance.json"
    code = provenance.check(provenance.argparse.Namespace(cluster=CLUSTER, output=str(output)))
    return code, json.loads(output.read_text())


def test_scaled_up_replica_of_a_proven_template_is_not_refused(cluster, tmp_path):
    # The autoscaler added a third replica the second before the check ran.
    cluster += [
        api_pod("a", "5d8f7c9b6a", image_id=LATEST),
        api_pod("b", "5d8f7c9b6a", image_id=LATEST),
        api_pod("c", "5d8f7c9b6a", image_id=None, waiting="ContainerCreating"),
    ]
    code, report = check(tmp_path)
    assert code == 0
    assert report["verdict"] == "latest"
    assert [c["verdict"] for c in report["containers"]] == ["latest", "latest", "starting"]


@pytest.mark.parametrize("waiting", ["ErrImagePull", "ImagePullBackOff", "CreateContainerConfigError"])
def test_replica_that_cannot_start_is_still_refused(cluster, tmp_path, waiting):
    cluster += [
        api_pod("a", "5d8f7c9b6a", image_id=LATEST),
        api_pod("c", "5d8f7c9b6a", image_id=None, waiting=waiting),
    ]
    code, report = check(tmp_path)
    assert code == 1
    assert report["containers"][1]["verdict"] == "not started"


def test_new_template_with_no_started_pod_is_still_refused(cluster, tmp_path):
    # A rollout's first pod has no started sibling on its template to vouch for it.
    cluster += [
        api_pod("a", "5d8f7c9b6a", image_id=LATEST),
        api_pod("n", "7b4c6d8e9f", image_id=None, waiting="ContainerCreating"),
    ]
    code, report = check(tmp_path)
    assert code == 1
    assert report["containers"][1]["verdict"] == "not started"


def test_creating_replica_beside_a_stale_sibling_is_still_refused(cluster, tmp_path):
    cluster += [
        api_pod("a", "5d8f7c9b6a", image_id=OLDER),
        api_pod("c", "5d8f7c9b6a", image_id=None, waiting="ContainerCreating"),
    ]
    code, report = check(tmp_path)
    assert code == 1
    assert [c["verdict"] for c in report["containers"]] == ["stale image", "not started"]


@pytest.mark.parametrize("identity", [COMMIT, "unknown", f"{COMMIT}-dirty-abcd"])
def test_build_descriptor_time_is_the_source_commit_time(tmp_path, monkeypatch, identity):
    monkeypatch.delenv("SPACE_BUILD_TIME", raising=False)
    monkeypatch.setattr(provenance, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(provenance, "run", lambda args: "1700000000\n")
    environments = []

    def build(command, *, env):
        environments.append(env)
        return provenance.argparse.Namespace(returncode=0)

    monkeypatch.setattr(provenance.subprocess, "run", build)
    for _ in range(2):
        provenance.docker_build(["docker", "build", "--build-arg", "SPACE_BUILD_TIME", "."], identity, False)
    expected = "2023-11-14T22:13:20Z" if identity == COMMIT else None
    assert [env.get("SPACE_BUILD_TIME") for env in environments] == [expected, expected]


def image_tarball(path: pathlib.Path, labels: dict[str, str]) -> str:
    """Write a `docker save` tarball holding only its config; returns the config digest."""
    config = json.dumps({"config": {"Labels": labels}}).encode()
    digest = hashlib.sha256(config).hexdigest()
    manifest = json.dumps([{"Config": f"blobs/sha256/{digest}", "RepoTags": [], "Layers": []}]).encode()
    with tarfile.open(path, "w") as archive:
        for name, data in (("manifest.json", manifest), (f"blobs/sha256/{digest}", config)):
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    return f"sha256:{digest}"


def import_tarball(tmp_path, labels: dict[str, str]) -> tuple[str, dict]:
    """Import a space-api tarball with `labels`; returns its digest and the build record."""
    digest = image_tarball(tmp_path / "space-api.tar", labels)
    manifest = tmp_path / "tarballs.json"
    manifest.write_text(json.dumps({"space-api": str(tmp_path / "space-api.tar")}))
    code = provenance.main(
        ["import-tarball", "--cluster", CLUSTER, "--image", "space-api", "--manifest", str(manifest)]
    )
    assert code == 0
    return digest, json.loads((tmp_path / "provenance" / CLUSTER / "space-api.json").read_text())


@pytest.fixture
def checkout(tmp_path, monkeypatch):
    """A clean checkout at COMMIT, with records in a temporary state dir."""
    monkeypatch.setattr(provenance, "PROVENANCE_DIR", tmp_path / "provenance")
    monkeypatch.setattr(provenance, "checkout_commit", lambda: COMMIT[:12])
    monkeypatch.setattr(provenance, "snapshot", lambda: f"{COMMIT}:clean:idle")


def test_unstamped_tarball_is_imported_and_then_checked_by_content(checkout, tmp_path, monkeypatch):
    # What a Bazel build without --stamp labels an image.
    unstamped = {provenance.REVISION_LABEL: "unknown"}
    digest, record = import_tarball(tmp_path, unstamped)
    assert (record["identity"], record["certified_clean"]) == ("unknown", False)
    assert record["config_digest"] == digest

    monkeypatch.setattr(provenance, "local_image_names", lambda: ["space-api"])
    monkeypatch.setattr(provenance, "worktree_status", lambda: "")
    pods = [api_pod("a", "5d8f7c9b6a", image_id=digest)]

    def run(args, timeout=60):
        if args[0] == "kubectl":
            return json.dumps({"items": pods})
        return json.dumps({"info": {"imageSpec": {"config": {"Labels": unstamped}}}})

    monkeypatch.setattr(provenance, "run", run)
    code, report = check(tmp_path)
    assert (code, [c["verdict"] for c in report["containers"]]) == (0, ["latest"])

    # The same record still refuses a container running other content.
    pods[:] = [api_pod("a", "5d8f7c9b6a", image_id=OLDER)]
    code, report = check(tmp_path)
    assert (code, [c["verdict"] for c in report["containers"]]) == (1, ["stale image"])


def test_stamped_tarball_of_this_commit_is_imported(checkout, tmp_path):
    _, record = import_tarball(tmp_path, {provenance.REVISION_LABEL: COMMIT})
    assert (record["identity"], record["certified_clean"]) == (COMMIT, True)


@pytest.mark.parametrize(
    "labels, refusal",
    [
        ({}, "missing a stamped"),
        ({provenance.REVISION_LABEL: ""}, "missing a stamped"),
        ({provenance.REVISION_LABEL: "d" * 40}, "does not match checkout HEAD"),
    ],
)
def test_tarball_with_no_label_or_another_commit_is_refused(checkout, tmp_path, labels, refusal):
    with pytest.raises(SystemExit, match=refusal):
        import_tarball(tmp_path, labels)


def test_unstamped_image_from_the_docker_daemon_is_still_refused(checkout, monkeypatch):
    # A `:local` daemon tag can outlive the build that made it, so only its
    # commit label shows it is this checkout's.
    def run(args, timeout=60):
        assert args[:3] == ["docker", "image", "inspect"]
        return json.dumps([{"Id": LATEST, "Config": {"Labels": {provenance.REVISION_LABEL: "unknown"}}}])

    monkeypatch.setattr(provenance, "run", run)
    with pytest.raises(SystemExit, match="missing a stamped"):
        provenance.main(
            ["import", "--cluster", CLUSTER, "--image", "space-api",
             "--source", "space-api:local", "--target", "space-api:tilt-1"]
        )
