"""Unit tests for the Bazel-native OCI layout verifier."""

from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile
from typing import Any

import pytest

from bazel.verify_oci_image import verify_oci_image, zstd_binary


def _write_blob(image_dir: Path, payload: bytes) -> tuple[str, int]:
    digest = hashlib.sha256(payload).hexdigest()
    blob_dir = image_dir / "blobs" / "sha256"
    blob_dir.mkdir(parents=True, exist_ok=True)
    (blob_dir / digest).write_bytes(payload)
    return f"sha256:{digest}", len(payload)


def _make_layer(
    entries: list[dict[str, Any]], *, gzip_compress: bool = False
) -> bytes:
    buf = io.BytesIO()
    mode = "w:gz" if gzip_compress else "w:"
    with tarfile.open(fileobj=buf, mode=mode) as tf:
        for item in entries:
            ti = tarfile.TarInfo(name=item["name"])
            kind = item.get("kind", "file")
            ti.mode = item.get("mode", 0o755 if kind == "dir" else 0o644)
            ti.uid = item.get("uid", 0)
            ti.gid = item.get("gid", 0)
            if kind == "dir":
                ti.type = tarfile.DIRTYPE
                tf.addfile(ti)
            elif kind == "symlink":
                ti.type = tarfile.SYMTYPE
                ti.linkname = item["linkname"]
                tf.addfile(ti)
            elif kind == "hardlink":
                ti.type = tarfile.LNKTYPE
                ti.linkname = item["linkname"]
                tf.addfile(ti)
            else:
                data = item.get("data", b"")
                if isinstance(data, str):
                    data = data.encode("utf-8")
                ti.type = tarfile.REGTYPE
                ti.size = len(data)
                tf.addfile(ti, io.BytesIO(data))
    return buf.getvalue()


def _make_oci_image(
    image_dir: Path,
    *,
    config_obj: dict[str, Any],
    layers: list[bytes],
    os_name: str = "linux",
    arch: str = "amd64",
) -> Path:
    image_dir.mkdir(parents=True, exist_ok=True)
    (image_dir / "oci-layout").write_text('{"imageLayoutVersion":"1.0.0"}\n', encoding="utf-8")

    layer_descriptors = []
    for raw_layer in layers:
        digest, size = _write_blob(image_dir, raw_layer)
        layer_descriptors.append(
            {
                "mediaType": "application/vnd.oci.image.layer.v1.tar",
                "digest": digest,
                "size": size,
            }
        )

    full_config = {
        "os": os_name,
        "architecture": arch,
        "config": config_obj,
    }
    cfg_digest, cfg_size = _write_blob(
        image_dir, json.dumps(full_config).encode("utf-8")
    )
    manifest = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": cfg_digest,
            "size": cfg_size,
        },
        "layers": layer_descriptors,
    }
    man_digest, man_size = _write_blob(
        image_dir, json.dumps(manifest).encode("utf-8")
    )
    index = {
        "schemaVersion": 2,
        "manifests": [
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": man_digest,
                "size": man_size,
                "platform": {"os": os_name, "architecture": arch},
            }
        ],
    }
    (image_dir / "index.json").write_text(json.dumps(index), encoding="utf-8")
    return image_dir


def test_metadata_verification(tmp_path: Path) -> None:
    image = _make_oci_image(
        tmp_path / "img",
        config_obj={
            "WorkingDir": "/space",
            "User": "952:952",
            "Entrypoint": ["/opt/space/bin/app"],
            "Cmd": ["--serve"],
            "ExposedPorts": {"8080/tcp": {}, "8443/udp": {}},
            "Volumes": {"/var/lib/space": {}},
            "Env": ["PATH=/space/bin:/usr/bin", "MODE=prod"],
            "Labels": {
                "org.opencontainers.image.title": "space-api",
                "org.opencontainers.image.revision": "deadbeef",
            },
        },
        layers=[],
    )
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        """
schemaVersion: "2.0.0"
metadataTest:
  workdir: "/space"
  user: "952:952"
  entrypoint: ["/opt/space/bin/app"]
  cmd: ["--serve"]
  exposedPorts: ["8080", "8443/udp"]
  unexposedPorts: ["9090"]
  volumes: ["/var/lib/space"]
  envVars:
    - key: "PATH"
      value: "^/space/bin:"
      isRegex: true
    - key: "MODE"
      value: "prod"
  labels:
    - key: "org.opencontainers.image.title"
      value: "space-api"
    - key: "org.opencontainers.image.revision"
      value: "^[0-9a-f]+$"
      isRegex: true
""",
        encoding="utf-8",
    )

    assert verify_oci_image(image, [spec], platform="linux/amd64") == []

    bad_spec = tmp_path / "bad.yaml"
    bad_spec.write_text(
        """
schemaVersion: "2.0.0"
metadataTest:
  workdir: "/wrong"
  exposedPorts: ["9999"]
  labels:
    - key: "org.opencontainers.image.title"
      value: "other"
""",
        encoding="utf-8",
    )
    errors = verify_oci_image(image, [bad_spec], platform="linux/arm64")
    assert len(errors) == 4
    assert any("platform:" in e for e in errors)
    assert any("metadataTest.workdir" in e for e in errors)
    assert any("metadataTest.exposedPorts" in e for e in errors)
    assert any("metadataTest.labels" in e for e in errors)


def test_whiteouts_and_layer_override_order(tmp_path: Path) -> None:
    layer0 = _make_layer(
        [
            {"name": "etc/app/old.txt", "data": "v1", "mode": 0o644},
            {"name": "etc/app/keep.txt", "data": "keep", "mode": 0o644},
            {"name": "etc/obsolete/a.txt", "data": "a"},
            {"name": "etc/obsolete/sub/b.txt", "data": "b"},
            {"name": "var/cache/stale1", "data": "1"},
            {"name": "var/cache/nested/stale2", "data": "2"},
        ],
        gzip_compress=True,
    )
    layer1 = _make_layer(
        [
            # Override old.txt with new content and mode.
            {"name": "etc/app/old.txt", "data": "v2-updated", "mode": 0o755},
            # Explicit whiteout for entire directory subtree.
            {"name": "etc/.wh.obsolete", "data": ""},
            # Entry added BEFORE opaque marker in the same layer must survive.
            {"name": "var/cache/fresh", "data": "fresh-ok"},
            {"name": "var/cache/.wh..wh..opq", "data": ""},
        ],
        gzip_compress=False,
    )
    image = _make_oci_image(tmp_path / "img", config_obj={}, layers=[layer0, layer1])
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        """
schemaVersion: "2.0.0"
fileExistenceTests:
  - name: "overridden file has new perms"
    path: "/etc/app/old.txt"
    shouldExist: true
    permissions: "-rwxr-xr-x"
  - name: "untouched file remains"
    path: "/etc/app/keep.txt"
    shouldExist: true
  - name: "explicit whiteout removed dir"
    path: "/etc/obsolete"
    shouldExist: false
  - name: "explicit whiteout removed nested file"
    path: "/etc/obsolete/sub/b.txt"
    shouldExist: false
  - name: "opaque whiteout removed stale file"
    path: "/var/cache/stale1"
    shouldExist: false
  - name: "opaque whiteout removed nested stale file"
    path: "/var/cache/nested/stale2"
    shouldExist: false
  - name: "opaque whiteout kept dir"
    path: "/var/cache"
    shouldExist: true
  - name: "opaque whiteout preserved same-layer addition"
    path: "/var/cache/fresh"
    shouldExist: true
fileContentTests:
  - name: "overridden content wins"
    path: "/etc/app/old.txt"
    expectedContents:
      - "^v2-updated$"
    excludedContents:
      - "v1"
  - name: "gzipped base layer content readable"
    path: "/etc/app/keep.txt"
    expectedContents:
      - "^keep$"
""",
        encoding="utf-8",
    )
    assert verify_oci_image(image, [spec]) == []


def test_symlinks_hardlinks_and_file_contents(tmp_path: Path) -> None:
    layer = _make_layer(
        [
            {"name": "usr/bin/tool", "data": "#!/usr/bin/env bash\necho hi\n", "mode": 0o755, "uid": 1000, "gid": 1000},
            {"name": "bin", "kind": "symlink", "linkname": "usr/bin"},
            {"name": "usr/local/aws-cli/v2/2.27.41/dist/aws", "data": "ELF", "mode": 0o755},
            {"name": "usr/local/aws-cli/v2/current", "kind": "symlink", "linkname": "2.27.41"},
            {"name": "usr/local/aws-cli/v2/2.27.41/bin/aws", "kind": "symlink", "linkname": "../dist/aws"},
            {"name": "usr/local/bin/aws", "kind": "symlink", "linkname": "/usr/local/aws-cli/v2/current/bin/aws"},
            {"name": "usr/bin/tool-hardlink", "kind": "hardlink", "linkname": "usr/bin/tool"},
            {"name": "usr/bin/dangling", "kind": "symlink", "linkname": "/does/not/exist"},
            {"name": "usr/bin/loop-a", "kind": "symlink", "linkname": "loop-b"},
            {"name": "usr/bin/loop-b", "kind": "symlink", "linkname": "loop-a"},
        ]
    )
    image = _make_oci_image(tmp_path / "img", config_obj={}, layers=[layer])
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        """
schemaVersion: "2.0.0"
fileExistenceTests:
  - name: "usrmerge intermediate symlink"
    path: "/bin/tool"
    shouldExist: true
    permissions: "-rwxr-xr-x"
    uid: 1000
    gid: 1000
    isExecutableBy: "owner"
  - name: "chained aws symlink"
    path: "/usr/local/bin/aws"
    shouldExist: true
    permissions: "-rwxr-xr-x"
  - name: "hardlink inherits target"
    path: "/usr/bin/tool-hardlink"
    shouldExist: true
    permissions: "-rwxr-xr-x"
  - name: "dangling symlink fails existence"
    path: "/usr/bin/dangling"
    shouldExist: false
  - name: "symlink loop does not hang"
    path: "/usr/bin/loop-a"
    shouldExist: false
fileContentTests:
  - name: "content read through symlink"
    path: "/bin/tool"
    expectedContents:
      - "^#!/usr/bin/env bash"
    excludedContents:
      - "#!/usr/bin/env python"
  - name: "content read through hardlink"
    path: "/usr/bin/tool-hardlink"
    expectedContents:
      - "echo hi"
""",
        encoding="utf-8",
    )
    assert verify_oci_image(image, [spec]) == []


def test_multi_config_and_unsupported_section(tmp_path: Path) -> None:
    layer = _make_layer([{"name": "etc/a", "data": "a"}, {"name": "etc/b", "data": "b"}])
    image = _make_oci_image(tmp_path / "img", config_obj={}, layers=[layer])

    spec1 = tmp_path / "spec1.yaml"
    spec1.write_text(
        'schemaVersion: "2.0.0"\nfileExistenceTests:\n  - path: "/etc/a"\n    shouldExist: true\n',
        encoding="utf-8",
    )
    spec2 = tmp_path / "spec2.yaml"
    spec2.write_text(
        'schemaVersion: "2.0.0"\nfileExistenceTests:\n  - path: "/etc/b"\n    shouldExist: true\n',
        encoding="utf-8",
    )
    assert verify_oci_image(image, [spec1, spec2]) == []

    cmd_spec = tmp_path / "cmd.yaml"
    cmd_spec.write_text(
        'schemaVersion: "2.0.0"\ncommandTests:\n  - name: "echo"\n    command: "echo"\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="unsupported spec section"):
        verify_oci_image(image, [cmd_spec])


def test_deferred_and_missing_hardlinks(tmp_path: Path) -> None:
    forward_layer = _make_layer(
        [
            {"name": "usr/bin/alias", "kind": "hardlink", "linkname": "usr/bin/real"},
            {"name": "usr/bin/real", "data": "real-binary", "mode": 0o755},
        ]
    )
    image = _make_oci_image(tmp_path / "forward", config_obj={}, layers=[forward_layer])
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        """
schemaVersion: "2.0.0"
fileExistenceTests:
  - name: "forward hardlink exists with target perms"
    path: "/usr/bin/alias"
    shouldExist: true
    permissions: "-rwxr-xr-x"
fileContentTests:
  - name: "forward hardlink reads target bytes"
    path: "/usr/bin/alias"
    expectedContents:
      - "^real-binary$"
""",
        encoding="utf-8",
    )
    assert verify_oci_image(image, [spec]) == []

    missing_layer = _make_layer(
        [
            {"name": "usr/bin/broken", "kind": "hardlink", "linkname": "usr/bin/nope"},
        ]
    )
    broken_image = _make_oci_image(
        tmp_path / "broken", config_obj={}, layers=[missing_layer]
    )
    with pytest.raises(ValueError, match="unresolved hardlink target"):
        verify_oci_image(broken_image, [spec])


def test_hardlink_replaces_directory(tmp_path: Path) -> None:
    layer0 = _make_layer(
        [
            {"name": "opt/app/old_dir/child.txt", "data": "child-data", "mode": 0o755},
            {"name": "opt/app/old_dir/other.txt", "data": "other-data", "mode": 0o644},
        ]
    )
    layer1 = _make_layer(
        [
            {
                "name": "opt/app/old_dir",
                "kind": "hardlink",
                "linkname": "opt/app/old_dir/child.txt",
            },
        ]
    )
    image = _make_oci_image(tmp_path / "img", config_obj={}, layers=[layer0, layer1])
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        """
schemaVersion: "2.0.0"
fileExistenceTests:
  - name: "replaced path is now regular file with target perms"
    path: "/opt/app/old_dir"
    shouldExist: true
    permissions: "-rwxr-xr-x"
  - name: "old child removed"
    path: "/opt/app/old_dir/child.txt"
    shouldExist: false
  - name: "old sibling removed"
    path: "/opt/app/old_dir/other.txt"
    shouldExist: false
fileContentTests:
  - name: "hardlink preserved target content from replaced subtree"
    path: "/opt/app/old_dir"
    expectedContents:
      - "^child-data$"
""",
        encoding="utf-8",
    )
    assert verify_oci_image(image, [spec]) == []


def test_metadata_unknown_key_and_negative_assertions(tmp_path: Path) -> None:
    image = _make_oci_image(
        tmp_path / "img",
        config_obj={
            "Volumes": {"/var/lib/space": {}},
            "Env": ["MODE=prod"],
        },
        layers=[],
    )

    ok_spec = tmp_path / "ok.yaml"
    ok_spec.write_text(
        """
schemaVersion: "2.0.0"
metadataTest:
  unmountedVolumes: ["/tmp/unused"]
  unboundEnvVars:
    - key: "DEBUG"
""",
        encoding="utf-8",
    )
    assert verify_oci_image(image, [ok_spec]) == []

    fail_spec = tmp_path / "fail.yaml"
    fail_spec.write_text(
        """
schemaVersion: "2.0.0"
metadataTest:
  unmountedVolumes: ["/var/lib/space"]
  unboundEnvVars:
    - key: "MODE"
""",
        encoding="utf-8",
    )
    errors = verify_oci_image(image, [fail_spec])
    assert len(errors) == 2
    assert any("metadataTest.unmountedVolumes" in e for e in errors)
    assert any("metadataTest.unboundEnvVars" in e for e in errors)

    unknown_spec = tmp_path / "unknown.yaml"
    unknown_spec.write_text(
        """
schemaVersion: "2.0.0"
metadataTest:
  unsupportedField: true
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="metadataTest: unsupported key"):
        verify_oci_image(image, [unknown_spec])


def test_upper_layer_under_symlinked_parent(tmp_path: Path) -> None:
    layer0 = _make_layer(
        [
            {"name": "usr/bin/tool", "data": "v1-old", "mode": 0o755},
            {"name": "usr/bin/obsolete", "data": "bye", "mode": 0o755},
            {"name": "bin", "kind": "symlink", "linkname": "usr/bin", "mode": 0o777},
            {"name": "run/stale.pid", "data": "123", "mode": 0o644},
            {"name": "var/run", "kind": "symlink", "linkname": "/run"},
        ]
    )
    layer1 = _make_layer(
        [
            # Writing through `/bin` without a `bin/` directory header must update
            # `/usr/bin/tool` rather than landing beside `/bin`.
            {"name": "bin/tool", "data": "v2-new", "mode": 0o755},
            # Hardlink whose source and destination both traverse `/bin`.
            {"name": "bin/tool-link", "kind": "hardlink", "linkname": "bin/tool"},
            # Explicit whiteout through `/bin` must remove `/usr/bin/obsolete`.
            {"name": "bin/.wh.obsolete", "data": ""},
            # Opaque whiteout through `/var/run` must clear `/run`.
            {"name": "var/run/.wh..wh..opq", "data": ""},
            {"name": "var/run/fresh.pid", "data": "456", "mode": 0o644},
        ]
    )
    image = _make_oci_image(tmp_path / "img", config_obj={}, layers=[layer0, layer1])
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        """
schemaVersion: "2.0.0"
fileExistenceTests:
  - name: "usrmerge symlink preserved"
    path: "/bin"
    shouldExist: true
    permissions: "Lrwxrwxrwx"
  - name: "canonical path updated"
    path: "/usr/bin/tool"
    shouldExist: true
  - name: "symlinked path sees updated file"
    path: "/bin/tool"
    shouldExist: true
  - name: "hardlink landed in canonical dir"
    path: "/usr/bin/tool-link"
    shouldExist: true
  - name: "whiteout through symlink removed canonical file"
    path: "/usr/bin/obsolete"
    shouldExist: false
  - name: "opaque whiteout through symlink removed stale target"
    path: "/run/stale.pid"
    shouldExist: false
  - name: "new file through symlink landed in canonical target"
    path: "/run/fresh.pid"
    shouldExist: true
fileContentTests:
  - name: "canonical tool has v2 content"
    path: "/usr/bin/tool"
    expectedContents:
      - "^v2-new$"
    excludedContents:
      - "v1-old"
  - name: "hardlink has v2 content"
    path: "/usr/bin/tool-link"
    expectedContents:
      - "^v2-new$"
  - name: "fresh pid readable at canonical path"
    path: "/run/fresh.pid"
    expectedContents:
      - "^456$"
""",
        encoding="utf-8",
    )
    assert verify_oci_image(image, [spec]) == []


def test_directory_header_replaces_symlink(tmp_path: Path) -> None:
    layer0 = _make_layer(
        [
            {"name": "usr/bin/tool", "data": "v1", "mode": 0o755},
            {"name": "bin", "kind": "symlink", "linkname": "usr/bin", "mode": 0o777},
        ]
    )
    layer1 = _make_layer(
        [
            {"name": "bin", "kind": "dir", "mode": 0o755},
            {"name": "bin/tool", "data": "v2", "mode": 0o755},
        ]
    )
    image = _make_oci_image(tmp_path / "img", config_obj={}, layers=[layer0, layer1])
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        """
schemaVersion: "2.0.0"
fileExistenceTests:
  - name: "bin replaced with real directory"
    path: "/bin"
    shouldExist: true
    permissions: "drwxr-xr-x"
  - name: "new tool exists in real /bin directory"
    path: "/bin/tool"
    shouldExist: true
  - name: "lower-layer canonical tool still exists"
    path: "/usr/bin/tool"
    shouldExist: true
fileContentTests:
  - name: "/bin/tool has v2 content"
    path: "/bin/tool"
    expectedContents:
      - "^v2$"
    excludedContents:
      - "^v1$"
  - name: "/usr/bin/tool retains v1 content"
    path: "/usr/bin/tool"
    expectedContents:
      - "^v1$"
    excludedContents:
      - "^v2$"
""",
        encoding="utf-8",
    )
    assert verify_oci_image(image, [spec]) == []


@pytest.mark.parametrize(
    "bad_digest",
    [
        "sha256:../../etc/passwd",
        "../foo:deadbeef",
        "sha256:../secret",
        "sha256:abc/def",
        "..:deadbeef",
        "no-colon-digest",
        "sha256:not-hex!",
        "SHA256:deadbeef",
    ],
)
def test_rejects_invalid_or_traversal_digest(tmp_path: Path, bad_digest: str) -> None:
    image = tmp_path / "img"
    image.mkdir(parents=True, exist_ok=True)
    (image / "oci-layout").write_text('{"imageLayoutVersion":"1.0.0"}\n', encoding="utf-8")
    (image / "blobs" / "sha256").mkdir(parents=True, exist_ok=True)
    (image / "index.json").write_text(
        json.dumps(
            {
                "schemaVersion": 2,
                "manifests": [
                    {
                        "mediaType": "application/vnd.oci.image.manifest.v1+json",
                        "digest": bad_digest,
                        "size": 1,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    spec = tmp_path / "spec.yaml"
    spec.write_text('schemaVersion: "2.0.0"\n', encoding="utf-8")
    with pytest.raises(ValueError, match="invalid OCI digest"):
        verify_oci_image(image, [spec])


def test_symlinked_blob_in_runfiles_still_loads(tmp_path: Path) -> None:
    layer = _make_layer([{"name": "etc/hello.txt", "data": "hello\n"}])
    external_blobs = tmp_path / "external_blobs"
    external_blobs.mkdir()
    image = _make_oci_image(tmp_path / "img", config_obj={}, layers=[layer])

    # Simulate Bazel runfiles where blobs inside `blobs/sha256/` are symlinks
    # to files stored outside `image/blobs`.
    for blob in (image / "blobs" / "sha256").iterdir():
        target = external_blobs / blob.name
        target.write_bytes(blob.read_bytes())
        blob.unlink()
        blob.symlink_to(target)

    spec = tmp_path / "spec.yaml"
    spec.write_text(
        """
schemaVersion: "2.0.0"
fileContentTests:
  - name: "symlinked blob readable"
    path: "/etc/hello.txt"
    expectedContents:
      - "^hello$"
""",
        encoding="utf-8",
    )
    assert verify_oci_image(image, [spec]) == []


def test_zstd_layer(tmp_path: Path) -> None:
    layer = _make_layer(
        [
            {"name": "usr/bin/tool", "data": "zstd-tool", "mode": 0o755},
            {"name": "usr/bin/alias", "kind": "hardlink", "linkname": "usr/bin/tool"},
        ]
    )
    compressed = subprocess.run(
        [zstd_binary(), "-qc"], input=layer, stdout=subprocess.PIPE, check=True
    ).stdout
    upper = _make_layer([{"name": "etc/upper", "data": "upper"}])
    image = _make_oci_image(tmp_path / "img", config_obj={}, layers=[compressed, upper])
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        """
schemaVersion: "2.0.0"
fileExistenceTests:
  - path: "/usr/bin/tool"
    shouldExist: true
    permissions: "-rwxr-xr-x"
fileContentTests:
  - path: "/usr/bin/alias"
    expectedContents: ["^zstd-tool$"]
""",
        encoding="utf-8",
    )
    assert verify_oci_image(image, [spec]) == []


def test_zstd_skippable_frame_layer(tmp_path: Path) -> None:
    layer = _make_layer([{"name": "etc/skippable", "data": "after-skip"}])
    compressed = subprocess.run(
        [zstd_binary(), "-qc"], input=layer, stdout=subprocess.PIPE, check=True
    ).stdout
    # Valid 0-byte zstd skippable frame (magic 0x184D2A50 little-endian + 4-byte length 0).
    skippable_prefixed = b"\x50\x2a\x4d\x18\x00\x00\x00\x00" + compressed
    image = _make_oci_image(
        tmp_path / "img", config_obj={}, layers=[skippable_prefixed]
    )
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        """
schemaVersion: "2.0.0"
fileContentTests:
  - path: "/etc/skippable"
    expectedContents: ["^after-skip$"]
""",
        encoding="utf-8",
    )
    assert verify_oci_image(image, [spec]) == []
