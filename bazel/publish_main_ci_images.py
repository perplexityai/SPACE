#!/usr/bin/env python3
"""Publish the Main CI bundle images built by Bazel to their registry.

Each image is pushed by its `rules_oci` `oci_push` target to
`<registry>/<repository>`, tagged with the full commit SHA only, like the
legacy `ci/scripts/run-space-bundle-builds.py` publisher. Registry tags are
immutable, so:

- a tag that already names this image's digest is left alone (a re-run);
- a tag that names a different digest fails the publish;
- after pushing, the tag must resolve to the local digest.

The tag comes from the stamped `//bazel:main_ci_image_tag` file. Anything but
a clean 40-hex commit (unstamped builds, `-dirty` trees) is refused, and the
caller passes `--expect-sha` so a stale or mismatched build cannot be
published under the commit being released.

`--dry-run` prints the plan (feature, repository, tag, digest, platform) and
touches no registry; the push-plan test uses it. Registry credentials come
from the caller's Docker config, which the workflow writes only after this
binary and its runfiles are built.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path

# Not resolved: the runfiles symlink, not the source tree, must win imports.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from verify_oci_image import _blob_path, load_oci_image, resolve_runfile

COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
REGISTRY_RE = re.compile(r"^[a-z0-9.-]+(:[0-9]+)?$")
REPOSITORY_RE = re.compile(r"^[a-z0-9]+(?:[._/-][a-z0-9]+)*$")
CRANE_RE = re.compile(r'^readonly CRANE="\$\(rlocation "([^"]+)"\)"$', re.MULTILINE)
PLATFORM = "linux/amd64"
NOT_FOUND_MARKERS = ("MANIFEST_UNKNOWN", "NAME_UNKNOWN", "NOT_FOUND", "not found")
MAX_PARALLEL_PUSHES = 4


class PublishError(RuntimeError):
    pass


@dataclass(frozen=True)
class PlannedImage:
    feature: str
    repository: str
    tag: str
    digest: str
    platform: str
    image_dir: str
    push_script: str

    def reference(self, registry: str) -> str:
        return f"{registry}/{self.repository}:{self.tag}"


def parse_image(raw: str) -> tuple[str, str, str, str]:
    parts = raw.split("=")
    if len(parts) != 4 or not all(parts):
        raise argparse.ArgumentTypeError(
            f"expected FEATURE=REPOSITORY=IMAGE_DIR=PUSH_SCRIPT, got {raw!r}"
        )
    return parts[0], parts[1], parts[2], parts[3]


def read_tag(tag_file: Path, expect_sha: str | None) -> str:
    tag = tag_file.read_text(encoding="utf-8").strip()
    if not COMMIT_RE.fullmatch(tag):
        raise PublishError(
            f"image tag {tag!r} is not a clean 40-hex commit; publish only "
            "--config=release builds of a clean checkout"
        )
    if expect_sha is not None and tag != expect_sha:
        raise PublishError(
            f"image tag {tag} does not match the expected commit {expect_sha}"
        )
    return tag


def image_digest_and_platform(image_dir: Path) -> tuple[str, str]:
    index = json.loads((image_dir / "index.json").read_text(encoding="utf-8"))
    manifests = index.get("manifests") or []
    if len(manifests) != 1:
        raise PublishError(
            f"{image_dir}: expected a single-manifest image, found {len(manifests)}"
        )
    descriptor = manifests[0]
    if "manifests" in json.loads(
        _blob_path(image_dir, descriptor["digest"]).read_text(encoding="utf-8")
    ):
        raise PublishError(
            f"{image_dir}: expected an image manifest, found an image index"
        )
    config, _ = load_oci_image(image_dir)
    platform = "/".join(
        part
        for part in (
            config.get("os"),
            config.get("architecture"),
            config.get("variant"),
        )
        if part
    )
    return descriptor["digest"], platform


def plan(images: list[tuple[str, str, str, str]], tag: str) -> list[PlannedImage]:
    planned: list[PlannedImage] = []
    seen: set[str] = set()
    for feature, repository, image_location, push_location in sorted(images):
        if feature in seen:
            raise PublishError(f"feature {feature} listed twice")
        seen.add(feature)
        if not REPOSITORY_RE.fullmatch(repository):
            raise PublishError(f"{feature}: invalid repository {repository!r}")
        image_dir = resolve_runfile(image_location, expect_dir=True)
        push_script = resolve_runfile(push_location)
        digest, platform = image_digest_and_platform(image_dir)
        if platform != PLATFORM:
            raise PublishError(
                f"{feature}: image platform is {platform}, expected {PLATFORM}"
            )
        planned.append(
            PlannedImage(
                feature,
                repository,
                tag,
                digest,
                platform,
                str(image_dir),
                str(push_script),
            )
        )
    return planned


def crane_from_push_script(push_script: Path) -> Path:
    """The `oci_push` script's own crane, so pushes and lookups share one binary."""
    match = CRANE_RE.search(push_script.read_text(encoding="utf-8"))
    if match is None:
        raise PublishError(f"cannot find the crane binary in {push_script}")
    return resolve_runfile(match.group(1))


def remote_digest(crane: Path, reference: str) -> str | None:
    result = subprocess.run(
        [str(crane), "digest", reference], capture_output=True, text=True, check=False
    )
    if result.returncode == 0:
        return result.stdout.strip()
    if any(marker in result.stderr for marker in NOT_FOUND_MARKERS):
        return None
    raise PublishError(f"looking up {reference} failed: {result.stderr.strip()}")


def publish_one(image: PlannedImage, registry: str, crane: Path) -> str:
    reference = image.reference(registry)
    existing = remote_digest(crane, reference)
    if existing == image.digest:
        return f"{image.feature}: {reference} already names {image.digest}; skipped"
    if existing is not None:
        raise PublishError(
            f"{image.feature}: {reference} already names {existing}, not this build's "
            f"{image.digest}; tags are immutable, so the build is not reproducible"
        )
    result = subprocess.run(
        [image.push_script, "--repository", f"{registry}/{image.repository}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise PublishError(
            f"{image.feature}: push failed ({result.returncode}):\n{result.stdout}{result.stderr}"
        )
    pushed = remote_digest(crane, reference)
    if pushed != image.digest:
        raise PublishError(
            f"{image.feature}: after the push {reference} names {pushed}, expected {image.digest}"
        )
    return f"{image.feature}: pushed {reference} ({image.digest})"


def publish(planned: list[PlannedImage], registry: str) -> list[str]:
    crane = crane_from_push_script(Path(planned[0].push_script))
    messages: list[str] = []
    errors: list[str] = []
    with ThreadPoolExecutor(max_workers=MAX_PARALLEL_PUSHES) as pool:
        futures = [
            (image, pool.submit(publish_one, image, registry, crane))
            for image in planned
        ]
        for image, future in futures:
            try:
                messages.append(future.result())
            except PublishError as exc:
                errors.append(str(exc))
    for message in messages:
        print(message)
    if errors:
        raise PublishError("\n".join(errors))
    return messages


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tag-file", required=True)
    parser.add_argument(
        "--image",
        type=parse_image,
        action="append",
        required=True,
        help="FEATURE=REPOSITORY=IMAGE_DIR=PUSH_SCRIPT (paths or rlocationpaths)",
    )
    parser.add_argument(
        "--registry",
        help="registry host, for example <account>.dkr.ecr.<region>.amazonaws.com",
    )
    parser.add_argument(
        "--expect-sha", help="the commit being published; must equal the stamped tag"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the plan without touching a registry",
    )
    parser.add_argument(
        "--allow-unstamped",
        action="store_true",
        help="with --dry-run, plan an unstamped build (tests only)",
    )
    parser.add_argument("--plan-out", type=Path, help="write the plan as JSON here")
    args = parser.parse_args(argv)

    try:
        if not args.dry_run and (not args.registry or not args.expect_sha):
            raise PublishError("publishing needs --registry and --expect-sha")
        if args.allow_unstamped and not args.dry_run:
            raise PublishError("--allow-unstamped is only valid with --dry-run")
        if args.registry and not REGISTRY_RE.fullmatch(args.registry):
            raise PublishError(f"invalid registry host {args.registry!r}")
        tag_file = resolve_runfile(args.tag_file)
        if args.allow_unstamped:
            tag = tag_file.read_text(encoding="utf-8").strip()
        else:
            tag = read_tag(tag_file, args.expect_sha)
        planned = plan(args.image, tag)
        registry = args.registry or "<registry>"
        for image in planned:
            print(
                f"plan: {image.feature} -> {image.reference(registry)} {image.digest} {image.platform}"
            )
        if args.plan_out:
            args.plan_out.write_text(
                json.dumps(
                    [
                        {
                            k: v
                            for k, v in asdict(image).items()
                            if k not in ("image_dir", "push_script")
                        }
                        for image in planned
                    ],
                    indent=1,
                )
                + "\n"
            )
        if args.dry_run:
            return 0
        publish(planned, args.registry)
    except PublishError as exc:
        print(f"publish failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
