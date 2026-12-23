#!/usr/bin/env bash
# rust-build.sh — which Rust binaries the Kind harness builds and deploys,
# selected by SPACE_KIND_RUST_BUILD for every bring-up path (the Tiltfile,
# build-rust-artifacts.sh and the bring-up up.sh and the smoke suites share):
#
#   test-hooks  (default) every crate's `test-hooks` feature is compiled in, so
#               the hooks the charts set (`pplx_space_test_hooks::test_hook`)
#               take effect, and LTO is off for build time.
#   release     the release lane: no crate's `test-hooks` feature and thin LTO.
#               The charts render no test hook, and the typed smoke skips the
#               scenarios declared `test_hooks=`. See "Release-build lane" in
#               infra/space/kind/README.md.
#
# The artifact image and every Rust runtime image built from it record their
# build in the space.pplx.net/kind-rust-build label
# (scripts/runtime-image-cache.sh), which scripts/deployed-rust-build.py reads
# back from the images the pods run.
#
# Source it for the functions, or run it to print the mode.

# Prints the validated mode; fails on any other value.
space_kind_rust_build() {
  local mode="${SPACE_KIND_RUST_BUILD:-test-hooks}"
  case "$mode" in
    test-hooks|release) printf '%s\n' "$mode" ;;
    *)
      printf 'SPACE_KIND_RUST_BUILD must be test-hooks or release, not %q\n' "$mode" >&2
      return 1
      ;;
  esac
}

# Prints the build a host Docker image ($1) records; an image without the
# label predates the release lane, whose images were all built with test hooks.
# Fails when the image is missing.
space_kind_image_rust_build() {
  local label
  label="$(docker image inspect -f '{{index .Config.Labels "space.pplx.net/kind-rust-build"}}' "$1")" \
    || return 1
  printf '%s\n' "${label:-test-hooks}"
}

# An explicit artifact selection (including the legacy CI handoff) requests
# the shared Rust image and its Dockerfile consumers. A systemtest supplies
# the finished images instead; never invoke nested Bazel from that test.
space_kind_image_builder() {
  case "${SPACE_KIND_IMAGE_BUILDER:-auto}" in
    auto|bazel|docker) ;;
    *) echo "SPACE_KIND_IMAGE_BUILDER must be auto, bazel or docker" >&2; return 1 ;;
  esac
  if [[ "${SPACE_KIND_PREBUILT_SERVICE_IMAGES:-0}" == 1 ]]; then
    echo prebuilt
  elif [[ "${SPACE_KIND_IMAGE_BUILDER:-auto}" != auto ]]; then
    echo "$SPACE_KIND_IMAGE_BUILDER"
  elif [[ "${SPACE_KIND_RUST_ARTIFACTS:-auto}" != auto ]]; then
    echo docker
  else
    echo bazel
  fi
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  set -euo pipefail
  if [[ "${1:-}" == --image-builder ]]; then
    space_kind_image_builder
  else
    space_kind_rust_build
  fi
fi
