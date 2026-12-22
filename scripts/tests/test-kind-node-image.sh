#!/usr/bin/env bash
# The SPACE Kind node image's tag, the configs that name it, and the check that
# refuses a cluster on another node image. Hermetic: docker, bazel, kind and
# kubectl are stubs, and no image is built.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
image_script="$repo_root/infra/space/kind/scripts/kind-node-image.sh"
check_script="$repo_root/infra/space/kind/scripts/check-kind-node-image.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# ── The tag is a function of the listed inputs, and only of them ─────────────
ref="$(bash "$image_script" ref)"
[[ "$ref" =~ ^ghcr\.io/perplexityai/space-kind-node:[0-9a-f]{16}$ ]] || fail "unexpected reference: $ref"
[[ "$(bash "$image_script" ref)" == "$ref" ]] || fail "the reference changed between two runs"

# A copy of exactly the inputs and the script gives the same tag; editing an
# input changes it; editing anything else does not.
copy="$work/tree"
while IFS= read -r input; do
  install -D -m 0644 "$repo_root/$input" "$copy/$input"
done < <(bash "$image_script" inputs)
install -D -m 0755 "$image_script" "$copy/infra/space/kind/scripts/kind-node-image.sh"
copy_ref() { bash "$copy/infra/space/kind/scripts/kind-node-image.sh" ref; }
[[ "$(copy_ref)" == "$ref" ]] || fail "the tag depends on something besides the listed inputs"
echo "unrelated" >"$copy/README.md"
[[ "$(copy_ref)" == "$ref" ]] || fail "an unlisted file changed the tag"
while IFS= read -r input; do
  cp "$copy/$input" "$work/saved"
  echo "# changed" >>"$copy/$input"
  [[ "$(copy_ref)" != "$ref" ]] || fail "editing $input left the tag unchanged"
  cp "$work/saved" "$copy/$input"
done < <(bash "$image_script" inputs)
[[ "$(copy_ref)" == "$ref" ]] || fail "restoring the inputs did not restore the tag"

# //bazel/kind_node:published_inputs_test holds the other direction: every
# source the image takes is an input.

# ── One base for every node, and the mirror carries it ───────────────────────
base="$(bash "$image_script" base)"
[[ "$base" =~ ^kindest/node:v[0-9.]+@sha256:[0-9a-f]{64}$ ]] || fail "the base is not pinned by digest: $base"
bash "$repo_root/ci/scripts/mirror-images.sh" listed "$base" \
  || fail "$base is not in ci/mirrored-images.txt"
# The SPACE node image builds on the linux/amd64 manifest the mirror list pairs
# with that index, so the other nodes cannot drift to another Kubernetes build.
listed_manifest="$(bash "$repo_root/ci/scripts/mirror-images.sh" pinned "$base")"
listed_manifest="${listed_manifest##*@}"
bazel_manifest="$(awk '/name = "oci_kindest_node"/ { found = 1 } found && /digest = / { gsub(/[",]/, "", $3); print $3; exit }' \
  "$repo_root/MODULE.bazel")"
[[ "$bazel_manifest" =~ ^sha256:[0-9a-f]{64}$ && "$bazel_manifest" == "$listed_manifest" ]] \
  || fail "MODULE.bazel builds the node image on ${bazel_manifest:-no digest}, not the ${listed_manifest} that ci/mirrored-images.txt pairs with $base"

# In GitHub CI the other nodes name the base by the digest the mirror holds,
# the one a pull from the mirror resolves under, but only while the mirror's
# record of that pairing names it; otherwise, and outside GitHub CI, by the
# base's own pin. The list is synthetic, so the mirrored digest is known here.
mirror_digest="sha256:$(printf 'b%.0s' {1..64})"
printf '%s %s ghcr.io/example/mirror:kindest-node\n' "$base" "$mirror_digest" >"$work/mirrored-images.txt"
mirrored_base="${base%%@*}@$mirror_digest"
export SPACE_MIRRORED_IMAGES="$work/mirrored-images.txt"
mirror_ref="ghcr.io/example/mirror@$mirror_digest"
source_ref="${base%%:*}@$mirror_digest"
index_ref="${base%%:*}@${base##*@}"
# The base is pinned by digest, so jobs take it through the tag publish wrote
# when it verified the pairing (mirror-images.sh).
pin_ref="ghcr.io/example/mirror:pin-$(printf '%s %s' "$base" "$mirror_digest" | sha256sum | cut -c1-40)"
stale_digest="sha256:$(printf 'e%.0s' {1..64})"

# A docker that has the SPACE node image, pulls what FAKE_PULLABLE lists (a
# `tag=digest-ref` entry pulls a tag that resolves to that digest), reads the
# pairing records FAKE_RECORDS lists (`record=digest`), and resolves a tag
# with a digest as the containerd image store does: to the image tagged with
# that name, if it was pulled by that digest.
mkdir -p "$work/stub-bin"
cat >"$work/stub-bin/docker" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$FAKE_CALLS"
case "$1 $2" in
  "image inspect") [[ "$3" == "$FAKE_NODE_REF" ]] || grep -qxF -- "$3" "$FAKE_LOCAL" ;;
  "pull "*)
    for entry in ${FAKE_PULLABLE:-}; do
      [[ "${entry%%=*}" == "${*: -1}" ]] || continue
      printf '%s\n' "${entry%%=*}" "${entry#*=}" >>"$FAKE_LOCAL"
      exit 0
    done
    echo "unreachable: ${*: -1}" >&2
    exit 1
    ;;
  "tag "*) printf '%s\n%s@%s\n' "$3" "$3" "${2#*@}" >>"$FAKE_LOCAL" ;;
  "buildx imagetools")
    for entry in ${FAKE_RECORDS:-}; do
      [[ "${entry%%=*}" == "${*: -1}" ]] || continue
      printf '{"digest":"%s"}\n' "${entry#*=}"
      exit 0
    done
    echo "manifest unknown: ${*: -1}" >&2
    exit 1
    ;;
  *) echo "unexpected docker call: $*" >&2; exit 99 ;;
esac
EOF
chmod +x "$work/stub-bin/docker"
: >"$work/local"
# Runs its arguments (settings, then the command) under env with the stub
# docker; an empty SPACE_CI_IMAGE_MIRROR is unset as far as the scripts go.
with_stub() {
  env -u GHCR_TOKEN -u SPACE_KIND_NODE_IMAGE -u SPACE_KIND_BASE_NODE_IMAGE \
    PATH="$work/stub-bin:$PATH" FAKE_CALLS="$work/calls" FAKE_LOCAL="$work/local" \
    FAKE_NODE_REF="$ref" SPACE_DOCKER_PULL_ATTEMPTS=1 "$@"
}
cluster_base() { with_stub "$@" bash "$image_script" cluster-base 2>/dev/null; }

[[ "$(cluster_base SPACE_CI_IMAGE_MIRROR= FAKE_RECORDS="$pin_ref=$mirror_digest")" == "$base" ]] \
  || fail "outside GitHub CI the cluster does not run the pinned base"
[[ "$(cluster_base SPACE_CI_IMAGE_MIRROR=ghcr FAKE_RECORDS="$pin_ref=$mirror_digest")" == "$mirrored_base" ]] \
  || fail "in GitHub CI the cluster does not name the verified mirrored digest of the base"
# An index bumped without its digest has no record: the cluster keeps the index
# rather than run the stale listed digest.
[[ "$(cluster_base SPACE_CI_IMAGE_MIRROR=ghcr FAKE_RECORDS=)" == "$base" ]] \
  || fail "a pairing without a record put the cluster on the listed digest instead of the pinned index"
[[ "$(cluster_base SPACE_CI_IMAGE_MIRROR=ghcr FAKE_RECORDS="$pin_ref=$stale_digest")" == "$base" ]] \
  || fail "a record that names another digest put the cluster on the listed digest"
# A malformed line after the base's: the list is rejected, and the config
# still gets one reference, the base's own.
cp "$work/mirrored-images.txt" "$work/malformed-images.txt"
echo "registry.example/unpinned sha256:short ghcr.io/example/mirror" >>"$work/malformed-images.txt"
[[ "$(cluster_base SPACE_MIRRORED_IMAGES="$work/malformed-images.txt" SPACE_CI_IMAGE_MIRROR=ghcr \
  FAKE_RECORDS="$pin_ref=$mirror_digest")" == "$base" ]] \
  || fail "a malformed list did not leave the cluster on exactly the pinned base"

# The rendered space-local config: SPACE nodes on the image, the rest on its
# base. Arguments after the expected base are settings for with_stub.
rendered="$work/kind-cluster.yaml"
check_render() {
  local base_want="$1" images role pool image want
  shift
  # shellcheck disable=SC2016 # expanded by the inner shell
  with_stub "$@" HOME="$work/home" bash -c \
    'source "$1"; kind_render_cluster_config "$2" "$3"' _ \
    "$repo_root/infra/space/kind/scripts/lib/kind-host-paths.sh" \
    "$repo_root/infra/space/kind/kind-cluster.yaml.tmpl" "$rendered"
  images="$(awk '
    /^  - role:/ { if (role != "") print role, pool, image; role = $3; pool = "-"; image = "-" }
    /^    image:/ { image = $2 }
    /space.pplx.net\/node-pool:/ { pool = $2 }
    END { print role, pool, image }' "$rendered")"
  while read -r role pool image; do
    case "$pool" in
      sandbox | builder) want="$ref" ;;
      *) want="$base_want" ;;
    esac
    [[ "$image" == "$want" ]] || fail "the $role node in pool $pool renders image $image, not $want"
  done <<<"$images"
  [[ "$(grep -c "image: $ref\$" "$rendered")" == 4 ]] || fail "expected four SPACE nodes on $ref"
}
check_render "$base" SPACE_CI_IMAGE_MIRROR=
check_render "$mirrored_base" SPACE_CI_IMAGE_MIRROR=ghcr FAKE_RECORDS="$pin_ref=$mirror_digest"
check_render "$base" SPACE_CI_IMAGE_MIRROR=ghcr FAKE_RECORDS=

# ── ensure takes the cluster's base from the mirror in GitHub CI ─────────────
run_ensure() {
  : >"$work/calls"
  : >"$work/local"
  with_stub "$@" bash "$image_script" ensure >"$work/out" 2>"$work/err"
}
run_ensure SPACE_CI_IMAGE_MIRROR=ghcr FAKE_RECORDS="$pin_ref=$mirror_digest" FAKE_PULLABLE="$pin_ref=$mirror_ref" \
  || fail "ensure from the mirror failed: $(cat "$work/err")"
[[ "$(cat "$work/out")" == "$ref" ]] || fail "ensure printed more than the node image: $(cat "$work/out")"
grep -qxF "tag $mirror_ref ${base%%@*}" "$work/calls" || fail "ensure did not take the base from the mirror"
grep -qxF -- "$mirrored_base" "$work/local" \
  || fail "the mirrored base does not resolve under the name the cluster config gives it"
grep -q "^pull .*$source_ref" "$work/calls" && fail "ensure pulled the base from its source although the mirror had it"
# The stale-digest regression: an index bumped without its digest. Nothing
# runs the listed digest; ensure takes the pinned index, which is what the
# config then names and finds locally.
run_ensure SPACE_CI_IMAGE_MIRROR=ghcr FAKE_RECORDS= FAKE_PULLABLE="$mirror_ref $source_ref $index_ref" \
  || fail "ensure without a verified pairing failed: $(cat "$work/err")"
grep -qxF "tag $mirror_ref ${base%%@*}" "$work/calls" && fail "ensure took a digest publish never verified from the mirror"
grep -q "^pull .*$source_ref" "$work/calls" && fail "ensure pulled the unverified listed digest from the source"
grep -qxF "tag $index_ref ${base%%@*}" "$work/calls" || fail "an unverified pairing did not fall back to the pinned index"
grep -qxF -- "$base" "$work/local" || fail "the pinned index does not resolve under the name the cluster config gives it"
run_ensure SPACE_CI_IMAGE_MIRROR=ghcr FAKE_RECORDS="$pin_ref=$mirror_digest" FAKE_PULLABLE="$index_ref" \
  || fail "ensure with the mirror down failed: $(cat "$work/err")"
grep -qxF "tag $index_ref ${base%%@*}" "$work/calls" || fail "ensure did not fall back to the pinned index"
run_ensure SPACE_CI_IMAGE_MIRROR=ghcr FAKE_RECORDS= FAKE_PULLABLE= \
  || fail "ensure failed although kind create can still pull the base: $(cat "$work/err")"
[[ "$(cat "$work/out")" == "$ref" ]] || fail "ensure printed more than the node image: $(cat "$work/out")"
grep -q "kind create pulls it" "$work/err" || fail "ensure did not say that kind create pulls the base"
run_ensure SPACE_CI_IMAGE_MIRROR= FAKE_RECORDS="$pin_ref=$mirror_digest" FAKE_PULLABLE="$pin_ref=$mirror_ref" \
  || fail "ensure outside GitHub CI failed"
grep -q "^pull " "$work/calls" && fail "ensure pulled the base outside GitHub CI"
unset SPACE_MIRRORED_IMAGES

# ── A registry miss never builds with Docker ─────────────────────────────────
# Only a bootstrap on Linux x86_64 with bazel on PATH may build, and then with
# Bazel whichever builder the service images use. Every other miss fails with
# the remedy. The bazel stub fails, so reaching it is visible without a build.
cat >"$work/stub-bin/bazel" <<'EOF'
#!/usr/bin/env bash
echo "bazel $*" >>"$FAKE_CALLS"
exit 1
EOF
chmod +x "$work/stub-bin/bazel"
miss() {
  : >"$work/calls"
  : >"$work/local"
  with_stub FAKE_NODE_REF= FAKE_PULLABLE= GITHUB_ACTIONS= SPACE_CI_IMAGE_MIRROR= \
    SPACE_KIND_NODE_IMAGE_REPOSITORY= SPACE_KIND_PREBUILT_SERVICE_IMAGES=0 "$@" >"$work/out" 2>"$work/err"
}
# `miss` resets the recorder, so each case checks its own calls before the next.
no_docker_build() {
  if grep -q "^build " "$work/calls"; then fail "$1 ran docker build"; fi
}
refused() {
  grep -q "nothing here can build it" "$work/err" || fail "$1 did not fail with the remedy: $(cat "$work/err")"
  no_docker_build "$1"
  grep -q "^bazel " "$work/calls" && fail "$1 ran Bazel"
  [[ ! -s "$work/out" ]] || fail "$1 printed a reference it could not provide: $(cat "$work/out")"
}
if miss bash "$image_script" ensure; then fail "a miss outside bootstrap succeeded"; fi
refused "a miss outside bootstrap"
if miss GITHUB_ACTIONS=true bash "$image_script" ensure --bootstrap; then fail "a miss in GitHub CI succeeded"; fi
refused "a miss in GitHub CI"
if miss SPACE_KIND_PREBUILT_SERVICE_IMAGES=1 bash "$image_script" ensure --bootstrap; then
  fail "a miss with prebuilt service images succeeded"
fi
refused "a miss with prebuilt service images"
# An operator-supplied image is the one the config names: a local one passes
# without the publication, and a missing one is refused, never built.
supplied=example.test/space-kind-node:supplied
: >"$work/calls"
printf '%s\n' "$supplied" >"$work/local"
[[ "$(with_stub FAKE_NODE_REF= FAKE_PULLABLE= GITHUB_ACTIONS= SPACE_CI_IMAGE_MIRROR= \
  SPACE_KIND_NODE_IMAGE="$supplied" bash "$image_script" ensure 2>/dev/null)" == "$supplied" ]] \
  || fail "a local supplied node image was refused"
if grep -q "^pull \|^bazel " "$work/calls"; then fail "a local supplied node image pulled or built"; fi
if miss SPACE_KIND_NODE_IMAGE="$supplied" bash "$image_script" ensure --bootstrap; then
  fail "a missing supplied node image succeeded"
fi
refused "a missing supplied node image"
grep -q "SPACE_KIND_NODE_IMAGE names it" "$work/err" || fail "a missing supplied node image did not name the override"
# A bring-up builds only the pair it names itself. With another repository or
# another base left in place, a miss is refused, and the remedy names the
# override instead of offering a build it rules out.
for override in SPACE_KIND_NODE_IMAGE_REPOSITORY=example.test/space-kind-node \
  SPACE_KIND_BASE_NODE_IMAGE=example.test/kindest-node:custom; do
  if miss "$override" bash "$image_script" ensure --bootstrap; then fail "a miss with ${override%%=*} succeeded"; fi
  refused "a miss with ${override%%=*}"
  grep -q "${override%%=*} is set" "$work/err" || fail "a miss with ${override%%=*} did not name the override"
  if grep -q "Or build it" "$work/err"; then fail "a miss with ${override%%=*} offered a build"; fi
done
if [[ "$(uname -sm)" == "Linux x86_64" ]]; then
  for builder in bazel docker; do
    if miss SPACE_KIND_IMAGE_BUILDER="$builder" bash "$image_script" ensure --bootstrap; then
      fail "the failing Bazel stub passed for the $builder builder"
    fi
    grep -q "^bazel build " "$work/calls" || fail "a bootstrap miss with the $builder builder did not build with Bazel"
    no_docker_build "a bootstrap miss with the $builder builder"
  done
fi
if bash "$image_script" build >/dev/null 2>&1; then fail "the build command still exists"; fi

# ── check-kind-node-image.sh ─────────────────────────────────────────────────
# Stubs: one cluster with two SPACE nodes whose image labels come from
# TEST_TITLE / TEST_TAG.
mkdir -p "$work/bin"
cat >"$work/bin/kind" <<'EOF'
#!/usr/bin/env bash
[[ "$*" == "get clusters" ]] && [[ -n "${TEST_CLUSTER:-}" ]] && echo "$TEST_CLUSTER"
[[ "$*" == "get nodes --name space-local" ]] && printf 'space-local-worker\nspace-local-worker4\n'
exit 0
EOF
cat >"$work/bin/kubectl" <<'EOF'
#!/usr/bin/env bash
case "$*" in
  *"get node space-local-worker4 "*) echo infra ;;
  *"get node space-local-worker "*) echo sandbox ;;
  *) printf 'space-local-worker\nspace-local-worker4\n' ;;
esac
EOF
cat >"$work/bin/docker" <<'EOF'
#!/usr/bin/env bash
case "$*" in
  *org.opencontainers.image.title*) echo "${TEST_TITLE} ${TEST_TAG}" ;;
  *Config.Image*) echo "${TEST_IMAGE:-kindest/node:v0.0.0}" ;;
  "container inspect space-local-worker "*) echo node-id ;;
  "container inspect space-local-worker4 "*) echo "${TEST_BASE_ID:-base-id}" ;;
  *) exit 1 ;;
esac
EOF
chmod +x "$work/bin/"*
run_check() { env PATH="$work/bin:$PATH" "$@" bash "$check_script" space-local >"$work/out" 2>&1; }

run_check TEST_CLUSTER= TEST_TITLE= TEST_TAG= || fail "a missing cluster was refused: $(cat "$work/out")"
run_check TEST_CLUSTER=space-local TEST_TITLE=space-kind-node TEST_TAG="${ref##*:}" \
  || fail "a cluster on this tree's image was refused: $(cat "$work/out")"
if run_check TEST_CLUSTER=space-local TEST_TITLE= TEST_TAG=; then
  fail "a cluster from before the node image was accepted"
fi
grep -q "kind delete cluster --name space-local" "$work/out" || fail "the refusal does not name the remedy"
grep -q "not the SPACE Kind node image" "$work/out" || fail "the refusal does not say why"
if run_check TEST_CLUSTER=space-local TEST_TITLE=space-kind-node TEST_TAG=0123456789abcdef; then
  fail "a cluster on an older build of the node image was accepted"
fi
grep -q "runs SPACE Kind node image 0123456789abcdef; this tree builds ${ref##*:}" "$work/out" \
  || fail "the stale-image refusal does not name both tags: $(cat "$work/out")"

# The local Bazel and published images share a version label. Stub only the
# archive lookup beside a copy of the real checker, including its re-exec.
cp "$check_script" "$work/check-kind-node-image.sh"
check_script="$work/check-kind-node-image.sh"
cat >"$work/kind-node-image.sh" <<'EOF'
#!/usr/bin/env bash
case "$1" in
  ref) echo "$TEST_REF" ;;
  bazel-images)
    [[ ! -e "$TEST_VERIFIED" ]] || exit 1
    touch "$TEST_VERIFIED"
    echo "bazel node-ref node-id base-ref base-id"
    ;;
  *) exit 1 ;;
esac
EOF
restart() {
  run_check TEST_CLUSTER=space-local TEST_TITLE=space-kind-node TEST_TAG="${ref##*:}" \
    TEST_REF="$ref" TEST_VERIFIED="$work/verified" TEST_IMAGE="$1" TEST_BASE_ID="$2"
}
restart "$ref" base-id || fail "legacy restart failed: $(cat "$work/out")"
[[ ! -e "$work/verified" ]] || fail "legacy restart invoked Bazel"
bazel_ref="space-kind-node:$(printf 'a%.0s' {1..64})"
restart "$bazel_ref" base-id || fail "Bazel restart failed: $(cat "$work/out")"
[[ -e "$work/verified" ]] || fail "matching version bypassed Bazel verification"
rm "$work/verified"
if restart "$bazel_ref" stale-id; then
  fail "Bazel restart accepted a stale infra node"
fi
grep -q "runs stale-id, expected base-id" "$work/out" || fail "restart did not check the infra ID"

echo "ok: the Kind node image tag covers exactly its inputs, every config names it or its base, CI takes the base from the mirror, and clusters on another node image are refused with the remedy"
