#!/bin/bash
# One-off pod that builds the drain pin tool at one reviewed commit and runs it
# against the cluster's control-plane database.
#
#   drain_pin_pod.sh up                    create the pod (build starts; no secret in the build step)
#   drain_pin_pod.sh wait [TRIES]          wait for the build (TRIES x 10 s, default 170); print the binary's sha256
#   drain_pin_pod.sh dry-run NODE_ID       read-only; saves output and the allowlist locally
#   drain_pin_pod.sh pin NODE_ID SHA256    writes; SHA256 must match an allowlist a dry run produced,
#                                          of at most 256 rows
#   drain_pin_pod.sh down                  delete the pod and confirm it is gone
#   drain_pin_pod.sh manifest              print the pod manifest
#
# Settings come from the environment or $PINPOD_DIR/pinpod.env. PINPOD_DIR (default:
# the current directory) also receives out/, and must not be inside a git checkout:
#   PINPOD_CONTEXT, PINPOD_NAMESPACE, PINPOD_SECRET, PINPOD_SECRET_KEY,
#   PINPOD_NODE_SELECTOR ("key=value"), PINPOD_COMMIT (full sha): required
#   PINPOD_REPO, PINPOD_IMAGE: optional
set -euo pipefail

usage() { sed -n 2,17p "$0"; exit 2; }
case "${1:-}" in up | wait | dry-run | pin | down | manifest) ;; *) usage ;; esac

PINPOD_DIR=${PINPOD_DIR:-$PWD}
PINPOD_DIR=$(cd "$PINPOD_DIR" && pwd)
# The env file and out/ hold node and sandbox ids; keep them out of any repository.
if command -v git >/dev/null 2>&1 && git -C "$PINPOD_DIR" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  echo "PINPOD_DIR ($PINPOD_DIR) is inside a git checkout; run from a private directory" >&2
  exit 2
fi
if [ -f "$PINPOD_DIR/pinpod.env" ]; then
  # shellcheck disable=SC1091
  . "$PINPOD_DIR/pinpod.env"
fi
: "${PINPOD_CONTEXT:?set PINPOD_CONTEXT}"
: "${PINPOD_NAMESPACE:?set PINPOD_NAMESPACE}"
: "${PINPOD_SECRET:?set PINPOD_SECRET}"
: "${PINPOD_SECRET_KEY:?set PINPOD_SECRET_KEY}"
: "${PINPOD_COMMIT:?set PINPOD_COMMIT to the reviewed full commit sha}"
: "${PINPOD_NODE_SELECTOR:?set PINPOD_NODE_SELECTOR to key=value}"
PINPOD_REPO=${PINPOD_REPO:-https://github.com/perplexityai/SPACE.git}
PINPOD_IMAGE=${PINPOD_IMAGE:-public.ecr.aws/docker/library/rust:1.100.0-bookworm}

bad() { echo "$1" >&2; exit 2; }
[[ "$PINPOD_COMMIT" =~ ^[0-9a-f]{40}$ ]] || bad "PINPOD_COMMIT must be a full 40-hex sha"
# These values are written into the manifest unquoted or inside quotes; keep
# them to the characters Kubernetes accepts so none can change its structure.
[[ "$PINPOD_SECRET" =~ ^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$ ]] || bad "PINPOD_SECRET is not a valid secret name"
[[ "$PINPOD_SECRET_KEY" =~ ^[-._a-zA-Z0-9]+$ ]] || bad "PINPOD_SECRET_KEY is not a valid secret key"
[[ "$PINPOD_NODE_SELECTOR" =~ ^([a-zA-Z0-9]([-a-zA-Z0-9_.]*[a-zA-Z0-9])?/)?[a-zA-Z0-9]([-a-zA-Z0-9_.]*[a-zA-Z0-9])?=([a-zA-Z0-9]([-a-zA-Z0-9_.]*[a-zA-Z0-9])?)?$ ]] ||
  bad "PINPOD_NODE_SELECTOR must be one label key=value"
[[ "$PINPOD_IMAGE" =~ ^[A-Za-z0-9][A-Za-z0-9._/:@-]*$ ]] || bad "PINPOD_IMAGE is not an image reference"
[[ "$PINPOD_REPO" =~ ^https://[A-Za-z0-9._/:@%+~-]+$ ]] || bad "PINPOD_REPO must be an https URL"

POD=drain-pin-tool
# drain_pin_tool's --batch-size ceiling (pin_repair::MAX_REPAIR_BATCH).
MAX_BATCH=256
K=(kubectl --context "$PINPOD_CONTEXT" --request-timeout=120s -n "$PINPOD_NAMESPACE")
KX=("${K[@]}" exec "$POD" -c run --)
OUT="$PINPOD_DIR/out"
umask 077

uuid_ok() { [[ "$1" =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ ]] || bad "not a full node uuid: $1"; }
run_ready() { [ "$("${K[@]}" get pod "$POD" -o jsonpath='{.status.containerStatuses[?(@.name=="run")].ready}' 2>/dev/null)" = true ] || { echo "the run container is not ready (build unfinished or failed); see: $0 wait" >&2; exit 3; }; }
sha256_of() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1; }

manifest() {
cat <<Y
apiVersion: v1
kind: Pod
metadata:
  name: $POD
  labels:
    app.kubernetes.io/name: drain-pin-tool
    app.kubernetes.io/component: one-off-operator-tool
  annotations:
    drain-pin-tool/commit: "$PINPOD_COMMIT"
    drain-pin-tool/purpose: "one-off drain pin tool run; delete after use"
spec:
  restartPolicy: Never
  activeDeadlineSeconds: 14400
  automountServiceAccountToken: false
  enableServiceLinks: false
  nodeSelector:
    ${PINPOD_NODE_SELECTOR%%=*}: "${PINPOD_NODE_SELECTOR#*=}"
  securityContext:
    fsGroup: 65532
  volumes:
    - name: work
      emptyDir:
        sizeLimit: 60Gi
  initContainers:
    - name: build
      image: $PINPOD_IMAGE
      env:
        - {name: COMMIT, value: "$PINPOD_COMMIT"}
        - {name: REPO, value: "$PINPOD_REPO"}
        - {name: CARGO_HOME, value: /work/cargo}
        - {name: CARGO_TARGET_DIR, value: /work/target}
      command:
        - bash
        - -ceu
        - |
          export DEBIAN_FRONTEND=noninteractive
          apt-get update -qq
          apt-get install -y -qq --no-install-recommends protobuf-compiler clang cmake >/dev/null
          mkdir -p /work/src /work/bin /work/out
          cd /work/src
          git init -q .
          git remote add origin "\$REPO"
          git fetch -q --depth 1 origin "\$COMMIT"
          git checkout -q --detach FETCH_HEAD
          test "\$(git rev-parse HEAD)" = "\$COMMIT"
          echo "building \$(git rev-parse HEAD) with \$(protoc --version)"
          cargo build --release --locked -p pplx-space-sandbox-store --example drain_pin_tool
          install -m 0755 /work/target/release/examples/drain_pin_tool /work/bin/drain_pin_tool
          rm -rf /work/target /work/cargo /work/src
          chown -R 65532:65532 /work/out
          chmod 0770 /work/out
          echo "built sha256 \$(sha256sum /work/bin/drain_pin_tool | cut -d' ' -f1)"
      resources:
        requests: {cpu: "8", memory: 16Gi}
        limits: {memory: 40Gi}
      securityContext:
        allowPrivilegeEscalation: false
      volumeMounts:
        - {name: work, mountPath: /work}
  containers:
    - name: run
      image: $PINPOD_IMAGE
      command: ["sleep", "14400"]
      workingDir: /work/out
      env:
        - name: DRAIN_PIN_DATABASE_URL
          valueFrom:
            secretKeyRef: {name: $PINPOD_SECRET, key: $PINPOD_SECRET_KEY}
      resources:
        requests: {cpu: 250m, memory: 256Mi}
        limits: {memory: 2Gi}
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities: {drop: ["ALL"]}
      volumeMounts:
        - {name: work, mountPath: /work}
Y
}

case "$1" in
  manifest) manifest ;;
  up)
    mkdir -p "$OUT"
    if "${K[@]}" get pod "$POD" >/dev/null 2>&1; then echo "pod $POD already exists; run: $0 down" >&2; exit 3; fi
    manifest > "$OUT/pod.yaml"
    "${K[@]}" create --dry-run=server -f "$OUT/pod.yaml" >/dev/null
    "${K[@]}" create -f "$OUT/pod.yaml"
    ;;
  wait)
    tries=${2:-170}
    [[ "$tries" =~ ^[1-9][0-9]*$ ]] || bad "TRIES must be a positive integer"
    ph="" bs=""
    for _ in $(seq 1 "$tries"); do
      ph=$("${K[@]}" get pod "$POD" -o jsonpath='{.status.phase}' || true)
      bs=$("${K[@]}" get pod "$POD" -o jsonpath='{.status.initContainerStatuses[0].state}' || true)
      case "$bs" in *terminated*) break ;; esac
      [ "$ph" = Failed ] && break
      sleep 10
    done
    echo "phase=$ph build=$(echo "$bs" | cut -c1-200)"
    { "${K[@]}" logs "$POD" -c build --tail=6 2>&1 || true; } | cut -c1-240
    [ "$("${K[@]}" get pod "$POD" -o jsonpath='{.status.initContainerStatuses[0].state.terminated.exitCode}' || true)" = 0 ] || { echo "build did not finish cleanly" >&2; exit 1; }
    ;;
  dry-run)
    uuid_ok "${2:-}"; run_ready; mkdir -p "$OUT"
    ts=$(date -u +%Y%m%dT%H%M%SZ); base="$OUT/$2.dry-run.$ts"; remote="/work/out/$2.allowlist.$ts.csv"
    set +e
    "${KX[@]}" /work/bin/drain_pin_tool dry-run --node-id "$2" --allowlist-out "$remote" > "$base.out" 2> "$base.err"; rc=$?
    set -e
    echo "dry-run exit=$rc (0 nothing to pin, 2 candidates listed or something refused: read the output, 1 error)"
    echo "output: $base.out / .err"
    # Each dry run writes its own allowlist file, so a failed run can never show an older one.
    if "${KX[@]}" cat "$remote" > "$base.allowlist.tmp" 2>/dev/null && [ -s "$base.allowlist.tmp" ]; then
      mv "$base.allowlist.tmp" "$base.allowlist.csv"
      echo "allowlist sha256 $(sha256_of "$base.allowlist.csv") -> $base.allowlist.csv"
    else
      rm -f "$base.allowlist.tmp"; echo "no allowlist written by this run"
    fi
    exit $rc
    ;;
  pin)
    uuid_ok "${2:-}"; run_ready; mkdir -p "$OUT"
    want=${3:?give the sha256 of the approved allowlist}
    [[ "$want" =~ ^[0-9a-f]{64}$ ]] || bad "not a sha256: $want"
    # No allowlist for the node yet is an empty list, not an error.
    # shellcheck disable=SC2016 # expanded by the pod's bash, not this one
    sums=$("${KX[@]}" bash -c 'shopt -s nullglob; set -- /work/out/"$0".allowlist.*.csv; [ $# -eq 0 ] || sha256sum -- "$@"' "$2") ||
      { echo "could not read the allowlists in the pod" >&2; exit 1; }
    remote=$(awk -v w="$want" '$1==w{print $2; exit}' <<< "$sums")
    [ -n "$remote" ] || { echo "no allowlist in the pod for $2 has sha256 $want; refusing" >&2; exit 3; }
    # The tool refuses an allowlist longer than its --batch-size, so pass the
    # row count; past the tool's ceiling, refuse here rather than split it.
    rows=$("${KX[@]}" awk 'NR > 1 && NF { n++ } END { print n + 0 }' "$remote") ||
      { echo "could not count the rows of $remote in the pod" >&2; exit 1; }
    [[ "$rows" =~ ^[0-9]+$ ]] || { echo "could not count the rows of $remote in the pod" >&2; exit 1; }
    [ "$rows" -gt 0 ] || { echo "allowlist $remote has no rows; refusing" >&2; exit 3; }
    [ "$rows" -le "$MAX_BATCH" ] ||
      { echo "allowlist $remote has $rows rows, more than the $MAX_BATCH the tool applies in one run; refusing" >&2; exit 3; }
    ts=$(date -u +%Y%m%dT%H%M%SZ); base="$OUT/$2.pin.$ts"; journal="/work/out/$2.journal.$ts.jsonl"
    echo "pinning with $remote ($rows rows)"
    set +e
    "${KX[@]}" /work/bin/drain_pin_tool pin --apply --node-id "$2" --allowlist "$remote" --journal "$journal" --batch-size "$rows" > "$base.out" 2> "$base.err"; rc=$?
    set -e
    echo "pin exit=$rc (0 nothing refused or still held, 2 something refused or still held, 1 error or stop)"
    echo "output: $base.out / .err"
    # The journal in the pod is the only record of what committed, and `down`
    # deletes it: keep a local copy only once it matches, and otherwise say
    # how to fetch it before the pod goes.
    # shellcheck disable=SC2016 # expanded by the pod's bash, not this one
    there=$("${KX[@]}" bash -c 'if [ -e "$0" ]; then echo yes; else echo no; fi' "$journal" 2>/dev/null || true)
    if [ "$there" = no ]; then
      echo "no journal: the tool wrote none"
      exit $rc
    fi
    if [ "$there" = yes ] &&
      want_sum=$("${KX[@]}" sha256sum -- "$journal" 2>/dev/null) &&
      "${KX[@]}" cat "$journal" > "$base.journal.jsonl.tmp" 2>/dev/null &&
      [ "$(sha256_of "$base.journal.jsonl.tmp")" = "${want_sum%% *}" ]; then
      mv "$base.journal.jsonl.tmp" "$base.journal.jsonl"
      echo "journal: $base.journal.jsonl"
      exit $rc
    fi
    rm -f "$base.journal.jsonl.tmp"
    {
      echo "could not copy the journal $journal out of the pod (the tool exited $rc); run \`down\` only after copying it with:"
      printf '  '; printf '%q ' "${KX[@]}" cat "$journal"; printf '> %q\n' "$base.journal.jsonl"
    } >&2
    exit 4
    ;;
  down)
    { "${K[@]}" delete pod "$POD" --ignore-not-found --wait=true --timeout=120s 2>&1 || true; } | tail -1
    # Only a successful lookup that finds nothing proves the pod, and the
    # database credential it holds, is gone; a failed lookup proves nothing.
    if ! left=$("${K[@]}" get pod "$POD" --ignore-not-found -o name 2>&1); then
      echo "could not check that pod $POD is gone: $left" >&2; exit 1
    fi
    [ -z "$left" ] || { echo "pod still present" >&2; exit 1; }
    echo "pod gone"
    ;;
esac
