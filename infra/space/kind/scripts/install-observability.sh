#!/usr/bin/env bash
# Reconcile the selected Kind profile without deleting backend data.
#
# Tiltfile evaluation calls this before producer changes. The local node-side
# endpoints use fixed ClusterIPs,
# so already-running exporters reconnect if a backend is later reinstalled.
#
# Each helper is idempotent and refuses any cluster but the selected bench.
set -Eeuo pipefail
pull_only=0
if [[ "${1:-}" == "--pull-only" ]]; then
  pull_only=1
  shift
fi
readonly kind_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
readonly repo_root="$kind_dir/../../.."
readonly charts_dir="$kind_dir/../observability/charts"
log() { echo "[install-observability] $*"; }

# Run each queued command in the background, then print each one's output in
# queue order, so the log reads as if they ran one after another. Fails, after
# printing everything, when any of them failed. The mirror pulls, the source
# pulls, the image loads and the metrics, traces and logs releases are each
# independent of the others; run one by one they took most of a CI shard's
# two-minute install.
parallel_queue=()
queue() { parallel_queue+=("$*"); }
run_queued() {
  local label=$1 dir status=0 i pids=()
  # The output waits for the whole batch, so say what is running meanwhile.
  log "$label: ${#parallel_queue[@]} at once"
  dir=$(mktemp -d)
  for i in "${!parallel_queue[@]}"; do
    bash -c "${parallel_queue[$i]}" >"$dir/$i" 2>&1 &
    pids+=("$!")
  done
  for i in "${!pids[@]}"; do
    if ! wait "${pids[$i]}"; then
      status=1
      echo "$dir/$i failed" >"$dir/$i.failed"
    fi
  done
  for i in "${!parallel_queue[@]}"; do
    cat "$dir/$i"
    [[ ! -e "$dir/$i.failed" ]] || log "$label failed: ${parallel_queue[$i]}"
  done
  rm -rf "$dir"
  parallel_queue=()
  return "$status"
}

# Put each backend image the charts pin onto its eligible Kind nodes, under the tag
# the Kind profiles name, so that tag resolves to the pinned digest and the
# kubelets start the pods without a registry pull. GitHub CI
# (SPACE_CI_IMAGE_MIRROR set) takes each image from the GHCR mirror, falling
# back to its source; elsewhere the same linux/amd64 digest
# (ci/mirrored-images.txt) comes from its source. Pull/load failures fall back
# to the kubelet's own pull. Invalid CI placement or missing Alloy image
# metadata fails the install rather than claiming the required preload plan ran.
image_has_digest() {
  local tag=$1 digest=$2
  docker image inspect --format '{{join .RepoDigests "\n"}}' "$tag" 2>/dev/null | grep -Fq "@$digest"
}

pull_pinned_images() {
  local pinned=() name tag listed digest
  local values=("$charts_dir"/{common,metrics,traces,logs}/values.yaml)
  if [[ $layout == full ]]; then
    values+=("$charts_dir/grafana/values.yaml")
  fi
  mapfile -t pinned < <(grep -hoE '[a-z0-9./-]+:[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}' \
    "${values[@]}" | sort -u)
  local to_pull=()
  if (( pull_only )) || [[ "${SPACE_KIND_PREPULL_OBSERVABILITY:-0}" == "1" ]]; then
    for name in "${pinned[@]}"; do
      tag="${name%%@*}"
      if listed="$(bash "$repo_root/ci/scripts/mirror-images.sh" pinned "$name" 2>/dev/null)"; then
        digest="${listed##*@}"
        if image_has_digest "$tag" "$digest"; then
          continue
        fi
      fi
      to_pull+=("$name")
    done
  else
    to_pull=("${pinned[@]}")
  fi
  if (( ${#to_pull[@]} == 0 )); then
    return 0
  fi
  if [[ -n "${SPACE_CI_IMAGE_MIRROR:-}" ]]; then
    # With GHCR_TOKEN set, the first pull logs in alone and the rest reuse
    # that login, so no two `docker login`s write the Docker config at once.
    # Without it (CI logs in at its own step), every pull runs at once.
    local first=0
    [[ -z "${GHCR_TOKEN:-}" ]] || first=1
    for name in "${to_pull[@]}"; do
      if (( first )); then
        queue "$(printf '%q ' bash "$repo_root/ci/scripts/mirror-images.sh" pull "$name")"
        run_queued "mirror pull" ||
          echo "::warning::Could not take $name from the mirror; the kubelets pull it"
        first=0
      else
        queue "$(printf '%q ' env -u GHCR_TOKEN bash "$repo_root/ci/scripts/mirror-images.sh" pull "$name")"
      fi
    done
    (( ${#parallel_queue[@]} == 0 )) || run_queued "mirror pull" ||
      echo "::warning::Could not take the observability images from the mirror; the kubelets pull them"
  else
    # Elsewhere each image comes from its source at the listed digest, and
    # those pulls are as independent of each other as the mirror's, so they
    # run at once too. One that fails is pulled again on its own below.
    for name in "${to_pull[@]}"; do
      listed="$(bash "$repo_root/ci/scripts/mirror-images.sh" pinned "$name")" || continue
      tag="${name%%@*}"
      queue "$(printf '%q ' bash -c 'docker image inspect "$1" >/dev/null 2>&1 || docker pull --quiet "$1" >/dev/null' \
        _ "${tag%:*}@${listed##*@}")"
    done
    (( ${#parallel_queue[@]} == 0 )) || run_queued "source pull" || true
  fi
}

load_pinned_images() {
  local pinned name tag listed digest source node alloy_tag=""
  local -A digests=() missing=()
  local nodes=() values=("$charts_dir"/{common,metrics,traces,logs}/values.yaml)
  if [[ $layout == full ]]; then
    values+=("$charts_dir/grafana/values.yaml")
  else
    alloy_tag=$(awk '$1 == "alloy:" && $2 ~ /@sha256:/ { sub(/@.*/, "", $2); print $2 }' \
      "$charts_dir/logs/values.yaml")
    [[ -n $alloy_tag ]] || { log 'Missing pinned Alloy image'; return 1; }
  fi
  # repo:tag@sha256:<index>, exactly as the charts' values pin them.
  mapfile -t pinned < <(grep -hoE '[a-z0-9./-]+:[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}' \
    "${values[@]}" | sort -u)
  pull_pinned_images
  for name in "${pinned[@]}"; do
    tag="${name%%@*}"
    if ! listed="$(bash "$repo_root/ci/scripts/mirror-images.sh" pinned "$name")"; then
      echo "::warning::$name is not listed in ci/mirrored-images.txt; the kubelet pulls $tag itself"
      continue
    fi
    digest="${listed##*@}"
    if [[ -z "${SPACE_CI_IMAGE_MIRROR:-}" ]]; then
      source="${tag%:*}@$digest"
      if docker image inspect "$source" >/dev/null 2>&1 || docker pull --quiet "$source" >/dev/null; then
        docker tag "$source" "$tag"
      fi
    fi
    if docker image inspect "$tag" >/dev/null 2>&1; then
      digests[$tag]="$digest"
    else
      echo "::warning::Could not pull $tag at $digest; the kubelet pulls it itself"
    fi
  done
  # Alloy remains on every node. CI pins the other backends to the infra node;
  # the full layout leaves placement unconstrained. `kind load` cannot tell
  # that a node already has an image when
  # Docker uses the containerd image store, so ask each node's containerd
  # which digest the tag names and load only what is absent or different.
  # The pinned images are Docker Hub's, which containerd names under docker.io.
  mapfile -t nodes < <(kind get nodes --name "$cluster" 2>/dev/null)
  if [[ $layout == ci && " ${nodes[*]} " != *" $infra_node "* ]]; then
    log "Infra node $infra_node does not belong to Kind cluster $cluster"
    return 1
  fi
  for node in "${nodes[@]}"; do
    for tag in "${!digests[@]}"; do
      if [[ $layout == ci && $node != "$infra_node" && $tag != "$alloy_tag" ]]; then
        continue
      fi
      [[ "$(docker exec "$node" ctr -n k8s.io images ls "name==docker.io/$tag" 2>/dev/null |
        awk 'NR == 2 { print $3 }')" == "${digests[$tag]}" ]] || missing[$tag]+="$node,"
    done
  done
  for tag in "${!missing[@]}"; do
    queue "$(printf '%q ' kind load docker-image --name "$cluster" --nodes "${missing[$tag]%,}" "$tag")" \
      "|| echo $(printf '%q' "::warning::Could not load $tag into kind; the kubelets pull it")"
  done
  (( ${#parallel_queue[@]} == 0 )) || run_queued "image load" || true
}

plan=$(python3 "$kind_dir/scripts/telemetry_config.py" json)
field() { python3 -c 'import json,sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1" <<<"$plan"; }
source "$kind_dir/lib/release.sh"
cluster=$(field kind_cluster)
layout=$(field observability_layout)
if (( pull_only )); then
  if [[ $(field log_route) == alloy && $(field install_observability) == True ]]; then
    pull_pinned_images
  fi
  exit 0
fi
control_plane=$cluster-control-plane
context=kind-$cluster
kube=(kubectl --context "$context")
guard_cluster
configure_placement() {
  backend_scheduling=()
  if [[ $layout == ci ]]; then
    infra_node=$("${kube[@]}" get nodes -l space.pplx.net/node-pool=infra \
      -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}')
    if [[ -z $infra_node || $infra_node == *$'\n'* ]]; then
      log 'CI layout requires exactly one infra node'
      exit 1
    fi
    backend_scheduling=(--set-string 'scheduling.nodeSelector.space\.pplx\.net/node-pool=infra')
  fi
}

# The fixture can populate containerd before its packaged charts arrive.
# Never create a namespace, run Helm or change an existing release here.
if [[ ${1:-} == --load-only ]]; then
  if [[ $(field log_route) == alloy && $(field install_observability) == True ]]; then
    configure_placement
    load_pinned_images
  fi
  exit 0
fi
python3 "$kind_dir/scripts/datadog_backend.py" guard-owner
# Refuse an unrelated log namespace/release before installing any receiver.
bash "$kind_dir/logs/local.sh" preflight

if [[ $(field log_route) != alloy ]]; then
  # A missing owned log namespace is a no-op, not permission to create one.
  bash "$kind_dir/logs/local.sh" pause
  log 'native profile: owned Alloy paused; backends and data retained'
elif [[ $(field install_observability) == True ]]; then
  configure_placement
  if [[ ${1:-} != --install-only ]]; then
    load_pinned_images
  fi
  signals=$(python3 -c 'import json,sys; print("\n".join(json.load(sys.stdin)["local_signals"]))' <<<"$plan")
  grafana=(--set datasources.prometheus.enabled=false --set datasources.tempo.enabled=false)
  # The metrics and traces receivers and the logs backend are each their own
  # chart in their own namespace, and none reads another, so they install at
  # once. Logs, the slowest (Loki's rollout and then Alloy's on every node),
  # waited about 11 s for the other two in Kind CI. Grafana, whose datasources
  # name them, follows them.
  while IFS= read -r signal; do
    [[ -n $signal ]] || continue
    queue "$(printf '%q ' bash "$kind_dir/$signal/local.sh" up "${backend_scheduling[@]}")"
    if [[ $signal == metrics ]]; then datasource=prometheus; else datasource=tempo; fi
    grafana+=(--set "datasources.$datasource.enabled=true")
  done <<<"$signals"
  queue "$(printf '%q ' bash "$kind_dir/logs/local.sh" up "${backend_scheduling[@]}")"
  run_queued "release"
  # External OTLP ingestion URLs are not Prometheus/Tempo query URLs.
  if [[ $layout == full ]]; then
    bash "$kind_dir/grafana/local.sh" up "${grafana[@]}"
  fi
  log "OSS profile: required local receivers and Alloy/Loki ready (layout=$layout)"
else
  # External metrics/traces do not supply a log backend. Require the explicit
  # owned local log route before allowing producers to change profile.
  bash "$kind_dir/logs/local.sh" check
  # Fixed node-side addresses no longer require endpoint discovery. Reuse-only
  # mode still requires each implicit local receiver at its configured address;
  # the legacy host-only override does not replace application receivers.
  python3 - "$kind_dir/scripts" "$plan" <<'PY'
import json, subprocess, sys
sys.path.insert(0, sys.argv[1])
from telemetry_config import NODE_COLLECTORS
config = json.loads(sys.argv[2])
scope = ["kubectl", "--context", f"kind-{config['kind_cluster']}"]
for signal in config["local_signals"]:
    namespace = f"space-{signal}"
    owner = subprocess.check_output(
        [*scope, "get", "namespace", namespace, "-o", "jsonpath={.metadata.labels.space-local-owner}"],
        text=True,
    ).strip()
    address = subprocess.check_output(
        [*scope, "-n", namespace, "get", "svc", "collector", "-o", "jsonpath={.spec.clusterIP}"],
        text=True,
    ).strip()
    if owner != signal or address != NODE_COLLECTORS[signal]:
        sys.exit(f"Refusing unowned or incorrectly addressed local {signal} receiver")
PY
  bash "$kind_dir/logs/local.sh" resume
  log 'OSS profile: existing receivers and owned local Alloy/Loki reused'
fi
