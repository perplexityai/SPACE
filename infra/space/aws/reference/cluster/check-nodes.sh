#!/usr/bin/env bash
# Wait until every EKS node pool reported by the reference cluster Terraform
# root has its desired number of Ready nodes. Writes cluster_name to
# GITHUB_OUTPUT when running under GitHub Actions.
set -euo pipefail

: "${AWS_REGION:?AWS_REGION must be set}"

cluster="$(terraform output -raw cluster_name)"
if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
  echo "cluster_name=${cluster}" >>"${GITHUB_OUTPUT}"
fi

aws eks update-kubeconfig --region "${AWS_REGION}" --name "${cluster}"

# Pool names from Terraform, sizes from EKS: a plan with nothing to
# change doesn't refresh state, so a resize done through the EKS API
# would otherwise be read stale. Each call is its own assignment, so
# a failure stops the step instead of dropping a pool from the check.
pools="$(terraform output -json node_pool_sizes | jq -r 'keys[]')"
if [[ -z "${pools}" ]]; then
  echo "::error::The cluster root reports no node pools"
  exit 1
fi

sizes='{}'
for pool in ${pools}; do
  size="$(aws eks describe-nodegroup --region "${AWS_REGION}" --cluster-name "${cluster}" --nodegroup-name "${pool}" \
    --query nodegroup.scalingConfig.desiredSize --output text)"
  sizes="$(jq -c --arg pool "${pool}" --argjson size "${size}" '. + {($pool): $size}' <<<"${sizes}")"
done

# Twenty minutes: a metal node scaled up by a size change can still be
# booting when the apply returns.
deadline=$((SECONDS + 1200))
while :; do
  pending=()
  for pool in $(jq -r 'keys[]' <<<"${sizes}"); do
    want="$(jq -r --arg pool "${pool}" '.[$pool]' <<<"${sizes}")"
    # A failed query is a pool not known to be Ready yet, not a
    # reason to stop waiting.
    if ! ready="$(kubectl get nodes -l "space.pplx.net/node-pool=${pool}" -o json |
      jq '[.items[] | select(any(.status.conditions // [] | .[]; .type == "Ready" and .status == "True"))] | length')"; then
      pending+=("${pool}: query failed")
      continue
    fi
    if [[ "${ready}" != "${want}" ]]; then
      pending+=("${pool}: ${ready} of ${want} Ready")
    fi
  done
  if [[ "${#pending[@]}" -eq 0 ]]; then
    break
  fi
  if (( SECONDS >= deadline )); then
    printf '::error::Node pools not Ready after 20 minutes: %s\n' "${pending[*]}"
    kubectl get nodes -L space.pplx.net/node-pool -o wide
    exit 1
  fi
  sleep 15
done

kubectl get nodes -L space.pplx.net/node-pool -o wide
