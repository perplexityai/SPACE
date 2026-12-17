#!/usr/bin/env bash
# Regression test for the refusals of scripts/admin/drain_pin_pod.sh.
#
# The script's `pin` writes to a production database, and its `down` is the
# step that removes the pod holding the database credential. A stub kubectl on
# PATH stands in for the cluster: it runs each `exec` locally, with the pod's
# /work/out mapped to a temporary directory and the pin tool replaced by a stub
# that records its arguments, so the script's own in-pod allowlist lookup runs
# unchanged. Checked here:
#
#   * `pin` refuses (exit 3, saying so) and never runs the tool when no
#     allowlist in the pod has the given sha256, including when the pod holds
#     none at all;
#   * the sha256 that `dry-run` prints is the one `pin` accepts, and `pin`
#     hands the tool exactly that allowlist and passes its exit status on;
#   * `pin` passes the allowlist's row count as --batch-size, so a list
#     longer than the tool's default batch applies, and refuses by name one
#     longer than the tool's ceiling without running the tool;
#   * `pin` keeps a local journal only when the copy out of the pod matches,
#     and otherwise exits 4 with the command that fetches it;
#   * `down` reports the pod gone only when a lookup succeeds and finds none;
#   * the script refuses to keep its env file and outputs in a git checkout,
#     and refuses to start without its required settings, before any kubectl
#     call.
set -euo pipefail
# A caller's BASH_ENV would be sourced by every bash the script starts, and
# can put another kubectl ahead of the stub on PATH.
unset BASH_ENV ENV

TEST_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="${TEST_DIR}/../admin/drain_pin_pod.sh"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

FAILURES=0
fail() { printf 'FAIL: %s\n' "$*" >&2; FAILURES=$((FAILURES + 1)); }
pass() { printf 'ok: %s\n' "$*"; }

NODE="00000000-0000-4000-8000-000000000001"
STUB_BIN="${WORK_DIR}/bin"
POD_WORK="${WORK_DIR}/pod"
RUN_DIR="${WORK_DIR}/run"
CALLS="${WORK_DIR}/kubectl.calls"
TOOL_CALLS="${WORK_DIR}/tool.calls"
mkdir -p "${STUB_BIN}" "${POD_WORK}/out" "${POD_WORK}/bin" "${RUN_DIR}"

cat > "${POD_WORK}/bin/drain_pin_tool" <<'EOF'
#!/usr/bin/env bash
# Stub pin tool: a dry run writes an allowlist of STUB_ROWS rows (default 1);
# a pin refuses, as the tool does, more rows than --batch-size (default 64),
# and otherwise writes a journal. Every run exits STUB_TOOL_RC (default 2).
printf '%s\n' "$*" >> "${STUB_TOOL_CALLS}"
mode=$1 batch=64 allowlist="" journal=""
while [ $# -gt 0 ]; do
  case "$1" in
    --allowlist-out)
      { echo '# drain_pin_tool allowlist v2'; for ((r = 0; r < ${STUB_ROWS:-1}; r++)); do echo "row-$r,proof"; done; } > "$2" ;;
    --allowlist) allowlist=$2 ;;
    --journal) journal=$2 ;;
    --batch-size) batch=$2 ;;
  esac
  shift
done
if [ "${mode}" = pin ]; then
  rows=$(awk 'NR > 1 && NF { n++ } END { print n + 0 }' "${allowlist}")
  if [ "${rows}" -gt "${batch}" ]; then
    echo "allowlist has ${rows} rows; batch limit is ${batch} (max 256)" >&2
    exit 1
  fi
  echo '{"phase":"after"}' > "${journal}"
fi
exit "${STUB_TOOL_RC:-2}"
EOF

cat > "${STUB_BIN}/kubectl" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "${STUB_CALLS}"
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  if [ "${args[i]}" = exec ]; then
    for ((j = i; j < ${#args[@]}; j++)); do [ "${args[j]}" = -- ] && break; done
    cmd=()
    for a in "${args[@]:j+1}"; do cmd+=("${a//\/work\//${STUB_POD_WORK}/}"); done
    # A journal copy that fails, or that ends early with a success status.
    if [ "${cmd[0]}" = cat ] && [[ "${cmd[1]}" == *.jsonl ]]; then
      case "${STUB_JOURNAL_COPY:-}" in
        fail) echo "error: stream closed" >&2; exit 1 ;;
        partial) head -c 3 "${cmd[1]}"; exit 0 ;;
      esac
    fi
    # Every argument is mapped, so the in-pod lookup's script text is too.
    exec "${cmd[@]}"
  fi
done
case " $* " in
  *" delete "*) exit 0 ;;
  *"--ignore-not-found -o name"*)
    case "${STUB_POD_STATE}" in
      gone) exit 0 ;;
      present) echo pod/drain-pin-tool; exit 0 ;;
      *) echo "the server is unreachable" >&2; exit 1 ;;
    esac ;;
  *'containerStatuses[?(@.name=="run")].ready'*) echo true; exit 0 ;;
esac
echo "stub kubectl: unexpected call: $*" >&2
exit 1
EOF
chmod +x "${STUB_BIN}/kubectl" "${POD_WORK}/bin/drain_pin_tool"

export STUB_CALLS="${CALLS}" STUB_TOOL_CALLS="${TOOL_CALLS}" STUB_POD_WORK="${POD_WORK}"
export PATH="${STUB_BIN}:${PATH}"
export PINPOD_DIR="${RUN_DIR}"
export PINPOD_CONTEXT=example-context PINPOD_NAMESPACE=example-ns
export PINPOD_SECRET=example-db PINPOD_SECRET_KEY=url
export PINPOD_NODE_SELECTOR=example.com/pool=tools
export PINPOD_COMMIT=0123456789abcdef0123456789abcdef01234567

pinpod() { "${SCRIPT}" "$@" > "${WORK_DIR}/stdout" 2> "${WORK_DIR}/stderr" && rc=0 || rc=$?; }
tool_ran() { [ -s "${TOOL_CALLS}" ]; }
reset() { : > "${CALLS}"; : > "${TOOL_CALLS}"; }

OTHER_SHA=$(printf 'other' | sha256sum | cut -d' ' -f1)
REFUSAL="no allowlist in the pod for ${NODE} has sha256 ${OTHER_SHA}; refusing"
refused() { grep -qxF "${REFUSAL}" "${WORK_DIR}/stderr"; }
# Runs a dry run writing `rows` rows; sets dry_sha to the sha256 it printed.
dry_run_rows() {
  STUB_ROWS=$1 pinpod dry-run "${NODE}"
  dry_sha=$(sed -n 's/^allowlist sha256 \([0-9a-f]\{64\}\) .*/\1/p' "${WORK_DIR}/stdout")
}

reset
pinpod pin "${NODE}" "${OTHER_SHA}"
if [ "${rc}" -eq 3 ] && ! tool_ran && refused; then
  pass "pin with no allowlist in the pod refuses with exit 3"
else
  fail "pin with no allowlist in the pod: exit ${rc}, tool ran: $(cat "${TOOL_CALLS}")"
fi

reset
pinpod dry-run "${NODE}"
dry_sha=$(sed -n 's/^allowlist sha256 \([0-9a-f]\{64\}\) .*/\1/p' "${WORK_DIR}/stdout")
if [ "${rc}" -eq 2 ] && [ -n "${dry_sha}" ]; then
  pass "dry-run passes the tool's exit status on and prints the allowlist sha256"
else
  fail "dry-run: exit ${rc}, output: $(cat "${WORK_DIR}/stdout")"
fi

reset
pinpod pin "${NODE}" "${OTHER_SHA}"
if [ "${rc}" -eq 3 ] && ! tool_ran && refused; then
  pass "pin with a sha256 no allowlist in the pod has refuses with exit 3"
else
  fail "pin with a non-matching sha256: exit ${rc}, tool ran: $(cat "${TOOL_CALLS}"), stderr: $(cat "${WORK_DIR}/stderr")"
fi

reset
pinpod pin "${NODE}" "${dry_sha}"
pin_call=$(grep '^pin ' "${TOOL_CALLS}" || true)
if [ "${rc}" -eq 2 ] && [[ "${pin_call}" == "pin --apply --node-id ${NODE} --allowlist ${POD_WORK}/out/${NODE}.allowlist."*".csv --journal "* ]]; then
  pass "pin with the dry run's sha256 runs the tool on that allowlist"
else
  fail "pin with the dry run's sha256: exit ${rc}, tool call: ${pin_call}"
fi

# The local journal path of the pin run that just ended, from its output line.
run_journal() { sed -n 's|^output: \(.*\)\.out / \.err$|\1.journal.jsonl|p' "${WORK_DIR}/stdout"; }

reset
dry_run_rows 65
pinpod pin "${NODE}" "${dry_sha}"
pin_call=$(grep '^pin ' "${TOOL_CALLS}" || true)
if [ "${rc}" -eq 2 ] && [[ "${pin_call}" == *" --batch-size 65" ]]; then
  pass "pin of a 65-row allowlist passes --batch-size 65 and the tool applies it"
else
  fail "pin of a 65-row allowlist: exit ${rc}, tool call: ${pin_call}, stderr: $(cat "${WORK_DIR}/stderr")"
fi

reset
dry_run_rows 257
pinpod pin "${NODE}" "${dry_sha}"
if [ "${rc}" -eq 3 ] && ! grep -q '^pin ' "${TOOL_CALLS}" &&
  grep -q "has 257 rows, more than the 256 the tool applies in one run; refusing" "${WORK_DIR}/stderr"; then
  pass "pin of a 257-row allowlist refuses by name without running the tool"
else
  fail "pin of a 257-row allowlist: exit ${rc}, tool calls: $(cat "${TOOL_CALLS}"), stderr: $(cat "${WORK_DIR}/stderr")"
fi

reset
dry_run_rows 1
STUB_TOOL_RC=0 pinpod pin "${NODE}" "${dry_sha}"
copied=$(sed -n 's/^journal: //p' "${WORK_DIR}/stdout")
if [ "${rc}" -eq 0 ] && [ -n "${copied}" ] && [ "${copied}" = "$(run_journal)" ] &&
  [ "$(cat "${copied}")" = '{"phase":"after"}' ]; then
  pass "pin copies the journal out of the pod whole"
else
  fail "pin journal copy: exit ${rc}, stdout: $(cat "${WORK_DIR}/stdout")"
fi

for copy in fail partial; do
  reset
  sleep 1 # a new second, so this run's journal path is its own
  STUB_TOOL_RC=0 STUB_JOURNAL_COPY=${copy} pinpod pin "${NODE}" "${dry_sha}"
  local_copy=$(run_journal)
  if [ "${rc}" -eq 4 ] && [ -n "${local_copy}" ] && [ ! -e "${local_copy}" ] && [ ! -e "${local_copy}.tmp" ] &&
    grep -q "could not copy the journal .* out of the pod (the tool exited 0)" "${WORK_DIR}/stderr" &&
    grep -qE "^  kubectl --context example-context .* exec drain-pin-tool -c run -- cat /work/out/${NODE}\.journal\..*\.jsonl > " "${WORK_DIR}/stderr"; then
    pass "a ${copy} journal copy exits 4 with the command that fetches it, leaving no local file"
  else
    fail "a ${copy} journal copy: exit ${rc}, local copy ${local_copy}, stderr: $(cat "${WORK_DIR}/stderr")"
  fi
done

for state in unreachable present gone; do
  reset
  STUB_POD_STATE=${state} pinpod down
  said_gone=$(grep -c '^pod gone$' "${WORK_DIR}/stdout" || true)
  if { [ "${state}" = gone ] && [ "${rc}" -eq 0 ] && [ "${said_gone}" -eq 1 ]; } ||
    { [ "${state}" != gone ] && [ "${rc}" -eq 1 ] && [ "${said_gone}" -eq 0 ]; }; then
    pass "down with the pod ${state}: exit ${rc}"
  else
    fail "down with the pod ${state}: exit ${rc}, said gone: ${said_gone}"
  fi
done

reset
git init -q "${WORK_DIR}/checkout"
PINPOD_DIR="${WORK_DIR}/checkout" pinpod manifest
if [ "${rc}" -eq 2 ] && [ ! -s "${CALLS}" ]; then
  pass "a PINPOD_DIR inside a git checkout is refused"
else
  fail "a PINPOD_DIR inside a git checkout: exit ${rc}"
fi

reset
PINPOD_SECRET='' pinpod down
if [ "${rc}" -ne 0 ] && [ ! -s "${CALLS}" ]; then
  pass "a missing required setting is refused before any kubectl call"
else
  fail "a missing required setting: exit ${rc}, calls: $(cat "${CALLS}")"
fi

if [[ "${FAILURES}" -ne 0 ]]; then
  printf '\n%d check(s) failed.\n' "${FAILURES}" >&2
  exit 1
fi

printf '\nAll checks passed.\n'
