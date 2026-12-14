#!/usr/bin/env bash
# Exercise host-udev-mask.sh --check on scratch rule trees (--test-root)
# and the bring-up's kind_stack_assert_host_udev with the check and sudo
# stubbed; never touch the host's udev rules.
#   1. --check exits 0 when every rule that runs pvscan or mdadm is masked and
#      1 when one it can read is active, comment lines and continued lines
#      read as udev reads them.
#   2. As a user other than root: an unreadable rule exits 4 unless a rule it
#      can read is active (1); an unreadable rule directory, or a directory
#      above one, stops the scan there and exits 4, so masks it may hold never
#      read as missing, including behind a symlink into a directory only root
#      can search; an active rule above it still exits 1, and a link to a path
#      that does not exist reads as missing.
#   3. The bring-up passes 0 and refuses 1, even with
#      SPACE_KIND_HOST_UDEV_CHECKED=1. With passwordless sudo it reruns 3 and
#      4 as root and takes that result; a sudo that refuses the command leaves
#      the status as it was. It accepts the variable for 3, and for 4 only
#      when it could not rerun the check as root.
# shellcheck disable=SC2016  # udev rule text and bash -c bodies are literal
set -euo pipefail
if [[ "$(uname -s)" != Linux ]]; then
    echo "skip: host-udev-mask.sh and the bring-up check run on Linux only" >&2
    exit 0
fi
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
script="$repo_root/infra/space/kind/scripts/host-udev-mask.sh"
work="$(mktemp -d)"
trap 'chmod -R u+rwx "$work" 2>/dev/null || true; rm -rf "$work"' EXIT
status=0
fail() { printf 'FAIL: %s\n' "$*" >&2; status=1; }

# Root reads every file, and CI runs this as root: rerun the whole test as
# nobody first, so the unreadable-path cases run there too.
if (( EUID == 0 )); then
    setpriv --reuid=65534 --regid=65534 --clear-groups -- \
        env -u TMPDIR bash "$repo_root/scripts/tests/test-kind-host-udev.sh" \
        || fail "the rerun as nobody failed"
fi

check() {
    local rc=0
    bash "$script" --check --test-root "$1" >/dev/null 2>&1 || rc=$?
    printf '%s' "$rc"
}
tree() {
    local root="$work/tree-$1"
    mkdir -p "$root/etc/udev/rules.d" "$root/run/udev/rules.d" "$root/usr/lib/udev/rules.d"
    printf '%s' "$root"
}
expect() { # <want> <root> <case>
    local got
    got="$(check "$2")"
    [[ "$got" == "$1" ]] || fail "$3: --check exited $got, want $1"
}
lvm='ACTION=="add", RUN+="/usr/sbin/lvm pvscan --cache $devnode"'

# 1. Masked, active, comments and continued lines.
root="$(tree masked)"
printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
ln -s /dev/null "$root/etc/udev/rules.d/69-lvm.rules"
expect 0 "$root" "masked vendor rule"
root="$(tree active)"
printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
expect 1 "$root" "active vendor rule"
root="$(tree continued)"
printf 'SUBSYSTEM=="block", RUN+="/sbin/mdadm \\\n# a comment inside the continuation\n --incremental $devnode"\n' \
    >"$root/usr/lib/udev/rules.d/64-md.rules"
expect 1 "$root" "mdadm call continued across a comment line"
root="$(tree comment)"
printf '# pvscan used to run here \\\nSUBSYSTEM=="block", ENV{X}="1"\n' >"$root/usr/lib/udev/rules.d/62-comment.rules"
expect 0 "$root" "pvscan only in a comment ending in a backslash"
root="$(tree dangling-rule)"
printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
ln -s /dev/null "$root/etc/udev/rules.d/69-lvm.rules"
ln -s "$root/absent.rules" "$root/etc/udev/rules.d/99-stale.rules"
expect 0 "$root" "masked vendor rule beside a dangling rule link"
root="$(tree dangling-rule-same-name)"
printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
ln -s "$root/absent.rules" "$root/etc/udev/rules.d/69-lvm.rules"
expect 0 "$root" "vendor rule overridden by a dangling link of the same name, as udev does"
rc=0
bash "$script" --test-root "$root" >/dev/null 2>&1 || rc=$?
[[ "$rc" == 2 ]] || fail "--test-root without --check: exited $rc, want 2 (usage)"

# 2. Unreadable paths; root reads every file, so these need another user.
if (( EUID != 0 )); then
    root="$(tree netplan)"
    printf 'SUBSYSTEM=="net", NAME="eth0"\n' >"$root/run/udev/rules.d/90-netplan.rules"
    chmod 000 "$root/run/udev/rules.d/90-netplan.rules"
    expect 4 "$root" "root-only netplan rule"
    printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
    expect 1 "$root" "active vendor rule beside an unreadable rule"
    root="$(tree hidden-dir)"
    printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
    ln -s /dev/null "$root/etc/udev/rules.d/69-lvm.rules"
    chmod 000 "$root/etc/udev/rules.d"
    expect 4 "$root" "unreadable /etc/udev/rules.d over a masked rule"
    root="$(tree hidden-parent)"
    printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
    ln -s /dev/null "$root/etc/udev/rules.d/69-lvm.rules"
    chmod 000 "$root/etc/udev"
    expect 4 "$root" "untraversable /etc/udev over a masked rule"
    root="$(tree active-above)"
    printf '%s\n' "$lvm" >"$root/etc/udev/rules.d/70-local.rules"
    chmod 000 "$root/run/udev/rules.d"
    expect 1 "$root" "active local rule above an unreadable directory"
    root="$(tree linked-dir)"
    printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
    mkdir -p "$root/private/rules.d"
    ln -s /dev/null "$root/private/rules.d/69-lvm.rules"
    rmdir "$root/etc/udev/rules.d"
    ln -s "$root/private/rules.d" "$root/etc/udev/rules.d"
    chmod 000 "$root/private"
    expect 4 "$root" "/etc/udev/rules.d linked into a root-only directory over a masked rule"
    root="$(tree linked-parent)"
    printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
    mkdir -p "$root/private"
    mv "$root/etc/udev" "$root/private/udev"
    ln -s /dev/null "$root/private/udev/rules.d/69-lvm.rules"
    ln -s "$root/private/udev" "$root/etc/udev"
    chmod 000 "$root/private"
    expect 4 "$root" "/etc/udev linked into a root-only directory over a masked rule"
    root="$(tree linked-dotdot)"
    printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
    mkdir -p "$root/private" "$root/masks"
    ln -s /dev/null "$root/masks/69-lvm.rules"
    rmdir "$root/etc/udev/rules.d"
    ln -s "$root/private/../masks" "$root/etc/udev/rules.d"
    chmod 000 "$root/private"
    expect 4 "$root" "/etc/udev/rules.d linked through a root-only directory and .. over a masked rule"
    root="$(tree dangling)"
    printf '%s\n' "$lvm" >"$root/usr/lib/udev/rules.d/69-lvm.rules"
    rmdir "$root/etc/udev/rules.d"
    ln -s "$root/absent/rules.d" "$root/etc/udev/rules.d"
    expect 1 "$root" "active vendor rule below a dangling /etc/udev/rules.d link"
fi

# 3. The bring-up, against a stubbed check and sudo.
shadow="$work/shadow"
mkdir -p "$shadow/infra/space/kind/scripts" "$work/bin"
cat >"$shadow/infra/space/kind/scripts/host-udev-mask.sh" <<'EOF'
#!/usr/bin/env bash
[[ "$1" == --check ]] || exit 99
[[ "${STUB_AS_ROOT:-}" == 1 ]] && exit "${STUB_ROOT_RC:-0}"
exit "${STUB_RC:-0}"
EOF
cat >"$work/bin/sudo" <<'EOF'
#!/usr/bin/env bash
[[ "$1" == -n ]] && shift
case "${STUB_SUDO:-deny}" in
    run) STUB_AS_ROOT=1 exec "$@" ;;
    *) echo "sudo: a password is required" >&2; exit 1 ;;
esac
EOF
printf '#!/usr/bin/env bash\nexit 0\n' >"$work/bin/docker"
chmod +x "$work/bin/sudo" "$work/bin/docker"

bring_up() { # <want pass|refuse> <case> <env assignments...>
    local want="$1" name="$2" rc=0
    shift 2
    env -u SPACE_KIND_HOST_UDEV_CHECKED -u DOCKER_HOST "$@" PATH="$work/bin:$PATH" \
        bash -c 'source "$1/scripts/tests/lib/bootstrap-kind-stack.sh" >/dev/null 2>&1
                 REPO_ROOT="$2"
                 kind_stack_assert_host_udev' _ "$repo_root" "$shadow" >/dev/null 2>&1 || rc=$?
    case "$want:$rc" in
        pass:0 | refuse:[1-9]*) ;;
        *) fail "$name: bring-up exited $rc, want $want" ;;
    esac
}
attest=SPACE_KIND_HOST_UDEV_CHECKED=1
bring_up pass "masked" STUB_RC=0
bring_up refuse "active rule" STUB_RC=1
bring_up refuse "active rule, attested" STUB_RC=1 "$attest"
bring_up refuse "active rule, sudo would pass it" STUB_RC=1 STUB_SUDO=run STUB_ROOT_RC=0
bring_up refuse "host not visible" STUB_RC=3
bring_up pass "host not visible, attested" STUB_RC=3 "$attest"
bring_up refuse "remote Docker" STUB_RC=0 DOCKER_HOST=tcp://192.0.2.1:2376
bring_up pass "remote Docker, attested" STUB_RC=0 DOCKER_HOST=tcp://192.0.2.1:2376 "$attest"
if (( EUID != 0 )); then
    bring_up refuse "unreadable rule, no sudo" STUB_RC=4
    bring_up pass "unreadable rule, no sudo, attested" STUB_RC=4 "$attest"
    bring_up pass "unreadable rule, root rerun passes" STUB_RC=4 STUB_SUDO=run STUB_ROOT_RC=0
    bring_up refuse "unreadable rule, root rerun finds an active rule" STUB_RC=4 STUB_SUDO=run STUB_ROOT_RC=1 "$attest"
    bring_up refuse "unreadable rule, root rerun incomplete" STUB_RC=4 STUB_SUDO=run STUB_ROOT_RC=4 "$attest"
    bring_up pass "unreadable rule, root cannot run the check, attested" STUB_RC=4 STUB_SUDO=run STUB_ROOT_RC=127 "$attest"
    bring_up pass "udev daemon hidden from the user, root rerun passes" STUB_RC=3 STUB_SUDO=run STUB_ROOT_RC=0
    bring_up refuse "udev daemon hidden from the user, root rerun incomplete" STUB_RC=3 STUB_SUDO=run STUB_ROOT_RC=4 "$attest"
else
    bring_up refuse "incomplete root scan, attested" STUB_RC=4 STUB_SUDO=run STUB_ROOT_RC=0 "$attest"
fi

if (( status == 0 )); then
    echo "host-udev-mask tests passed"
fi
exit "$status"
