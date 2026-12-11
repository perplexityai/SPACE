#!/usr/bin/env bash
# host-udev-mask.sh — mask the host's udev rules that run LVM's pvscan or md
# RAID's mdadm on new block devices.
#
# SPACE presents sandbox disks to the host as loop and device-mapper devices
# and uses neither LVM nor md RAID. Kind nodes share the host's kernel, so the
# host's udev rules see those devices too. Each matching rule is masked with a
# /dev/null link of the same name in /etc/udev/rules.d, then udev reloads.
#
# Refuses, changing nothing, when the host has any LVM or md RAID device or
# member, which the mask would stop activating automatically, or when a rule in
# /etc/udev/rules.d itself runs either tool. Run it before SPACE creates
# sandbox disks, which can carry those signatures too. Rerunning changes
# nothing.
#
# Usage:
#   sudo bash infra/space/kind/scripts/host-udev-mask.sh
#   bash infra/space/kind/scripts/host-udev-mask.sh --check
#
# --check changes nothing: it lists each matching rule udev would run and
# exits 1 if there is one it can read. Otherwise it exits 4 when a rule, a rule
# directory or a directory above one is unreadable, as root-only netplan rules
# are to other users; an unreadable directory hides every lower one, masks
# included. Rerun it as root to check those.
#
# Both modes exit 3 unless a udev daemon is visible here and each rule
# directory, with any mount inside it, resolves to the same filesystem and path
# in its mount table as in this process's, which does not hold inside most
# containers: the rules that apply are then another host's or another mount
# namespace's, which this cannot read. Run the script on the host whose kernel
# runs SPACE.
set -euo pipefail

# Test hook: --check --test-root DIR reads the rule directories under a scratch
# DIR and skips the udev daemon check, which reads the real /proc. It is an
# argument, not an environment variable, so a caller's environment cannot
# point a real check at a scratch tree.
root=""
if [[ "${1:-}" == --check && "${2:-}" == --test-root && $# -eq 3 ]]; then
  root="$3"
elif (( $# > 1 )) || [[ -n "${1:-}" && "$1" != --check ]]; then
  printf 'usage: %s [--check]\n' "${0##*/}" >&2
  exit 2
fi

# udev reads each rule name from the first of these directories that has it.
dirs=("$root/etc/udev/rules.d" "$root/run/udev/rules.d" "$root/usr/local/lib/udev/rules.d" "$root/usr/lib/udev/rules.d" "$root/lib/udev/rules.d")

# Exits 0 when a rule runs pvscan or mdadm, 1 when none does, and 2 when the
# file cannot be read. As udev reads a rules file, comment lines are dropped
# first, even inside a continuation, then a line ending in a backslash is
# joined with the next.
runs_scanner() {
  awk '
    function check() {
      if (line ~ /pvscan|mdadm/) found = 1
      line = ""
    }
    { sub(/^[ \t]+/, ""); sub(/[ \t]+$/, "") }
    /^#/ { next }
    { if (sub(/\\$/, "")) { line = line $0; next } line = line $0; check() }
    END { check(); exit !found }
  ' "$1"
}

# Lets the kernel resolve a path, symlinks and .. included. Exits 0 when it
# finds something there, 1 when it fails with ENOENT or ENOTDIR, and 2 on any
# other failure, such as a directory on the way that only root can search.
resolve() {
  local err
  err="$(LC_ALL=C stat -L -- "$1" 2>&1 >/dev/null)" && return 0
  case "$err" in
    *": No such file or directory" | *": Not a directory") return 1 ;;
  esac
  return 2
}

# Prints each rule udev would run that calls either tool. Names a rule or rule
# directory that cannot be read, so an unreadable path is never taken for a
# missing one, and then returns 4. It keeps going past an unreadable rule but
# stops at an unreadable directory, which could hold masks for every rule
# below it.
active_rules() {
  local dir rule name status unreadable=0
  local -A seen=()
  for dir in "${dirs[@]}"; do
    status=0
    resolve "$dir" || status=$?
    (( status != 1 )) || continue
    if (( status == 2 )); then
      echo "Cannot read $dir; rerun as root." >&2
      unreadable=1
      break
    fi
    [[ -d "$dir" ]] || continue
    if [[ ! -r "$dir" || ! -x "$dir" ]]; then
      echo "Cannot read $dir; rerun as root." >&2
      unreadable=1
      break
    fi
    for rule in "$dir"/*.rules; do
      [[ -e "$rule" || -L "$rule" ]] || continue
      name="${rule##*/}"
      [[ -z "${seen[$name]:-}" ]] || continue
      seen[$name]=1
      # udev lets a dangling link override a rule of the same name below it
      # and reads nothing from it, so it runs nothing, as a mask does. A link
      # whose target cannot be checked counts as unreadable below.
      status=0
      resolve "$rule" || status=$?
      (( status != 1 )) || continue
      status=0
      runs_scanner "$rule" 2>/dev/null || status=$?
      case "$status" in
        0) printf '%s\n' "$rule" ;;
        1) ;;
        *) echo "Cannot read $rule; rerun as root." >&2; unreadable=1 ;;
      esac
    done
  done
  (( unreadable == 0 )) || return 4
}

# For each rule directory, the filesystem (major:minor) and the normalized path
# within it that a mount table on stdin resolves it to (the topmost, longest
# mount wins), plus every mount inside it, such as a bind over one rule file.
rule_tree() {
  awk -v dirs="${dirs[*]}" '
    function norm(p) { gsub(/\/+/, "/", p); if (p != "/") sub(/\/$/, "", p); return p }
    { mp[NR] = $5; dev[NR] = $3; root[NR] = $4 }
    END {
      n = split(dirs, d, " ")
      for (i = 1; i <= n; i++) {
        best = 0; bestlen = -1
        for (j = 1; j <= NR; j++) {
          prefix = (mp[j] == "/") ? "/" : mp[j] "/"
          if ((d[i] == mp[j] || index(d[i], prefix) == 1) && length(mp[j]) >= bestlen) {
            best = j; bestlen = length(mp[j])
          }
          if (index(mp[j], d[i] "/") == 1) print d[i], substr(mp[j], length(d[i]) + 1), dev[j], norm(root[j])
        }
        print d[i], "-", dev[best], norm(root[best] "/" substr(d[i], bestlen + 1))
      }
    }' | sort
}

# Exits 0 when a visible udev daemon resolves every rule directory as this
# process does. Others, such as a container's own udevd or a worker that has
# just exited, are skipped rather than taken for the host's.
same_rules_as_udevd() {
  local comm pid ours
  ours="$(rule_tree </proc/self/mountinfo)"
  for comm in /proc/[0-9]*/comm; do
    grep -q -s -x -E 'systemd-udevd|udevd' "$comm" || continue
    pid="${comm#/proc/}"; pid="${pid%/comm}"
    [[ -r "/proc/$pid/mountinfo" ]] || continue
    [[ "$(rule_tree <"/proc/$pid/mountinfo")" == "$ours" ]] && return 0
  done
  return 1
}

if [[ -z "$root" ]] && ! same_rules_as_udevd; then
  echo "No udev daemon reading these rule directories is visible here, so the rules that apply are another host's or mount namespace's; run this on the host whose kernel runs SPACE." >&2
  exit 3
fi

scan_rc=0
listing="$(active_rules)" || scan_rc=$?
mapfile -t rules <<<"$listing"
[[ -n "$listing" ]] || rules=()
if [[ "${1:-}" == --check ]]; then
  if (( ${#rules[@]} > 0 )); then
    echo "udev runs pvscan or mdadm on new block devices through:" >&2
    printf '%s\n' "${rules[@]}" >&2
    exit 1
  fi
  exit "$scan_rc"
fi
(( scan_rc == 0 )) || exit "$scan_rc"

[[ "$EUID" -eq 0 ]] || { echo "Run as root to mask the rules, or pass --check." >&2; exit 1; }
inventory="$(lsblk -n -P -o NAME,TYPE,FSTYPE)" \
  || { echo "lsblk failed, so this cannot tell whether the host uses LVM or md RAID." >&2; exit 1; }
storage="$(awk '
  { split($0, f, "\"") }
  (f[4] ~ /^(lvm|linear|md|raid[0-9]+)$/ || f[6] ~ /^(LVM2_member|linux_raid_member)$/) && !seen[f[2]]++ { printf "%s ", f[2] }
' <<<"$inventory")"
if [[ -n "$storage" ]]; then
  echo "This host has LVM or md RAID devices or members: ${storage% }. Run SPACE in a dedicated VM instead, or, if they are SPACE sandbox disks, rerun once they are gone." >&2
  exit 1
fi

for rule in "${rules[@]}"; do
  if [[ "$rule" == /etc/udev/rules.d/* ]]; then
    echo "$rule is a local rule that runs pvscan or mdadm; remove or change it, then rerun." >&2
    exit 1
  fi
done
for rule in "${rules[@]}"; do
  ln -s /dev/null "/etc/udev/rules.d/${rule##*/}"
done
udevadm control --reload
