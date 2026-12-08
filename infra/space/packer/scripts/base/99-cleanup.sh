#!/usr/bin/env bash
# Final cleanup before image ships. Runs as root.
#
# Environment:
#   DISABLE_ROOT_SSH — "true" to fully disable root SSH, "false" for key-only break-glass
set -euo pipefail

# ── No LVM or md scan of sandbox block devices ───────────────────────────────
# SPACE uses neither LVM nor md RAID. Mask (/dev/null) vendor udev rules that
# run pvscan or mdadm, so those tools do not scan new loop and dm devices. This runs after every recipe's package installs; matching on
# content keeps a renamed rule masked. 03-packages.sh has already removed
# lvm2, so the usual rule names are masked too, keeping either tool masked if a
# later package brings it back. Any other same-named local rule fails the bake.
mask_rule() {
  local mask="/etc/udev/rules.d/$1"
  if [[ -L "$mask" && "$(readlink -- "$mask")" == /dev/null ]]; then
    return 0
  elif [[ -e "$mask" || -L "$mask" ]]; then
    echo "ERROR: $mask already overrides $1; reconcile it before masking" >&2
    exit 1
  fi
  ln -s /dev/null "$mask"
}
for rule in /usr/lib/udev/rules.d/*.rules; do
  # As udev reads a rules file: comment lines are dropped first, even inside a
  # continuation, then a line ending in a backslash is joined with the next.
  awk '
    function check() {
      if (line ~ /pvscan|mdadm/) found = 1
      line = ""
    }
    { sub(/^[ \t]+/, ""); sub(/[ \t]+$/, "") }
    /^#/ { next }
    { if (sub(/\\$/, "")) { line = line $0; next } line = line $0; check() }
    END { check(); exit !found }
  ' "$rule" || continue
  mask_rule "${rule##*/}"
done
for name in 64-md-raid-assembly.rules 65-md-incremental.rules 69-dm-lvm.rules; do
  mask_rule "$name"
done

# DHCP on all interfaces; the VPC assigns the address.
if [[ -d /etc/netplan ]]; then
  tee /etc/netplan/99-space.yaml > /dev/null <<'EOF'
network:
  version: 2
  ethernets:
    all-en:
      match:
        name: "en*"
      dhcp4: true
EOF
  rm -f /etc/netplan/50-cloud-init.yaml
fi

# SSH: key-only, no passwords.
sed -i 's/^#\?PasswordAuthentication.*/PasswordAuthentication no/' /etc/ssh/sshd_config
if [[ "${DISABLE_ROOT_SSH:-false}" == "true" ]]; then
  sed -i 's/^#\?PermitRootLogin.*/PermitRootLogin no/' /etc/ssh/sshd_config
  echo "Root SSH: disabled"
else
  sed -i 's/^#\?PermitRootLogin.*/PermitRootLogin prohibit-password/' /etc/ssh/sshd_config
  echo "Root SSH: key-only (break-glass)"
fi
passwd -l root

# Remove cloud-init sudo rules (if any)
rm -f /etc/sudoers.d/90-cloud-init-users

cloud-init clean --logs --seed
truncate -s 0 /etc/machine-id
rm -rf /tmp/* /var/tmp/*
sync
