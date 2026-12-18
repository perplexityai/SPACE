mount_space_cache_nvme_if_available() {
  if [[ ! -d /space/cache ]]; then
    return 0
  fi

  # The AMI's unit also formats the cache at boot and isn't ordered against
  # user data. Starting it waits for a run in progress and is a no-op once it
  # has succeeded, so the devices are formatted once. A failed run stops the
  # bootstrap and prints the unit's journal.
  if [[ -f /etc/systemd/system/space-cache-nvme.service ]]; then
    if ! systemctl start space-cache-nvme.service; then
      echo "space-cache-nvme.service failed; stopping bootstrap" >&2
      journalctl -u space-cache-nvme.service -b --no-pager -n 50 >&2 || true
      return 1
    fi
    return 0
  fi

  if [[ -x /usr/local/sbin/mount-space-cache-nvme.sh ]]; then
    /usr/local/sbin/mount-space-cache-nvme.sh
    return 0
  fi

  local cache_devs=()
  local dev devname model
  for dev in /dev/nvme*n1; do
    [[ -b "$dev" ]] || continue
    devname="$(basename "$dev")"
    model="$(cat "/sys/block/${devname}/device/model" 2>/dev/null || true)"
    if [[ "$model" == *"Instance Storage"* ]]; then
      cache_devs+=("$dev")
    fi
  done

  if [[ ${#cache_devs[@]} -eq 0 ]]; then
    echo "No instance-store NVMe devices found; keeping existing /space/cache"
    return 0
  fi

  if ! command -v mkfs.btrfs >/dev/null 2>&1; then
    dnf --releasever=latest install -y btrfs-progs || {
      echo "mkfs.btrfs is unavailable; keeping existing /space/cache"
      return 0
    }
  fi

  # Best-effort install of holder-diagnostics tools so the EBUSY dump path has
  # something actionable to show. Don't fail the mount if these are missing.
  if ! command -v fuser >/dev/null 2>&1 || ! command -v lsof >/dev/null 2>&1; then
    dnf --releasever=latest install -y psmisc lsof || true
  fi

  # Drain pending udev events so AL2023 instance-store init releases the
  # devices before mkfs.btrfs tries to claim them.
  udevadm settle --timeout=30 || true

  if mountpoint -q /space/cache; then
    umount --lazy /space/cache
  fi

  local attempts=5
  local delay=2
  local attempt rc out
  local mkfs_args=(-f -L cache)
  if [[ ${#cache_devs[@]} -gt 1 ]]; then
    mkfs_args+=(-d raid0 -m raid0)
  fi
  mkfs_args+=("${cache_devs[@]}")

  for ((attempt = 1; attempt <= attempts; attempt++)); do
    rc=0
    out="$(mkfs.btrfs "${mkfs_args[@]}" 2>&1)" || rc=$?
    echo "$out"
    if [[ $rc -eq 0 ]]; then
      break
    fi
    if ! grep -q "Device or resource busy" <<<"$out"; then
      return $rc
    fi
    if [[ $attempt -eq $attempts ]]; then
      echo "mkfs.btrfs still busy after ${attempts} attempts; dumping device holders" >&2
      for dev in "${cache_devs[@]}"; do
        echo "--- holders for $dev ---" >&2
        fuser -v "$dev" >&2 2>&1 || true
        lsof "$dev" >&2 2>&1 || true
      done
      return 1
    fi
    echo "mkfs.btrfs busy on attempt ${attempt}/${attempts}, retrying in ${delay}s"
    sleep "$delay"
    udevadm settle --timeout=10 || true
  done

  mount -o defaults,noatime "${cache_devs[0]}" /space/cache

  mkdir -p /space/cache/firecracker/{templates,sandboxes,jails,builds}
  chown -R root:space-cache-rw /space/cache 2>/dev/null || true
  chmod -R 2775 /space/cache
  # Cache services must not displace root-owned kernel/cache namespaces.
  chmod +t /space/cache /space/cache/firecracker
  chown root:root /space/cache/firecracker/jails
  chmod 0755 /space/cache/firecracker/jails
  if [ ! -e /space/cache/firecracker/.attempt-metadata ] && [ ! -L /space/cache/firecracker/.attempt-metadata ]; then
    mkdir -m 0700 /space/cache/firecracker/.attempt-metadata
    chown 0:0 /space/cache/firecracker/.attempt-metadata
    chmod 00700 /space/cache/firecracker/.attempt-metadata
  fi
  df -Th /space/cache
}

mount_space_cache_nvme_if_available
