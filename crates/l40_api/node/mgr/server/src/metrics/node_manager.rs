use std::{fmt, time::Instant};

use pplx_space_metrics_emit::{
    counter, distribution, elapsed_ms, gauge, metric_vocabulary, tag, timing_ms,
};

#[cfg(target_os = "linux")]
metric_vocabulary!(
    /// Which sandbox cgroup tree supplied the memory event counters.
    OomCgroup {
        Vm => "vm",
        Sidecar => "sidecar",
    }
);

#[cfg(target_os = "linux")]
pub(crate) fn cgroup_oom_events(cgroup: OomCgroup, kills: u64, group_kills: u64) {
    let tags = [tag("cgroup", cgroup)];
    if kills > 0 {
        counter("node_memory.cgroup.oom_kills", kills, &tags);
    }
    if group_kills > 0 {
        counter("node_memory.cgroup.oom_group_kills", group_kills, &tags);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GuestUdp443Action {
    Observe,
    Reject,
}

impl GuestUdp443Action {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Observe => "observe",
            Self::Reject => "reject",
        }
    }
}

impl fmt::Display for GuestUdp443Action {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Current kernel UDP/443 packet total across Leasing/Leased slots on this node.
/// `action` follows the installed verdict; there is no sandbox tag. Includes
/// conntrack-new retries, not unique flows. Slot reset/removal lowers the gauge,
/// so monotonic differencing/rate calculations can miss that interval.
pub fn guest_udp443_packets(packets: u64, action: GuestUdp443Action) {
    gauge(
        "node_mgr.guest_udp443_packets",
        packets as f64,
        &[tag("action", action)],
    );
}

/// Current number of guest VLAN frames dropped across active slots on this
/// node. The gauge intentionally has no sandbox or namespace tag.
pub fn guest_vlan_packets(packets: u64) {
    gauge("node_mgr.guest_vlan_packets", packets as f64, &[]);
}

/// Lifecycle admission uses the serving method name. Restore admission is tagged
/// `RestoreVmState`; include the former `LoadSnapshot` label while upgrading nodes.
/// The `LOAD_SNAPSHOT` configuration suffix remains stable independently of metrics.
pub fn lifecycle_rejected(method: &'static str, reason: &'static str) {
    counter(
        "node_mgr.lifecycle.rejected",
        1,
        &[tag("method", method), tag("reason", reason)],
    );
}

pub fn lifecycle_depth(method: &'static str, in_flight: usize, enqueued: usize) {
    let tags = [tag("method", method)];
    gauge("node_mgr.lifecycle.in_flight", in_flight as f64, &tags);
    gauge(
        "node_mgr.lifecycle.queue_depth",
        enqueued.saturating_sub(in_flight) as f64,
        &tags,
    );
}

pub fn lifecycle_acquired(method: &'static str, started: Instant) {
    timing_ms(
        "node_mgr.lifecycle.acquire_wait_ms",
        elapsed_ms(started),
        &[tag("method", method)],
    );
}

pub fn lifecycle_released(method: &'static str, started: Instant) {
    timing_ms(
        "node_mgr.lifecycle.handler_ms",
        elapsed_ms(started),
        &[tag("method", method)],
    );
}

/// Waiter outcomes are separate from mutation completion: abandoning a gRPC
/// request does not cancel tracked host work.
/// `method` names the serving RPC, including CaptureVmState/RestoreVmState for
/// snapshot capture and restore.
pub fn rpc_wait_finished(method: &'static str, outcome: &'static str, started: Instant) {
    let tags = [tag("method", method), tag("outcome", outcome)];
    counter("node_mgr.rpc_wait.outcome", 1, &tags);
    timing_ms("node_mgr.rpc_wait.duration_ms", elapsed_ms(started), &tags);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CleanupOperationOutcome {
    Succeeded,
    Failed,
    WaiterTimedOut,
}

impl CleanupOperationOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::WaiterTimedOut => "waiter_timed_out",
        }
    }
}

impl fmt::Display for CleanupOperationOutcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

pub fn cleanup_operation_in_flight(value: usize) {
    gauge("node_mgr.cleanup_operation.in_flight", value as f64, &[]);
}

pub fn cleanup_operation_oldest_claim_age_seconds(value: f64) {
    gauge(
        "node_mgr.cleanup_operation.oldest_claim_age_seconds",
        value,
        &[],
    );
}

pub fn cleanup_operation_finished(outcome: CleanupOperationOutcome, started_at: Instant) {
    let tags = [tag("outcome", outcome.as_str())];
    counter("node_mgr.cleanup_operation.outcome", 1, &tags);
    timing_ms(
        "node_mgr.cleanup_operation.duration_ms",
        elapsed_ms(started_at),
        &tags,
    );
}

pub fn cleanup_operation_waiter_timed_out(started_at: Instant) {
    cleanup_operation_finished(CleanupOperationOutcome::WaiterTimedOut, started_at);
}

/// Loop-device capacity ensured at node-manager startup and on a live
/// slot-budget increase. `present` is the device count the node has; `target` is
/// what it asked for.
///
/// A **deficit** (`present < target`) is the alert condition: the node could not
/// be given the devices it wants and is heading for creates that fail in
/// `losetup`. A surplus is normal and healthy — the node image pre-creates far
/// more devices than a typical derived target — so alerting on any divergence
/// would fire on every correctly-built node.
pub fn loop_device_capacity(present: u32, target: u32) {
    gauge("node_mgr.loop_devices.present", f64::from(present), &[]);
    gauge("node_mgr.loop_devices.target", f64::from(target), &[]);
}

/// Devices and `/dev` nodes node-manager had to create to reach the target.
/// Nonzero on a node whose loop module loaded before the image's modprobe
/// drop-in applied; steady-state zero once a node has been through startup
/// once, because the devices persist for the life of the boot.
pub fn loop_devices_created(kernel_devices: u32, device_nodes: u32) {
    counter(
        "node_mgr.loop_devices.created",
        u64::from(kernel_devices),
        &[tag("kind", "kernel_device")],
    );
    counter(
        "node_mgr.loop_devices.created",
        u64::from(device_nodes),
        &[tag("kind", "device_node")],
    );
}

/// An ensure that could not reach the target. Emitted alongside a best-effort
/// `loop_device_capacity` so a node that failed open at startup is visible
/// rather than simply absent from the capacity gauge.
pub fn loop_device_capacity_failed(phase: &str) {
    counter(
        "node_mgr.loop_devices.ensure_failed",
        1,
        &[tag("phase", phase)],
    );
}

metric_vocabulary!(
    /// How the free-page-hinting pass before a snapshot pause ended. The
    /// pause and snapshot proceed in every case.
    BalloonHintResult {
        /// The guest hinted every free range it found.
        Completed => "completed",
        /// The bounded wait ended first; the run was stopped.
        TimedOut => "timed_out",
        /// A Firecracker balloon API call failed.
        Failed => "failed",
    }
);

metric_vocabulary!(
    /// The balloon read before a snapshot pause that failed.
    BalloonSnapshotProbe {
        /// `GET /balloon`.
        Device => "device",
        /// `GET /balloon/statistics`.
        Statistics => "statistics",
    }
);

/// `node_mgr.balloon.hint.duration_ms`: one free-page-hinting pass before a
/// snapshot pause, from start to completion, timeout, or failure.
pub fn balloon_free_page_hint(result: BalloonHintResult, duration_ms: f64) {
    timing_ms(
        "node_mgr.balloon.hint.duration_ms",
        duration_ms.max(0.0),
        &[tag("result", result)],
    );
}

/// `node_mgr.balloon.probe_failed`: a balloon read before a snapshot pause
/// failed; the pause proceeded without it.
pub fn balloon_snapshot_probe_failed(probe: BalloonSnapshotProbe) {
    counter("node_mgr.balloon.probe_failed", 1, &[tag("probe", probe)]);
}

/// Balloon statistics sampled just before a snapshot pause, tagged with the
/// device's `mode` (`inflate`, `report`, or `hint`):
/// `node_mgr.balloon.actual_mib` is the memory the balloon holds and
/// `node_mgr.balloon.guest_free_mib` the guest's free memory, when the guest
/// has reported it.
pub fn balloon_snapshot_statistics(
    mode: pplx_space_execution_spec::BalloonMode,
    actual_mib: u64,
    guest_free_mib: Option<u64>,
) {
    let tags = [tag("mode", mode)];
    distribution("node_mgr.balloon.actual_mib", actual_mib as f64, &tags);
    if let Some(free_mib) = guest_free_mib {
        distribution("node_mgr.balloon.guest_free_mib", free_mib as f64, &tags);
    }
}

/// Successful unbound historical launches whose sealed runtime cannot claim a complete
/// compiled environment. No sandbox or environment identifiers are tagged.
pub fn legacy_execution_source_launch() {
    counter("node_mgr.execution.legacy_source_launch", 1, &[]);
}

metric_vocabulary!(
    /// The framing check that refused a btrfs send stream before node-manager
    /// relayed it to volume-manager.
    BtrfsSendStreamRejection {
        /// The stream does not start with the btrfs-stream header.
        BadMagic => "bad_magic",
        /// The stream header names a version node-manager does not read.
        Version => "version",
        /// The command is outside the protocol v1 command set SPACE emits.
        Command => "command",
        /// A command declares more payload than a send command can carry.
        CommandTooLarge => "command_too_large",
        /// A command's CRC does not match: the kernel restarted the send
        /// mid-pipe and appended a fresh stream to the partial one.
        Crc => "crc",
        /// Bytes follow the stream's END command.
        DataAfterEnd => "data_after_end",
        /// The stream ended inside an item, before its END command.
        Truncated => "truncated",
    }
);

/// `node_mgr.btrfs_send.stream_rejected`: node-manager refused a btrfs send
/// stream at its framing check, failing that upload attempt (`Aborted`, which
/// volume-manager retries with a fresh send) instead of forwarding a stream
/// `btrfs receive` would reject. Tagged with the check that failed; no lease
/// or sandbox tag.
pub fn btrfs_send_stream_rejected(reason: BtrfsSendStreamRejection) {
    counter(
        "node_mgr.btrfs_send.stream_rejected",
        1,
        &[tag("reason", reason)],
    );
}

/// `node_mgr.btrfs_receive.stream_salvaged`: a restore's `btrfs receive`
/// rejected the staged stream, which was a send the kernel restarted mid-pipe
/// (partial output, then a complete stream), and node-manager received its
/// complete stream instead. Streams stored before the upload framing check
/// existed take this path; no lease or sandbox tag.
pub fn btrfs_receive_stream_salvaged() {
    counter("node_mgr.btrfs_receive.stream_salvaged", 1, &[]);
}

/// `node_mgr.btrfs_receive.failed`: a restore's `btrfs receive` failed for a
/// reason other than cancellation, after node-manager tried to salvage a send
/// restarted mid-pipe from the staged stream. No lease or sandbox tag; the
/// matching warning carries the sandbox.
pub fn btrfs_receive_failed() {
    counter("node_mgr.btrfs_receive.failed", 1, &[]);
}

/// 1 while node-manager enforces the admit-nothing policy it falls back to
/// when it can't read the cluster execution policy it persisted, else 0. It
/// drops to 0 on the first inventory read after an application replaces that
/// policy, even if the application's own record write failed. Emitted on every execution inventory
/// read, which node-ctl makes each node-status tick.
pub fn execution_policy_record_unreadable(unreadable: bool) {
    gauge(
        "node_mgr.execution.policy_record_unreadable",
        f64::from(u8::from(unreadable)),
        &[],
    );
}

/// Successful resolver decisions selecting a consumer other than the recorded
/// source. Counts attempts (including retries), not completed launches; no
/// sandbox or environment identifiers are metric tags.
pub fn execution_consumer_fallback() {
    counter("node_mgr.execution.consumer_fallback", 1, &[]);
}

metric_vocabulary!(
    /// The encrypted-device prepare RPC a step belongs to.
    DevicePrepareMethod {
        EncryptedRootfs => "PrepareEncryptedRootfs",
        EncryptedVolume => "PrepareEncryptedVolume",
    }
);

metric_vocabulary!(
    /// Which branch an encrypted-device prepare took. Resolved as the prepare
    /// runs, so a step recorded before the branch is known reports the final
    /// branch, and a prepare that fails before choosing reports `unknown`.
    DevicePrepareKind {
        /// A new LUKS container was formatted.
        Fresh => "fresh",
        /// A downloaded backing was staged into place, then opened.
        Restore => "restore",
        /// A backing already at its canonical path was opened.
        Reopen => "reopen",
        /// A forked rootfs COW was re-encrypted for its new owner.
        Fork => "fork",
        /// A live device stack was verified and handed back.
        Reuse => "reuse",
        /// The prepare ended before choosing a branch.
        Unknown => "unknown",
    }
);

metric_vocabulary!(
    /// One step of an encrypted-device prepare. Waits before the device work
    /// starts are steps too, so the step sum accounts for the whole RPC.
    /// `stage` contains `stage_copy`, `stage_fsync`, `stage_rename` and
    /// `stage_old_inode_release`.
    DevicePrepareStep {
        /// Lifecycle admission permit (shared with every PrepareSandbox call).
        LifecyclePermit => "lifecycle_permit",
        /// The sandbox's cleanup/reset exclusion claim.
        ClaimSandboxWork => "claim_sandbox_work",
        /// The sandbox's VM cgroup launch locks.
        CgroupLaunchLock => "cgroup_launch_lock",
        /// The sandbox's device-stack mutation lock.
        DeviceStackLock => "device_stack_lock",
        /// Volume DEK fetch from credmgr.
        DekFetch => "dek_fetch",
        /// Fork: re-encrypting the published COW under the target key.
        ForkStage => "fork_stage",
        /// Opening and measuring the plaintext rootfs origin file.
        OriginOpen => "origin_open",
        /// `dmsetup targets` (and any modprobe) kernel-support check.
        KernelSupport => "kernel_support",
        /// Re-entry probe for a live device stack or mount.
        LiveProbe => "live_probe",
        /// Probing whether the volume's dm-crypt mapper name is taken.
        MapperProbe => "mapper_probe",
        /// Verifying a live stack before handing it back.
        LiveReuse => "live_reuse",
        /// Detaching a stale mount found at the canonical mount point.
        StaleUnmount => "stale_unmount",
        /// Reconciling a stale mapper that still holds the device name.
        StaleMapperReconcile => "stale_mapper_reconcile",
        /// Whole restore staging of the downloaded backing.
        Stage => "stage",
        /// Staging: `FICLONE` into the temp file (`mode` says `reflink`, or
        /// `byte_copy` when it fell back to the hole-preserving copy).
        StageCopy => "stage_copy",
        /// Staging: `fsync` of the staged file.
        StageFsync => "stage_fsync",
        /// Staging: `renameat` into the canonical path, with the replaced
        /// inode pinned so this is the directory update alone.
        StageRename => "stage_rename",
        /// Staging: dropping the last reference to the replaced inode, where
        /// the kernel evicts it and frees its extents.
        StageOldInodeRelease => "stage_old_inode_release",
        /// Staging: renaming the replaced inode into the instance's trash
        /// directory, so its eviction runs later in the background reaper.
        StageTrash => "stage_trash",
        /// Tearing down a partial stack left by an earlier attempt.
        StaleRelease => "stale_release",
        /// Attaching the origin loop device.
        OriginLoopAttach => "origin_loop_attach",
        /// `blockdev --getsz` on the origin loop device.
        OriginBlockdev => "origin_blockdev",
        /// Opening or creating (and sizing, with fsync) the encrypted backing.
        BackingOpen => "backing_open",
        /// Attaching the encrypted backing's loop device (`mode` says direct
        /// or buffered I/O).
        LoopAttach => "loop_attach",
        /// `cryptsetup isLuks`.
        LuksCheck => "luks_check",
        /// `cryptsetup luksFormat` (fresh only).
        LuksFormat => "luks_format",
        /// `cryptsetup open`, including its udev synchronization.
        LuksOpen => "luks_open",
        /// Reconciling a leftover mapper after `cryptsetup open` reported it
        /// already exists.
        LuksOpenReconcile => "luks_open_reconcile",
        /// The second `cryptsetup open` after that reconcile.
        LuksOpenRetry => "luks_open_retry",
        /// Zeroing the decrypted COW's snapshot header (`dd`, fresh only).
        ZeroPrefix => "zero_prefix",
        /// Linking the initialized COW into place, with fsync (fresh only).
        CowPublish => "cow_publish",
        /// `dmsetup create` of the snapshot composite, including its udev
        /// synchronization.
        SnapshotCreate => "snapshot_create",
        /// `dmsetup mknodes` for the composite.
        DmMknodes => "dm_mknodes",
        /// `mkfs.btrfs` (fresh only).
        Mkfs => "mkfs",
        /// Mounting the volume's btrfs filesystem.
        Mount => "mount",
        /// Confirming the new mount is the expected device.
        MountVerify => "mount_verify",
        /// Unwinding a partial stack after a failed build.
        Unwind => "unwind",
    }
);

metric_vocabulary!(
    /// The I/O or copy mode a step actually used.
    DevicePrepareMode {
        /// Loop device with direct I/O.
        Direct => "direct",
        /// Loop device with buffered I/O through the host page cache.
        Buffered => "buffered",
        /// `FICLONE` reflink copy.
        Reflink => "reflink",
        /// Hole-preserving byte copy, the non-CoW fallback.
        ByteCopy => "byte_copy",
    }
);

metric_vocabulary!(
    /// How a prepare step, or a whole prepare, ended.
    DevicePrepareOutcome {
        Succeeded => "succeeded",
        Failed => "failed",
        /// Dropped before it finished: a wait timed out or the task ended.
        Cancelled => "cancelled",
    }
);

/// `node_mgr.device_prepare.step_ms`: wall time of one step of an encrypted
/// device prepare, tagged by `method`, `kind`, `step` and `outcome`; steps
/// with a meaningful I/O or copy mode also carry `mode`. No sandbox tag: the
/// per-prepare INFO log carries the sandbox.
pub fn device_prepare_step(
    method: DevicePrepareMethod,
    kind: DevicePrepareKind,
    step: DevicePrepareStep,
    mode: Option<DevicePrepareMode>,
    outcome: DevicePrepareOutcome,
    duration_ms: f64,
) {
    let mut tags = vec![
        tag("method", method),
        tag("kind", kind),
        tag("step", step),
        tag("outcome", outcome),
    ];
    if let Some(mode) = mode {
        tags.push(tag("mode", mode));
    }
    timing_ms("node_mgr.device_prepare.step_ms", duration_ms, &tags);
}

/// `node_mgr.device_prepare.total_ms`: wall time of one encrypted device
/// prepare RPC from arrival to completion, including every wait before the
/// device work. Tagged by `method`, `kind` and `outcome`.
pub fn device_prepare_total(
    method: DevicePrepareMethod,
    kind: DevicePrepareKind,
    outcome: DevicePrepareOutcome,
    duration_ms: f64,
) {
    timing_ms(
        "node_mgr.device_prepare.total_ms",
        duration_ms,
        &[
            tag("method", method),
            tag("kind", kind),
            tag("outcome", outcome),
        ],
    );
}

metric_vocabulary!(
    /// Which file of a staging copy an extent count describes.
    DevicePrepareExtentFile {
        /// The downloaded backing being staged.
        Source => "source",
        /// The canonical backing the stage replaced.
        Replaced => "replaced",
    }
);

/// `node_mgr.device_prepare.stage_extents`: `FIEMAP` extent count of a file a
/// restore staging copied from or replaced. A distribution, not a tag: reflink,
/// rename eviction and the following fsync all scale with it.
pub fn device_prepare_stage_extents(
    method: DevicePrepareMethod,
    file: DevicePrepareExtentFile,
    extents: u32,
) {
    distribution(
        "node_mgr.device_prepare.stage_extents",
        f64::from(extents),
        &[tag("method", method), tag("file", file)],
    );
}

metric_vocabulary!(
    /// How the background reaper's delete of one trashed staging file ended.
    StageTrashReapOutcome {
        Succeeded => "succeeded",
        /// Already gone: the sandbox's instance was deleted, or another
        /// reaper pass got there first.
        Absent => "absent",
        Failed => "failed",
    }
);

/// `node_mgr.stage_trash.reap_ms`: wall time of the background unlink of
/// one file that restore staging moved into an instance's trash directory.
/// This is where the replaced inode is evicted and its extents freed, off
/// the prepare's critical path. Tagged by `outcome`.
pub fn stage_trash_reap(outcome: StageTrashReapOutcome, duration_ms: f64) {
    timing_ms(
        "node_mgr.stage_trash.reap_ms",
        duration_ms,
        &[tag("outcome", outcome)],
    );
}
