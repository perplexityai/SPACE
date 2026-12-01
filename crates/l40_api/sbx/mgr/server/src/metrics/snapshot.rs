//! Metric helpers for the suspend-snapshot create and restore lifecycles.
//!
//! Names are emitted under
//! `snapshot.create.*`, `snapshot.restore.*`, and `snapshot.fork_copy.*`.
//! The on-node snapshot reaper's metrics are under `snapshot.gc.*`, and the
//! scheduled-snapshot retention gate's under `snapshot.scheduler.*`; neither
//! carries the codec or encryption dimension below.
//!
//! ## Codec dimension
//!
//! Every metric here carries a `codec:` tag whose vocabulary mirrors the
//! suspend-snapshot rootfs codec used for the operation:
//!
//! - `codec:btrfs_send_v1` — the btrfs-send codec, and the default: rootfs
//!   is uploaded as an incremental `btrfs send -p` stream against the
//!   pinned template subvolume. A suspend request that leaves the format
//!   unspecified, as the API substrate's SuspendSandbox path does, gets
//!   this codec unless the worker sets `SPACE_SUSPEND_DEFAULT_FORMAT=full`.
//! - `codec:full` — the historical Full codec; rootfs uploaded/downloaded
//!   as a complete `rootfs.ext4` image. Used when a request asks for it
//!   (`space-sbxmgr suspend` does unless given `--format=btrfs-send`), when
//!   the worker's default is set to `full`, and when a defaulted btrfs-send
//!   suspend finds the sandbox ineligible and falls back, which is counted
//!   as `snapshot.create.failed` with `step:btrfs_send` and
//!   `reason:fallback_to_full`.
//!
//! ## Encryption dimension
//!
//! Every metric here also carries `encrypted:true|false`, sourced from the
//! sandbox's immutable `volume_encryption` stamp rather than from any
//! runtime detail, so a suspend and its later restore always agree. It is
//! what makes "how many encrypted suspends/restores happened, and do they
//! fail or take longer than plaintext ones" answerable at all — without it
//! BYOK traffic is indistinguishable in the lifecycle metrics.
//!
//! Callers pick the codec value once at the start of the operation
//! ([`codec_tag_from_diff_format`] for the restore side, which derives
//! it from the sidecar's `rootfs_diff_format` field), then thread that
//! string through every metric call so a single suspend or restore
//! emits a consistent codec dimension across its `started`, per-step
//! `step.duration_ms`, terminal `completed` / `failed`, and per-artifact
//! `bytes` records.
//!
//! ## Storage class dimension
//!
//! Restore metrics also carry `storage_class:hot|cold|default`: the class
//! recorded for the location the restore reads from, as the start request
//! names it. `default` is a location with no recorded class, a restore with
//! no remote source, or a sender that names none.

use std::time::Instant;

use pplx_space_metrics_emit::{counter, elapsed_ms, gauge, metric_vocabulary, tag, timing_ms};

use crate::proto::ForkDiskStorageClass;

/// Bounded `size_bucket:` tag value for a snapshot or artifact of `bytes`.
/// Callers pass apparent (logical) bytes, the same size vol-mgr reports as an
/// upload's bytes, so one snapshot lands in the same bucket on create and on
/// delivery. Sparse holes count, so this tracks VM size rather than bytes
/// written to disk.
pub fn size_bucket(bytes: u64) -> &'static str {
    const GIB: u64 = 1 << 30;
    match bytes {
        b if b < GIB / 2 => "lt_512m",
        b if b < 2 * GIB => "512m_2g",
        b if b < 8 * GIB => "2g_8g",
        b if b < 32 * GIB => "8g_32g",
        _ => "ge_32g",
    }
}

/// One stage of delivering a snapshot to durable storage. `size_bucket`
/// ([`size_bucket`]) is set for the stages that move known bytes: an
/// artifact stage's artifact, and the snapshot's VM artifacts for
/// `cluster_finalize` and `remote_total`.
pub fn delivery_duration_ms(
    stage: &str,
    origin: &str,
    artifact: Option<&str>,
    bytes: Option<u64>,
    result: &str,
    duration_ms: f64,
) {
    let mut tags = vec![
        tag("stage", stage),
        tag("origin", origin),
        tag("result", result),
    ];
    if let Some(artifact) = artifact {
        tags.push(tag("artifact", artifact));
    }
    if let Some(bytes) = bytes {
        tags.push(tag("size_bucket", size_bucket(bytes)));
    }
    timing_ms("snapshot.delivery.duration_ms", duration_ms.max(0.0), &tags);
}

/// Tag value used for the historical full-rootfs codec. Emitted with
/// no `rootfs_diff_format` key in the snapshot sidecar.
pub const CODEC_FULL: &str = "full";

/// Tag value for the btrfs-send-v1 codec — sidecar's
/// `rootfs_diff_format = "btrfs-send-v1"`. Note the underscore for the
/// metric tag (Datadog convention) versus the hyphen in the wire
/// vocabulary.
pub const CODEC_BTRFS_SEND_V1: &str = "btrfs_send_v1";

/// Map a snapshot sidecar's optional `rootfs_diff_format` field to the
/// `codec:` tag value used in metrics. The sidecar omits the field for
/// Full snapshots and writes the codec name for diff formats; this
/// helper normalizes both into the closed vocabulary
/// ([`CODEC_FULL`], [`CODEC_BTRFS_SEND_V1`]).
///
/// Unrecognized values fall through to [`CODEC_FULL`] so callers can't
/// accidentally emit a high-cardinality tag if the sidecar drifts;
/// callers that need to detect this case should validate the codec
/// independently before emitting metrics.
pub fn codec_tag_from_diff_format(diff_format: Option<&str>) -> &'static str {
    match diff_format {
        Some("btrfs-send-v1") => CODEC_BTRFS_SEND_V1,
        _ => CODEC_FULL,
    }
}

fn create_kind_tag(kind: &str) -> String {
    tag("kind", kind)
}

fn restore_kind_tag(kind: &str) -> String {
    tag("kind", kind)
}

fn codec_tag(codec: &str) -> String {
    tag("codec", codec)
}

/// `encrypted:true|false` from the sandbox's immutable `volume_encryption`
/// stamp. Threaded through every metric in an operation the same way `codec`
/// is, so one suspend or restore emits a consistent dimension across its
/// `started`, per-step, terminal, and per-artifact records.
fn encrypted_tag(encrypted: bool) -> String {
    tag("encrypted", if encrypted { "true" } else { "false" })
}

/// Emit at the start of a create flow. Pair with exactly one of
/// [`create_completed`] or [`create_failed`].
pub fn create_started(kind: &str, codec: &str, encrypted: bool) {
    counter(
        "snapshot.create.started",
        1,
        &[
            create_kind_tag(kind),
            codec_tag(codec),
            encrypted_tag(encrypted),
        ],
    );
}

/// Emit at the end of a named step within create. See the catalog for the
/// step vocabulary (`pause`, `sync_guest`, `fc_create`, `upload_queue`,
/// `cleanup`).
pub fn create_step(kind: &str, codec: &str, encrypted: bool, step: &str, started_at: Instant) {
    let tags = [
        create_kind_tag(kind),
        codec_tag(codec),
        encrypted_tag(encrypted),
        tag("step", step),
    ];
    timing_ms(
        "snapshot.create.step.duration_ms",
        elapsed_ms(started_at),
        &tags,
    );
}

/// Emit on successful completion of the create flow. `bytes` is the published
/// snapshot's apparent size, tagged as its [`size_bucket`] when known.
pub fn create_completed(
    kind: &str,
    codec: &str,
    encrypted: bool,
    bytes: Option<u64>,
    started_at: Instant,
) {
    let mut tags = vec![
        create_kind_tag(kind),
        codec_tag(codec),
        encrypted_tag(encrypted),
        tag("result", "success"),
    ];
    if let Some(bytes) = bytes {
        tags.push(tag("size_bucket", size_bucket(bytes)));
    }
    counter("snapshot.create.completed", 1, &tags);
    timing_ms("snapshot.create.duration_ms", elapsed_ms(started_at), &tags);
}

pub fn fork_copy_queue_depth(state: &str, depth: usize) {
    gauge(
        "snapshot.fork_copy.queue_depth",
        depth as f64,
        &[tag("state", state)],
    );
}

pub fn fork_copy_queue_wait(started_at: Instant) {
    timing_ms(
        "snapshot.fork_copy.queue_wait_ms",
        elapsed_ms(started_at),
        &[],
    );
}

metric_vocabulary! {
    /// The `storage_class` tag: a fork copy's requested destination tier, or
    /// the recorded tier of the location a restore reads from.
    StorageClassTag {
        Hot => "hot",
        Cold => "cold",
        /// No class named, or the wire's unspecified value.
        Default => "default",
    }
}

impl From<ForkDiskStorageClass> for StorageClassTag {
    fn from(class: ForkDiskStorageClass) -> Self {
        match class {
            ForkDiskStorageClass::Hot => Self::Hot,
            ForkDiskStorageClass::Cold => Self::Cold,
            ForkDiskStorageClass::Unspecified => Self::Default,
        }
    }
}

/// Per-transfer fork latency by operation, outcome, and requested storage class.
/// Copy includes job admission and waiting for server-side completion.
pub fn fork_copy_transfer(
    operation: &str,
    outcome: &str,
    disk_storage_class: Option<ForkDiskStorageClass>,
    started_at: Instant,
) {
    let storage_class = disk_storage_class.map_or(StorageClassTag::Default, StorageClassTag::from);
    timing_ms(
        "snapshot.fork_copy.transfer_duration_ms",
        elapsed_ms(started_at),
        &[
            tag("operation", operation),
            tag("outcome", outcome),
            tag("storage_class", storage_class),
        ],
    );
}

/// Emit when the create flow fails. `step` shares the vocabulary of
/// [`create_step`]; `reason` is a short low-cardinality label.
pub fn create_failed(
    kind: &str,
    codec: &str,
    encrypted: bool,
    step: &str,
    reason: &str,
    started_at: Instant,
) {
    let tags = [
        create_kind_tag(kind),
        codec_tag(codec),
        encrypted_tag(encrypted),
        tag("step", step),
        tag("reason", reason),
    ];
    counter("snapshot.create.failed", 1, &tags);
    timing_ms(
        "snapshot.create.duration_ms",
        elapsed_ms(started_at),
        &[
            create_kind_tag(kind),
            codec_tag(codec),
            encrypted_tag(encrypted),
            tag("result", "failure"),
        ],
    );
}

/// Bytes uploaded to S3 per artifact (`vmstate`, `memory`, `rootfs`,
/// `rootfs.btrfs-send`, `metadata`). The artifact set differs per
/// codec — Full produces `rootfs`, btrfs-send produces
/// `rootfs.btrfs-send` — so dashboards comparing per-codec bytes
/// should split on both `artifact:` and `codec:` to avoid pretending
/// they're the same series.
pub fn create_bytes(kind: &str, codec: &str, encrypted: bool, artifact: &str, bytes: u64) {
    let tags = [
        create_kind_tag(kind),
        codec_tag(codec),
        encrypted_tag(encrypted),
        tag("artifact", artifact),
    ];
    counter("snapshot.create.bytes", bytes, &tags);
}

/// Recovery observations for interrupted snapshot publication. The
/// `receipt_runtime_live` outcome counts blocked observations, not attempts;
/// it reports contradictory producer evidence without renewing the retry clock.
pub fn create_recovery(kind: &str, outcome: &str) {
    counter(
        "snapshot.create.recovery",
        1,
        &[create_kind_tag(kind), tag("outcome", outcome)],
    );
}

/// A checkpoint restore retry found cleanup intent owned by another operation.
pub fn restore_retry_preserved_cleanup_intent() {
    counter(
        "snapshot.restore.self_heal",
        1,
        &[
            tag("path", "restoring_retry"),
            tag("outcome", "retirement_preserved_intent"),
        ],
    );
}

/// One uploaded rootfs diff stream (`rootfs.btrfs-send`) reclaimed from
/// the published snapshot directory after its backup finalized ready.
/// `bytes` is the logical file size at unlink time (CoW sharing makes
/// the physical reclaim lower).
pub fn stream_reclaimed(bytes: u64) {
    counter("snapshot.stream_reclaim.reclaimed", 1, &[]);
    counter("snapshot.stream_reclaim.bytes_freed", bytes, &[]);
}

/// One post-backup stream reclaim that did not delete anything. The
/// `reason` enumerates the closed set of skip labels:
///
/// - `not_pinned_suspended` — the sandbox row is no longer `suspended`
///   with the uploaded artifact pinned (resumed, re-suspended, or
///   deleted since the upload), so the file on disk is not provably the
///   uploaded bytes.
/// - `missing` — the stream file was already gone (prior reclaim or
///   manual cleanup); benign.
/// - `io_error` — the unlink itself failed; retried implicitly by the
///   next backup of the sandbox.
/// - `db_error` — the node-local post-finalize bookkeeping (marker
///   stamp or gate read) failed before the unlink could be evaluated.
/// - `admission_refused` — local writer admission was denied;
///   durable completed-job evidence retains the marker repair obligation.
pub fn stream_reclaim_skipped(reason: &str) {
    counter(
        "snapshot.stream_reclaim.skipped",
        1,
        &[tag("reason", reason)],
    );
}

/// One node-manager inspection of a retained btrfs send source. `outcome` is
/// `present`, `absent`, `invalid`, or `unavailable`. Unavailable outcomes carry
/// the gRPC `code`; a persistent `unimplemented` means an older node-manager,
/// and `permission_denied` a socket identity mismatch.
pub fn retained_source_inspection(outcome: &str, code: Option<&str>) {
    let mut tags = vec![tag("outcome", outcome)];
    if let Some(code) = code {
        tags.push(tag("code", code));
    }
    counter("snapshot.retained_source.inspection", 1, &tags);
}

/// Retained sources that periodic recovery still cannot resolve after a pass,
/// and the age of the oldest. Their artifacts are preserved meanwhile.
pub fn retained_source_pending(count: usize, oldest_age_seconds: f64) {
    gauge("snapshot.retained_source.pending", count as f64, &[]);
    gauge(
        "snapshot.retained_source.pending_oldest_age_seconds",
        oldest_age_seconds,
        &[],
    );
}

/// Unidentifiable completed-upload evidence observed by a bounded repair pass.
/// Reasons are `malformed_payload` and `missing_artifact_id`. Repeated sweeps
/// count a retained row again; this is neither unique jobs nor total backlog.
pub fn backup_marker_repair_unidentifiable(reason: &str, count: u64) {
    counter(
        "snapshot.backup_marker_repair.unidentifiable",
        count,
        &[tag("reason", reason)],
    );
}

/// Emit at the start of a restore flow. Pair with exactly one of
/// [`restore_completed`] or [`restore_failed`].
pub fn restore_started(kind: &str, codec: &str, encrypted: bool, storage_class: StorageClassTag) {
    counter(
        "snapshot.restore.started",
        1,
        &restore_tags(kind, codec, encrypted, storage_class),
    );
}

fn restore_tags(
    kind: &str,
    codec: &str,
    encrypted: bool,
    storage_class: StorageClassTag,
) -> [String; 4] {
    [
        restore_kind_tag(kind),
        codec_tag(codec),
        encrypted_tag(encrypted),
        tag("storage_class", storage_class),
    ]
}

/// Emit at the end of a named step within restore. See the catalog for the
/// step vocabulary.
pub fn restore_step(
    kind: &str,
    codec: &str,
    encrypted: bool,
    storage_class: StorageClassTag,
    step: &str,
    started_at: Instant,
) {
    let mut tags = restore_tags(kind, codec, encrypted, storage_class).to_vec();
    tags.push(tag("step", step));
    timing_ms(
        "snapshot.restore.step.duration_ms",
        elapsed_ms(started_at),
        &tags,
    );
}

/// Emit on successful completion of the restore flow.
pub fn restore_completed(
    kind: &str,
    codec: &str,
    encrypted: bool,
    storage_class: StorageClassTag,
    started_at: Instant,
) {
    let mut tags = restore_tags(kind, codec, encrypted, storage_class).to_vec();
    tags.push(tag("result", "success"));
    counter("snapshot.restore.completed", 1, &tags);
    timing_ms(
        "snapshot.restore.duration_ms",
        elapsed_ms(started_at),
        &tags,
    );
}

metric_vocabulary!(
    /// What failed inside a cross-node restore's stage-in when no more
    /// specific `reason` applies: the `error_kind` tag on
    /// `snapshot.restore.failed{step:stage, reason:stage_failed}`.
    RestoreStageErrorKind {
        /// Another restore of the same sandbox holds the operation.
        Busy => "busy",
        /// The snapshot, its artifact or the sandbox row disagree about whose
        /// snapshot this is, or what it was restored from.
        SourceMismatch => "source_mismatch",
        /// Creating, renaming or removing the staging paths failed.
        Filesystem => "filesystem",
        /// Reading or persisting the sandbox's local row failed.
        SandboxDb => "sandbox_db",
        /// A concurrent transition took the sandbox out of the restore.
        TransitionLost => "transition_lost",
        /// The quarantine-recovery claim or plan the restore runs under
        /// failed or was superseded.
        QuarantineRecovery => "quarantine_recovery",
        /// That quarantine recovery ran out of time.
        QuarantineRecoveryTimeout => "quarantine_recovery_timeout",
        /// The snapshot's parent template could not be resolved locally.
        ParentTemplate => "parent_template",
        /// Receiving the snapshot's btrfs stream failed.
        BtrfsReceive => "btrfs_receive",
        Other => "other",
    }
);

/// Emit when the restore flow fails. `step` shares the vocabulary of
/// [`restore_step`]; `reason` is a short low-cardinality label.
pub fn restore_failed(
    kind: &str,
    codec: &str,
    encrypted: bool,
    storage_class: StorageClassTag,
    step: &str,
    reason: &str,
    started_at: Instant,
) {
    restore_failed_tagged(
        restore_tags(kind, codec, encrypted, storage_class),
        step,
        reason,
        None,
        started_at,
    );
}

/// [`restore_failed`] for a stage-in failure no specific `reason` covers:
/// `step:stage, reason:stage_failed`, plus what failed as `error_kind`.
pub fn restore_stage_failed(
    kind: &str,
    codec: &str,
    encrypted: bool,
    storage_class: StorageClassTag,
    error_kind: RestoreStageErrorKind,
    started_at: Instant,
) {
    restore_failed_tagged(
        restore_tags(kind, codec, encrypted, storage_class),
        "stage",
        "stage_failed",
        Some(error_kind),
        started_at,
    );
}

fn restore_failed_tagged(
    base: [String; 4],
    step: &str,
    reason: &str,
    error_kind: Option<RestoreStageErrorKind>,
    started_at: Instant,
) {
    let mut tags = base.to_vec();
    tags.extend([tag("step", step), tag("reason", reason)]);
    tags.extend(error_kind.map(|kind| tag("error_kind", kind)));
    counter("snapshot.restore.failed", 1, &tags);
    let mut duration_tags = base.to_vec();
    duration_tags.push(tag("result", "failure"));
    timing_ms(
        "snapshot.restore.duration_ms",
        elapsed_ms(started_at),
        &duration_tags,
    );
}

// ── On-node snapshot reaper (LRU GC for /space/cache local artifacts) ──
//
// Mirrors the `template.gc.*` shape so dashboards can compare
// template eviction against snapshot eviction side-by-side.

/// One per tick of the sandbox-manager snapshot LRU loop. Emits the
/// `snapshot.gc.tick` counter and the `snapshot.gc.tick_duration_ms`
/// timing under a single `result:ok|error` tag so dashboards stay in
/// sync — alert on absence of `snapshot.gc.tick{result:ok}` to detect
/// a stuck loop.
pub fn gc_tick(result: &str, started_at: Instant) {
    let tags = [tag("result", result)];
    counter("snapshot.gc.tick", 1, &tags);
    timing_ms(
        "snapshot.gc.tick_duration_ms",
        elapsed_ms(started_at),
        &tags,
    );
}

/// Per-engaged-tick work metrics for the snapshot reaper. These are
/// emitted only when the disk gate opens and the planner runs; below
/// the engage fraction the loop intentionally skips the directory-size
/// walk, so emitting zeros would falsely imply that no local artifacts
/// exist. Bytes before covers only directories sampled from the current
/// bounded artifact page, never the total cache footprint or backlog.
pub fn gc_tick_work(sampled_bytes_before: u64, bytes_freed: u64, candidates: u64) {
    gauge("snapshot.gc.bytes_before", sampled_bytes_before as f64, &[]);
    counter("snapshot.gc.bytes_freed", bytes_freed, &[]);
    counter("snapshot.gc.candidates", candidates, &[]);
}

/// `/space/cache` filesystem occupancy (`used/total` from statvfs)
/// observed at the start of each reaper tick. Plot against the
/// configured engage/target fractions to see where each node sits on
/// the reclaim ladder.
pub fn gc_disk_usage_fraction(fraction: f64) {
    gauge("snapshot.gc.disk_usage_fraction", fraction, &[]);
}

/// One per local artifact deleted by the reaper. Tagged by origin and
/// kind so dashboards can split "stop disk artifacts" from "suspend
/// full snapshots" from "named user snapshots". The sandbox id is
/// intentionally NOT a tag (unbounded cardinality) but is logged on
/// the same path.
pub fn gc_deleted(origin: &str, kind: &str) {
    counter(
        "snapshot.gc.deleted",
        1,
        &[tag("origin", origin), tag("kind", kind)],
    );
}

/// One per candidate the reaper skipped at execute time. The
/// `reason` enumerates the closed set of skip labels:
///
/// - `pinned_current_at_execute` — `sandboxes.current_local_artifact_id`
///   started pointing at the candidate between plan and execute.
/// - `not_idle_at_execute` — `last_touched_at` was bumped between
///   plan and execute (an in-flight restore touched the artifact).
/// - `shared_local_path` — more than one `local_artifacts` row
///   points at the candidate's `local_path`; acting would corrupt
///   the live sibling's bytes, so the delete checkout refuses.
/// - `not_ready` — the row is in `restoring` or `deleting`; another
///   operation holds the lease. Retried next tick.
/// - `row_missing` — the local_artifacts row vanished between plan
///   and execute (concurrent delete path raced us).
/// - `error` — the disk delete or the finalize transaction failed.
///   The artifact stays on disk for the next tick.
pub fn gc_skipped(reason: &str) {
    counter("snapshot.gc.skipped", 1, &[tag("reason", reason)]);
}

// ── On-node scheduled snapshots (sandbox-manager's 1-minute scheduler) ──

metric_vocabulary! {
    /// Why a scheduled tick's retention skipped the disk capture, and the full
    /// checkpoint due with it.
    SchedulerCaptureSkip {
        /// The sandbox's unowned GC staging under `snapshots/` reached the
        /// scheduler's limit, so captures wait until deletes bring it below.
        StagingBacklog => "staging_backlog",
        /// The retention prune failed, so the tick captured nothing.
        PruneFailed => "prune_failed",
    }
}

/// One per scheduled tick whose retention skipped the capture, tagged by
/// `reason`. The sandbox id is not a tag (unbounded cardinality); the
/// sandbox-manager log and the `scheduled_snapshots_blocked` sandbox event
/// carry it.
pub fn scheduler_capture_skipped(reason: SchedulerCaptureSkip) {
    counter(
        "snapshot.scheduler.capture_skipped",
        1,
        &[tag("reason", reason)],
    );
}

/// Unowned GC staging directories under the `snapshots/` directories of the
/// node's scheduled sandboxes: the sum of each sandbox's count after its
/// latest complete retention pass. Emitted once per scheduler pass, including
/// zero.
pub fn scheduler_unowned_staging(count: usize) {
    gauge("snapshot.scheduler.unowned_staging", count as f64, &[]);
}

#[cfg(test)]
mod tests;
