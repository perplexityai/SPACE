//! Wire decode for a disk-only ("cold-boot") suspended restore.
//!
//! A cold-boot restore is an ordinary suspended restore whose pod asks the
//! worker to boot the checkpoint's disk under an explicit target execution
//! environment and to skip VM memory and state. It arrives as
//! `StartRequest.checkpoint = "suspend-cold-boot"` plus
//! `StartRequest.cold_boot_target_environment`.
//!
//! The checkpoint value is distinct from `"suspend"` on purpose: a
//! sandbox-manager that predates this module only materializes or resumes a
//! suspended sandbox for `"suspend"`, so it refuses this checkpoint (no local
//! row is `NOT_FOUND`, a suspended row is `FAILED_PRECONDITION`) and never
//! resumes the checkpoint's memory under its original environment. This module keeps that refusal explicit while the restore
//! path that consumes the intent isn't present: [`refuse_unsupported`] turns a
//! well-formed intent away with `FAILED_PRECONDITION`.

use std::path::Path;

use pplx_space_artifact_model::{SandboxArtifactMetadata, StorageUri};
use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin};
use tonic::Status;

use crate::db::SandboxRow;
use crate::node_manager_transport::NodeManagerConnector;
use crate::proto::StartRequest;
use crate::service::recovery_cross_node::{
    RestoreSourceSelection, SuspendRestoreDecision, SuspendRestorePlacement, decide_suspend_restore,
};
use crate::service::start::restore_staging::local_suspend_snapshot_materialized;

/// The `StartRequest.checkpoint` value that names a cold-boot restore.
pub(super) const SUSPEND_COLD_BOOT_CHECKPOINT: &str = "suspend-cold-boot";

/// A validated cold-boot restore intent from the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ColdBootRestoreIntent {
    /// The execution environment to boot the checkpoint's disk under.
    pub(super) target_environment: EnvironmentReference,
    /// The activation attempt this cold boot belongs to.
    pub(super) activation_attempt_id: SandboxActivationAttemptId,
}

/// Decode the cold-boot restore intent a `StartRequest` carries, if any.
///
/// `Ok(None)` means the request isn't a cold-boot restore and every other
/// restore is unaffected. A cold-boot checkpoint without a target, a target on
/// any other checkpoint, an unparseable target, or a missing activation
/// attempt is `INVALID_ARGUMENT`.
pub(super) fn decode_cold_boot_restore_intent(
    req: &StartRequest,
) -> Result<Option<ColdBootRestoreIntent>, Status> {
    let cold_boot = req.checkpoint.as_deref() == Some(SUSPEND_COLD_BOOT_CHECKPOINT);
    let target = match (cold_boot, req.cold_boot_target_environment.as_deref()) {
        (false, None) => return Ok(None),
        (false, Some(_)) => {
            return Err(Status::invalid_argument(format!(
                "Start.cold_boot_target_environment requires checkpoint \
                 {SUSPEND_COLD_BOOT_CHECKPOINT:?}"
            )));
        }
        (true, None) => {
            return Err(Status::invalid_argument(format!(
                "checkpoint {SUSPEND_COLD_BOOT_CHECKPOINT:?} requires \
                 Start.cold_boot_target_environment"
            )));
        }
        (true, Some(target)) => target,
    };
    let target_environment = target.parse::<EnvironmentReference>().map_err(|error| {
        Status::invalid_argument(format!(
            "invalid Start.cold_boot_target_environment: {error}"
        ))
    })?;
    // The attempt identity is the route's `activation_attempt_id`, which the
    // pod's activation-attempt annotation already supplies. It isn't
    // `operation_activation_attempt_id`: that field makes receipts complete a
    // lifecycle operation without rotating the serving route
    // (`operation_activation_attempt_id_from_wire`), which a restore must not
    // do. Failure reports for this restore use the same route attempt id.
    let route = super::activation_support::space_api_route_identity_from_start_request(req)?;
    let Some(activation_attempt_id) = route.activation_attempt_id else {
        return Err(Status::invalid_argument(format!(
            "checkpoint {SUSPEND_COLD_BOOT_CHECKPOINT:?} requires \
             route_identity.activation_attempt_id"
        )));
    };
    Ok(Some(ColdBootRestoreIntent {
        target_environment,
        activation_attempt_id,
    }))
}

/// Refuse a well-formed cold-boot restore on a worker that can't run one.
///
/// `FAILED_PRECONDITION`, like an older sandbox-manager's refusal of this
/// checkpoint on a suspended row, so the control plane
/// treats it as this worker's refusal rather than a malformed request.
pub(super) fn refuse_unsupported(intent: &ColdBootRestoreIntent) -> Status {
    Status::failed_precondition(format!(
        "cold-boot restore to {} isn't supported by this sandbox-manager",
        intent.target_environment
    ))
}

/// Whether a cold-boot restore operates on a locally resident checkpoint or
/// stages a remote checkpoint from object storage.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum RestoreLocality {
    /// The suspended checkpoint already lives on this node (`UseLocal`).
    Local,
    /// The suspended checkpoint comes from remote storage (`StageRemote` or
    /// missing-row materialization).
    Remote {
        storage_uri: Option<String>,
        reason: RestoreSourceSelection,
    },
}

/// Query node-manager's live `upgrade_on_restore` gate (`attempt_disk_launch`
/// support plus `attempt_disk_launch_enabled`).
///
/// Fails closed (`false`) when the capability RPC is absent, unreachable, or
/// reports either support or rollout enablement as false so gate-off behavior
/// matches ordinary E0 restore and refuses cold-boot restore before any lookup,
/// staging, or mutation.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
pub(super) async fn node_cold_boot_restore_gate_open(node_manager: &NodeManagerConnector) -> bool {
    let mut client = node_manager.lazy();
    match client
        .get_clone_capabilities(pplx_space_node_mgr_client::proto::CloneCapabilitiesRequest {})
        .await
    {
        Ok(response) => {
            let caps = response.into_inner();
            caps.attempt_disk_launch && caps.attempt_disk_launch_enabled
        }
        Err(_) => false,
    }
}

/// Explicitly classify whether this suspended restore is local or remote using
/// the existing `decide_suspend_restore` rules.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
pub(super) fn classify_restore_locality(
    cache_root: &Path,
    sandbox_id: &str,
    restore_placement: SuspendRestorePlacement,
    selected_uri: Option<&str>,
    already_staged_storage_uri: Option<&str>,
    checkpoint_replacement_pending: bool,
) -> RestoreLocality {
    let local_snapshot_unusable = checkpoint_replacement_pending
        || !local_suspend_snapshot_materialized(cache_root, sandbox_id);
    if !local_snapshot_unusable
        && let Some(storage_uri) = already_staged_storage_uri
        && selected_uri.is_none_or(|selected| selected == storage_uri)
    {
        return RestoreLocality::Remote {
            storage_uri: Some(storage_uri.to_owned()),
            reason: RestoreSourceSelection::RemoteUriSelected,
        };
    }
    match decide_suspend_restore(
        restore_placement,
        selected_uri.is_some(),
        local_snapshot_unusable,
    ) {
        SuspendRestoreDecision::UseLocal => RestoreLocality::Local,
        SuspendRestoreDecision::StageRemote(reason) => RestoreLocality::Remote {
            storage_uri: selected_uri.map(ToOwned::to_owned),
            reason,
        },
    }
}

/// Files inside `instance/` or `snapshot/` that mark an encrypted or
/// composite-COW disk layout even when `sandboxes.volume_encryption` is false.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
const CONFLICTING_ENCRYPTED_FILES: &[&str] = &[
    "instance/cow.luks",
    "instance/cow.luks.header",
    "instance/rootfs.luks",
    "instance/rootfs.luks.header",
    "instance/snapshot.luks",
    "instance/volume.luks",
    "snapshot/cow.luks",
    "snapshot/rootfs.luks",
    "snapshot/snapshot.luks",
];
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
const COMPOSITE_SNAPSHOT_FILES: &[&str] = &[
    "snapshot/cow.plain",
    "snapshot/cow.luks",
    "snapshot/cow.ext4",
];

/// Durable-copy evidence required before an upgrading cold-boot restore may
/// touch the sandbox's disk. At least one durable copy must exist:
/// - a valid remote `selected_uri` (from request or staged provenance),
/// - a valid `backup_completed_at` RFC 3339 timestamp on the active local artifact,
/// - or a C2-protected local backup (`snapshots/d-operation-restore-upgrade-*`
///   with `RESTORE_UPGRADE_RETAINED_BACKUP` quarantine retention armed).
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct DurableCopyEvidence<'a> {
    pub selected_uri: Option<&'a str>,
    pub backup_completed_at: Option<&'a str>,
    pub c2_local_backup_armed: bool,
}

impl DurableCopyEvidence<'_> {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "cold-boot restore activation adopts it in a later change"
        )
    )]
    pub(super) fn is_satisfied(&self) -> bool {
        self.selected_uri
            .is_some_and(|uri| StorageUri::parse(uri.trim()).is_ok())
            || self
                .backup_completed_at
                .is_some_and(|ts| ts.trim().parse::<jiff::Timestamp>().is_ok())
            || self.c2_local_backup_armed
    }
}

/// Identity of the standalone regular plaintext disk file selected by ordinary
/// restore (`instance/rootfs.ext4`, matching `launch_prepare.rs:1276-1303`).
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct SelectedPlaintextDisk {
    pub dev: u64,
    pub ino: u64,
    pub len: u64,
}

/// Outcome of the fail-closed plaintext-only eligibility check before any
/// upgrade-specific mutation.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
#[derive(Clone, Debug)]
pub(super) enum PlaintextUpgradeEligibility {
    /// Standalone regular plaintext disk with unanimous source environment
    /// across row, `snapshot.json`, and optional `runtime.json` / `metadata.json`,
    /// plus durable copy evidence; safe to run the cold-boot upgrade.
    Eligible {
        source_execution: ExecutionMetadata,
        selected_disk: SelectedPlaintextDisk,
    },
    /// Encrypted, composite, conflicting, unknown, or unbacked disk; skip the
    /// upgrade before any mutation and fall through to ordinary E0 restore.
    SkipToOrdinaryE0Restore { reason: String },
}

/// Default host probe for active dm-mapper devices corresponding to a sandbox
/// (`rootfs_dmcrypt.rs:550,657`, `trusted_paths.rs:46`). Fails closed (`true`)
/// on any non-`NotFound` stat error.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
pub(super) fn default_dm_mapper_present(sandbox_id: &str) -> bool {
    [
        format!("/dev/mapper/sbxroot-{sandbox_id}"),
        format!("/dev/mapper/sbxroot-{sandbox_id}-cow"),
    ]
    .iter()
    .any(|path| {
        !matches!(
            crate::rootfs_encryption::path_present(Path::new(path)),
            Ok(false)
        )
    })
}

/// Open canonical `instance/rootfs.ext4` by walking beneath `cache_root` with
/// `openat(..., O_NOFOLLOW | O_CLOEXEC)` on every segment (`<sandbox_id>`,
/// `instance`, `rootfs.ext4`), verifying a single-link regular non-empty file
/// without a LUKS magic header, and returning its `(dev, ino, len)` identity.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
pub(super) fn open_selected_plaintext_disk(
    cache_root: &Path,
    sandbox_id: &str,
) -> Result<SelectedPlaintextDisk, String> {
    use std::io::Read as _;
    use std::os::unix::fs::MetadataExt as _;
    use std::path::Component;

    use nix::fcntl::{OFlag, open, openat};
    use nix::sys::stat::Mode;

    let mut components = Path::new(sandbox_id).components();
    if !matches!(
        (components.next(), components.next()),
        (Some(Component::Normal(_)), None)
    ) {
        return Err(format!(
            "sandbox {sandbox_id:?} is not a single path segment"
        ));
    }

    let cache_dir = std::fs::File::from(
        open(
            cache_root,
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(|error| format!("cache root {} unreadable: {error}", cache_root.display()))?,
    );
    let dir_flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    let sandbox_dir = std::fs::File::from(
        openat(&cache_dir, sandbox_id, dir_flags, Mode::empty()).map_err(|error| {
            format!("sandbox {sandbox_id} directory unreadable or symlinked: {error}")
        })?,
    );
    let instance_dir = std::fs::File::from(
        openat(&sandbox_dir, "instance", dir_flags, Mode::empty()).map_err(|error| {
            format!("sandbox {sandbox_id} instance/ directory unreadable or symlinked: {error}")
        })?,
    );
    let mut file = std::fs::File::from(
        openat(
            &instance_dir,
            "rootfs.ext4",
            OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(|error| {
            format!("sandbox {sandbox_id} open instance/rootfs.ext4 failed: {error}")
        })?,
    );
    let fd_meta = file.metadata().map_err(|error| {
        format!("sandbox {sandbox_id} stat opened instance/rootfs.ext4 failed: {error}")
    })?;
    if !fd_meta.file_type().is_file() {
        return Err(format!(
            "sandbox {sandbox_id} opened instance/rootfs.ext4 is not a regular file"
        ));
    }
    if fd_meta.nlink() != 1 {
        return Err(format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 has {} hard links (expected 1)",
            fd_meta.nlink()
        ));
    }
    if fd_meta.len() == 0 {
        return Err(format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 is empty"
        ));
    }
    let mut magic = [0u8; 6];
    file.read_exact(&mut magic).map_err(|error| {
        format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 header unreadable (size={}): {error}",
            fd_meta.len()
        )
    })?;
    if &magic == b"LUKS\xba\xbe" {
        return Err(format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 starts with LUKS magic header"
        ));
    }
    Ok(SelectedPlaintextDisk {
        dev: fd_meta.dev(),
        ino: fd_meta.ino(),
        len: fd_meta.len(),
    })
}

/// One unified read-only post-staging skip gate (C4) invoked after ordinary
/// staging and before `preserve_disk_without_discard`, on both local and remote
/// routes.
///
/// Requires:
/// 1. Plaintext disk with no conflicting encryption signals (a legacy omitted
///    `encrypted` flag in `snapshot.json` is allowed when non-conflicting).
/// 2. Non-composite standalone disk (reusing `committed_cow_state_present_in`
///    plus pinned `openat(..., O_NOFOLLOW)` single-link regular `instance/rootfs.ext4`).
/// 3. Unanimous source execution across the sandbox row, `snapshot/snapshot.json`,
///    and optional `snapshot/runtime.json` and `metadata.json` when present,
///    plus snapshot sandbox/artifact identity agreement and compiled-environment validation.
/// 4. Durable copy evidence (`selected_uri`, `backup_completed_at`, or C2 local
///    backup protection).
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
pub(super) fn assess_plaintext_upgrade_eligibility(
    cache_root: &Path,
    sandbox: &SandboxRow,
    mapper_present: bool,
    durable_copy: DurableCopyEvidence<'_>,
) -> PlaintextUpgradeEligibility {
    if sandbox.volume_encryption {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} is volume-encrypted; skipping plaintext cold-boot upgrade",
                sandbox.id
            ),
        };
    }
    if mapper_present {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} has conflicting active dm-mapper device despite volume_encryption=false",
                sandbox.id
            ),
        };
    }
    let sandbox_dir = cache_root.join(&sandbox.id);
    for rel in CONFLICTING_ENCRYPTED_FILES {
        match crate::rootfs_encryption::path_present(&sandbox_dir.join(rel)) {
            Ok(false) => {}
            Ok(true) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} has conflicting encrypted artifact {rel} despite volume_encryption=false",
                        sandbox.id
                    ),
                };
            }
            Err(error) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} could not verify absence of encrypted artifact {rel}: {error}",
                        sandbox.id
                    ),
                };
            }
        }
    }
    // Reuse the composite COW state detector (`cow.plain`, `cow.luks`) with
    // fail-closed `path_present`, plus snapshot-side COW files.
    match crate::rootfs_encryption::committed_cow_state_present_in(cache_root, &sandbox.id) {
        Ok(false) => {}
        Ok(true) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!(
                    "sandbox {} has committed composite COW state under instance/; skipping standalone plaintext upgrade",
                    sandbox.id
                ),
            };
        }
        Err(error) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!(
                    "sandbox {} could not verify absence of instance/ composite COW state: {error}",
                    sandbox.id
                ),
            };
        }
    }
    for rel in COMPOSITE_SNAPSHOT_FILES {
        match crate::rootfs_encryption::path_present(&sandbox_dir.join(rel)) {
            Ok(false) => {}
            Ok(true) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} has composite COW disk artifact {rel}; skipping standalone plaintext upgrade",
                        sandbox.id
                    ),
                };
            }
            Err(error) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} could not verify absence of composite COW artifact {rel}: {error}",
                        sandbox.id
                    ),
                };
            }
        }
    }

    // 1. Require known source execution on the sandbox row. A rowless remote
    // restore whose staged row lacks a reliable source environment skips to E0.
    let Some(row_execution) = sandbox.execution_metadata.as_ref() else {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} has no persisted execution metadata; refusing unknown disk",
                sandbox.id
            ),
        };
    };
    if row_execution.environment().is_none() {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} row execution metadata omits environment; refusing unknown disk",
                sandbox.id
            ),
        };
    }

    // 2. Inspect `snapshot/snapshot.json` for encryption conflicts, snapshot
    // identity, and source execution agreement. A legacy omitted `encrypted`
    // field is allowed when it does not conflict with other signals, while
    // `encrypted: true`, non-boolean `encrypted`, `rootfs_encryption_source`,
    // or non-false/malformed `sandbox.volume_encryption` skips.
    let snapshot_json_path = sandbox_dir.join("snapshot/snapshot.json");
    let snapshot_raw = match std::fs::read(&snapshot_json_path) {
        Ok(bytes) => bytes,
        Err(error) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!("sandbox {} snapshot.json unreadable: {error}", sandbox.id),
            };
        }
    };
    let snapshot_value: serde_json::Value = match serde_json::from_slice(&snapshot_raw) {
        Ok(value) => value,
        Err(error) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!("sandbox {} snapshot.json invalid: {error}", sandbox.id),
            };
        }
    };
    if let Some(enc) = snapshot_value.get("encrypted") {
        match enc.as_bool() {
            Some(true) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} snapshot.json marks encrypted=true (LUKS-pair)",
                        sandbox.id
                    ),
                };
            }
            Some(false) => {}
            None => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} snapshot.json has non-boolean encrypted field",
                        sandbox.id
                    ),
                };
            }
        }
    }
    if let Some(sbx_val) = snapshot_value.get("sandbox")
        && !sbx_val.is_null()
    {
        let Some(sbx_obj) = sbx_val.as_object() else {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!(
                    "sandbox {} snapshot.json has malformed non-object sandbox field",
                    sandbox.id
                ),
            };
        };
        if let Some(vol_enc) = sbx_obj.get("volume_encryption") {
            match vol_enc.as_bool() {
                Some(false) => {}
                Some(true) => {
                    return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                        reason: format!(
                            "sandbox {} snapshot.json sandbox.volume_encryption=true conflicts with plaintext upgrade",
                            sandbox.id
                        ),
                    };
                }
                None => {
                    return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                        reason: format!(
                            "sandbox {} snapshot.json has non-boolean sandbox.volume_encryption field",
                            sandbox.id
                        ),
                    };
                }
            }
        }
    }
    let snapshot_meta: crate::snapshot_upload::SnapshotMeta =
        match serde_json::from_slice(&snapshot_raw) {
            Ok(meta) => meta,
            Err(error) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} snapshot.json missing versioned SnapshotMeta: {error}",
                        sandbox.id
                    ),
                };
            }
        };
    if snapshot_meta.rootfs_encryption_source.is_some() {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json declares rootfs_encryption_source; refusing plaintext upgrade",
                sandbox.id
            ),
        };
    }
    if snapshot_meta.sandbox_id != sandbox.id {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json belongs to {}",
                sandbox.id, snapshot_meta.sandbox_id
            ),
        };
    }
    if let Some(kind) = snapshot_meta.artifact_kind
        && kind != ArtifactKind::Full
    {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json has non-full artifact_kind {kind:?}",
                sandbox.id
            ),
        };
    }
    if let Some(origin) = snapshot_meta.artifact_origin
        && origin != ArtifactOrigin::Suspend
    {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json has non-suspend artifact_origin {origin:?}",
                sandbox.id
            ),
        };
    }
    if let Some(pinned_artifact_id) = sandbox.current_local_artifact_id
        && snapshot_meta.local_artifact_id != Some(pinned_artifact_id)
    {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json local_artifact_id {:?} disagrees with pinned row artifact {}",
                sandbox.id, snapshot_meta.local_artifact_id, pinned_artifact_id
            ),
        };
    }
    let host_arch = match super::tail_support::host_architecture() {
        Ok(arch) => arch,
        Err(error) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!("host architecture unavailable: {error}"),
            };
        }
    };
    let snapshot_execution = match snapshot_meta.execution_metadata(host_arch) {
        Ok(meta) => meta.into_execution(),
        Err(error) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!(
                    "sandbox {} snapshot.json execution metadata invalid: {error}",
                    sandbox.id
                ),
            };
        }
    };
    if snapshot_execution.environment().is_none() || row_execution != &snapshot_execution {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} row execution ({:?}) disagrees with snapshot.json ({:?})",
                sandbox.id,
                row_execution.environment(),
                snapshot_execution.environment(),
            ),
        };
    }

    // 3. Inspect optional `snapshot/runtime.json` when present (clean remote
    // staging and ordinary suspend checkpoints omit it and rely on versioned
    // `snapshot.json`); reject unreadable, malformed, or disagreeing overrides.
    let runtime_json_path = sandbox_dir.join("snapshot/runtime.json");
    match std::fs::read(&runtime_json_path) {
        Ok(runtime_raw) => {
            let runtime_execution = match serde_json::from_slice::<
                pplx_space_execution_spec::SnapshotExecutionMetadata,
            >(&runtime_raw)
            {
                Ok(meta) => meta.into_execution(),
                Err(error) => {
                    return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                        reason: format!(
                            "sandbox {} snapshot/runtime.json invalid: {error}",
                            sandbox.id
                        ),
                    };
                }
            };
            if runtime_execution.environment().is_none() || row_execution != &runtime_execution {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} row execution ({:?}) disagrees with snapshot/runtime.json ({:?})",
                        sandbox.id,
                        row_execution.environment(),
                        runtime_execution.environment(),
                    ),
                };
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!(
                    "sandbox {} snapshot/runtime.json unreadable: {error}",
                    sandbox.id
                ),
            };
        }
    }

    // 4. Verify `metadata.json` when present so it cannot conflict either.
    let metadata_path = sandbox_dir.join("metadata.json");
    match crate::rootfs_encryption::path_present(&metadata_path) {
        Ok(false) => {}
        Err(error) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!(
                    "sandbox {} source metadata {} stat failed: {error}",
                    sandbox.id,
                    metadata_path.display()
                ),
            };
        }
        Ok(true) => {
            let raw = match std::fs::read(&metadata_path) {
                Ok(bytes) => bytes,
                Err(error) => {
                    return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                        reason: format!(
                            "sandbox {} source metadata {} unreadable: {error}",
                            sandbox.id,
                            metadata_path.display()
                        ),
                    };
                }
            };
            let artifact: SandboxArtifactMetadata = match serde_json::from_slice(&raw) {
                Ok(artifact) => artifact,
                Err(error) => {
                    return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                        reason: format!(
                            "sandbox {} source metadata {} invalid: {error}",
                            sandbox.id,
                            metadata_path.display()
                        ),
                    };
                }
            };
            if artifact.sandbox_id.to_string() != sandbox.id {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} source metadata belongs to {}",
                        sandbox.id, artifact.sandbox_id
                    ),
                };
            }
            if artifact.execution.environment().is_none() || row_execution != &artifact.execution {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} row execution disagrees with disk metadata.json",
                        sandbox.id
                    ),
                };
            }
        }
    }

    let catalog =
        match CompiledEnvironment::cached_for_architecture(row_execution.guest().architecture) {
            Ok(catalog) => catalog,
            Err(error) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!("compiled catalog unavailable: {error}"),
                };
            }
        };
    let Some(compiled) = CompiledEnvironment::of_execution(catalog, row_execution) else {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} source execution does not match a known compiled environment",
                sandbox.id
            ),
        };
    };
    if let Err(error) = compiled.definition().check_execution(row_execution) {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} source execution violates compiled environment contract: {error}",
                sandbox.id
            ),
        };
    }

    // 5. Require durable copy evidence before any upgrade mutation.
    if !durable_copy.is_satisfied() {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} lacks durable copy evidence (no valid selected_uri, backup_completed_at, or C2 local backup)",
                sandbox.id
            ),
        };
    }

    // 6. Verify the canonical standalone regular plaintext disk file (including
    //    pinned no-follow traversal and LUKS magic header rejection on the opened fd).
    let selected_disk = match open_selected_plaintext_disk(cache_root, &sandbox.id) {
        Ok(disk) => disk,
        Err(reason) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason };
        }
    };

    PlaintextUpgradeEligibility::Eligible {
        source_execution: row_execution.clone(),
        selected_disk,
    }
}

#[cfg(test)]
mod eligibility_tests;
#[cfg(test)]
mod tests;
