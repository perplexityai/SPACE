//! Read-only evidence for starting a v2 drain. Not a termination guard.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use axum::http::StatusCode;
use pplx_space_accounts::NodeId;
use pplx_space_cluster_pool::{PoolSlotState, drain_preview::reservation_evidence};
use pplx_space_node_registration_store::drain_v2::{PreviewNodeIdentity, preview_node};
use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_rpc_contracts::restore_ownership::RESTORE_EXECUTION_OWNERSHIP_TTL;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::{
    StoredSandboxLifecycle,
    drain_terminate::{
        evacuation_verdict::{EvacuationVerdict, ReportedEvacuation, evacuation_verdicts},
        preview_node_references,
    },
};
use pplx_space_sbx_mgr_client::proto::{
    ArtifactKind, DrainEvacuated, DrainFindingCode, DrainOrphanResourceState, DrainPendingReason,
    DrainPreviewEvidence, DrainReport, SandboxCleanupState, SandboxLifecycleState,
};
use serde::Serialize;
use uuid::Uuid;

/// A per-node bound, not a batch size that can truncate a CLEAN verdict, on
/// the evidence that still needs explaining: each list in the node's receipt,
/// less the sandboxes it lists evacuated on a full capture (their entries and
/// suspended rows count toward [`EVACUATED_LIMIT`] instead), and the
/// control-plane references to the node beyond one for each of those
/// evacuations. More answers UNKNOWN, naming the count and the limit.
///
/// What binds both limits is the size of the node's answer. It is decoded
/// twice at tonic's default limit of 4 MiB: by node-api, forwarding it from
/// sandbox-manager (`client_from_channel` in `pplx-space-sbx-mgr-client`),
/// and by the admin API, reading it from node-api (`connect_worker_internal`
/// in `pplx-space-node-api-client`). Neither client raises the limit, and an
/// answer over it fails the call (`node_preview_failed`) instead of giving a
/// verdict. Sandbox-manager cuts the text of each pending, finding and blocked
/// entry to `DRAIN_TEXT_LIMIT` (256) bytes. At both limits, with every field
/// of every row and entry set and that much text in each, the answer encodes
/// to 3,092,494 bytes, under 3 MiB, which keeps a quarter of the 4 MiB as
/// headroom (`a_receipt_at_both_limits_fits_one_node_answer`).
pub(super) const EVIDENCE_LIMIT: usize = 2048;

/// The per-node bound on sandboxes the node's report lists evacuated on a
/// full capture. Each is still proven on its own, on its exact capture, so
/// this bounds the cost of the proof, not what it proves. On the wire each
/// costs about 126 bytes (its row and its entry), about 1 MiB at the limit,
/// which leaves the rest of the answer's 3 MiB budget (see
/// [`EVIDENCE_LIMIT`]) for the lists that carry text. In Postgres, each read
/// takes the IDs as one array parameter in the preview's one read-only
/// snapshot.
pub(super) const EVACUATED_LIMIT: usize = 8192;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Verdict {
    Clean,
    NotClean,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Source {
    Node,
    Postgres,
    Api,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Code {
    Stopped,
    Quarantined,
    CleanupFailed,
    ExternalWait,
    SuspendRefused,
    DiskSpace,
    RowlessArtifact,
    OrphanProcess,
    OrphanCacheDir,
    OrphanRunDir,
    PhantomReference,
    PlacementMismatch,
    UnreleasableReference,
    EvacuationUnrecorded,
    UnsupportedSubstrate,
    MissingInstance,
    StaleHeartbeat,
    UnsupportedVersion,
    MissingReport,
    InvalidEvidence,
    NodeBusy,
    NodeUnreachable,
    NodeReadFailed,
    OrphanInventoryIncomplete,
    PostgresReadFailed,
    EvidenceLimit,
    NodeIdentityChanged,
    DrainInProgress,
    NonV2DrainInProgress,
    OrphanedSeal,
    ActivationInFlight,
    ArtifactInFlight,
    RecheckRequired,
    LifecycleSettling,
    PoolClaimInFlight,
}

impl Code {
    pub(super) fn recorded_drain(identity: &PreviewNodeIdentity) -> Self {
        if identity.drain_engine.as_deref() == Some(pplx_space_node_drain::NODE_DRAIN_ENGINE_V2) {
            Self::DrainInProgress
        } else {
            Self::NonV2DrainInProgress
        }
    }

    /// What the code says about readiness. Only complete evidence of a
    /// blocker a v2 drain wouldn't get past is `NotClean`; every other code
    /// leaves readiness `Unknown`. No code is `Clean`: only a complete check
    /// with no reasons is.
    pub(super) fn verdict(self) -> Verdict {
        match self.class() {
            Class::Blocker => Verdict::NotClean,
            Class::Conflict
            | Class::Unproven
            | Class::ReadFailed
            | Class::Unsupported
            | Class::NoEvidence => Verdict::Unknown,
        }
    }

    /// The status `Readiness::status` answers when this code decides. A
    /// failed node call answers its error's status (`failure_with_refusals`),
    /// and a failed final read answers the read's own status.
    pub(super) fn status(self) -> StatusCode {
        match self.class() {
            Class::Blocker | Class::Unproven => StatusCode::OK,
            Class::Conflict => StatusCode::CONFLICT,
            Class::ReadFailed => StatusCode::INTERNAL_SERVER_ERROR,
            Class::Unsupported => StatusCode::NOT_IMPLEMENTED,
            Class::NoEvidence => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    fn class(self) -> Class {
        match self {
            Self::Stopped
            | Self::Quarantined
            | Self::CleanupFailed
            | Self::ExternalWait
            | Self::SuspendRefused
            | Self::DiskSpace
            | Self::RowlessArtifact
            | Self::OrphanProcess
            | Self::OrphanCacheDir
            | Self::OrphanRunDir
            | Self::PhantomReference
            | Self::PlacementMismatch
            | Self::UnreleasableReference
            | Self::EvacuationUnrecorded
            | Self::UnsupportedSubstrate
            | Self::MissingInstance
            | Self::StaleHeartbeat => Class::Blocker,
            Self::NodeIdentityChanged
            | Self::DrainInProgress
            | Self::NonV2DrainInProgress
            | Self::OrphanedSeal
            | Self::ActivationInFlight
            | Self::ArtifactInFlight
            | Self::RecheckRequired
            | Self::LifecycleSettling
            | Self::PoolClaimInFlight => Class::Conflict,
            Self::InvalidEvidence | Self::OrphanInventoryIncomplete | Self::EvidenceLimit => {
                Class::Unproven
            }
            Self::PostgresReadFailed => Class::ReadFailed,
            Self::UnsupportedVersion => Class::Unsupported,
            // Each arises only where the node sent no report it could use:
            // it didn't answer, answered without a report, or failed the
            // preview (`DrainPreviewError::{Unreachable, NoReport, Failed}`),
            // or was busy with another preview.
            Self::MissingReport | Self::NodeUnreachable | Self::NodeReadFailed | Self::NodeBusy => {
                Class::NoEvidence
            }
        }
    }
}

/// What a reason says about readiness, from the weakest claim on the answer
/// to the strongest. The class decides the status of a check the admin API
/// answers from its readiness; a preview the node failed answers its own
/// error's status instead (`failure_with_refusals`), so
/// `orphan_inventory_incomplete` is a 200 for a receipt without coverage but
/// a 503 `node_preview_failed` when the node failed the preview with that
/// signal. A check's strongest reason decides its status, so
/// incomplete proof outranks a settling conflict, whatever the order that
/// sources reported their facts in, and a failed read outranks both. No
/// class answers 502 or 504: an edge proxy in front of the console can
/// replace those with its own page, and the reasons would be lost.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Class {
    /// Complete evidence of something a v2 drain wouldn't get past: 200,
    /// `not_clean`.
    Blocker,
    /// Work in flight, changed evidence, or a drain or seal that holds the
    /// node, so a check now can't be stable: 409, `unknown`.
    Conflict,
    /// The admin API rejected evidence, from the node's receipt or the
    /// control-plane snapshot, that can't establish readiness: 200,
    /// `unknown`.
    Unproven,
    /// The admin API's own read failed: 500, `unknown`.
    ReadFailed,
    /// The node predates the evidence a check needs: 501, `unknown`.
    Unsupported,
    /// The node gave no usable evidence: 503, `unknown`.
    NoEvidence,
}

#[derive(Debug, Serialize)]
pub(super) struct Reason {
    pub code: Code,
    pub source: Source,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox_id: Option<SandboxId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Default)]
pub(super) struct Readiness {
    reasons: Vec<Reason>,
    orphan_inventory_coverage: Option<OrphanInventoryCoverage>,
    // Present only after both evidence sources completed the cross-check.
    warm_pool_evictions: Option<usize>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum InventoryState {
    Enumerated,
    Absent,
}

impl InventoryState {
    fn from_wire(value: i32) -> Option<Self> {
        match DrainOrphanResourceState::try_from(value).ok()? {
            DrainOrphanResourceState::Enumerated => Some(Self::Enumerated),
            DrainOrphanResourceState::Absent => Some(Self::Absent),
            DrainOrphanResourceState::Unspecified => None,
        }
    }
}

/// Whether the node's diagnostic walk reached each container, as
/// `DrainOrphanInventoryCoverage` in `manager.proto` says: not what they
/// hold. The evidence has no findings for these containers, so
/// `enumerated` doesn't mean clean.
#[derive(Serialize)]
struct OrphanInventoryCoverage {
    gateway_run_dirs: InventoryState,
    root_forward_chain: InventoryState,
}

impl Readiness {
    pub fn push(
        &mut self,
        code: Code,
        source: Source,
        sandbox_id: Option<SandboxId>,
        detail: Option<String>,
    ) {
        self.reasons.push(Reason {
            code,
            source,
            sandbox_id,
            detail,
        });
    }

    /// The reason that makes the answer `unknown` and decides its status:
    /// the first of the strongest class among the reasons that leave
    /// readiness unknown. `None` when every reason is a blocker, or there is
    /// none: a blocker never decides an `unknown` answer.
    fn deciding(&self) -> Option<&Reason> {
        let unknown = || {
            self.reasons
                .iter()
                .filter(|reason| reason.code.verdict() == Verdict::Unknown)
        };
        let strongest = unknown().map(|reason| reason.code.class()).max()?;
        unknown().find(|reason| reason.code.class() == strongest)
    }

    /// Whether the cross-check of both evidence sources ran to completion.
    fn cross_checked(&self) -> bool {
        self.warm_pool_evictions.is_some()
    }

    pub fn status(&self) -> StatusCode {
        match self.deciding() {
            Some(reason) => reason.code.status(),
            // Blockers alone, or nothing: an answer once both sources were
            // cross-checked. A check that stopped short with no reason to
            // say why is one the admin API failed to complete.
            _ if self.cross_checked() => StatusCode::OK,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    pub fn verdict(&self) -> Verdict {
        if self.deciding().is_some() || !self.cross_checked() {
            Verdict::Unknown
        } else if self.reasons.is_empty() {
            Verdict::Clean
        } else {
            Verdict::NotClean
        }
    }

    /// Whether the admin API rejected any evidence. Asked right after the
    /// node's receipt is read, before Postgres, it is the node's evidence.
    pub fn local_evidence_invalid(&self) -> bool {
        !self.rejected_evidence().is_empty()
    }

    /// The reasons for evidence the admin API rejected: what the node sent,
    /// or what the control-plane snapshot holds, can't establish readiness.
    pub fn rejected_evidence(&self) -> Vec<&Reason> {
        self.reasons
            .iter()
            .filter(|reason| reason.code.class() == Class::Unproven)
            .collect()
    }

    /// `body` with the readiness fields, for an answer of `status`. The
    /// verdict comes from the reasons, never from the status the route
    /// answers: a check whose evidence can't establish readiness answers 200
    /// `unknown`.
    pub fn body(self, status: StatusCode, mut body: serde_json::Value) -> serde_json::Value {
        let verdict = self.verdict();
        let fields = body.as_object_mut().expect("preview body is an object");
        // Old consoles look only at the legacy blocked array. Never let a
        // 200 that isn't clean look like a finishable empty report there:
        // `not_clean` lists every reason, and `unknown` names the reason
        // that decided it ahead of the node's own entries.
        if verdict == Verdict::NotClean {
            let blocked = self.reasons.iter().map(legacy_blocked).collect();
            fields.insert("blocked".into(), serde_json::Value::Array(blocked));
        } else if verdict == Verdict::Unknown
            && status == StatusCode::OK
            && let Some(reason) = self.deciding()
        {
            let mut blocked = vec![legacy_blocked(reason)];
            if let Some(serde_json::Value::Array(node)) = fields.remove("blocked") {
                blocked.extend(node);
            }
            fields.insert("blocked".into(), serde_json::Value::Array(blocked));
        }
        if verdict == Verdict::Unknown && !fields.contains_key("error") {
            fields.insert(
                "error".into(),
                serde_json::json!("could not verify v2 drain readiness"),
            );
            if let Some(reason) = self.deciding() {
                let code = if reason.code == Code::DrainInProgress {
                    serde_json::json!(super::drain_preview::DRAIN_IN_PROGRESS_REASON)
                } else {
                    serde_json::json!(reason.code)
                };
                fields.insert("reason".into(), code);
            }
        }
        fields.insert("verdict".into(), serde_json::json!(verdict));
        fields.insert(
            "checked_at".into(),
            serde_json::json!(jiff::Timestamp::now().to_string()),
        );
        fields.insert("reasons".into(), serde_json::json!(self.reasons));
        if let Some(coverage) = self.orphan_inventory_coverage {
            fields.insert(
                "orphan_inventory_coverage".into(),
                serde_json::json!(coverage),
            );
        }
        if let Some(count) = self.warm_pool_evictions {
            fields.insert("warm_pool_evictions".into(), serde_json::json!(count));
        }
        body
    }
}

/// `reason` as a legacy `blocked` entry: its detail, or its code in words.
fn legacy_blocked(reason: &Reason) -> serde_json::Value {
    let code = serde_json::to_value(reason.code).expect("readiness code serializes");
    let text = reason
        .detail
        .clone()
        .unwrap_or_else(|| code.as_str().unwrap_or_default().replace('_', " "));
    serde_json::json!({ "reason": text })
}

pub(super) struct LocalRow {
    pub lifecycle: SandboxLifecycleState,
    pub cleanup: SandboxCleanupState,
    pub pending: BTreeSet<DrainPendingReason>,
}

impl LocalRow {
    pub fn healthy(&self) -> bool {
        self.cleanup == SandboxCleanupState::Unspecified
            && matches!(
                self.lifecycle,
                SandboxLifecycleState::Started
                    | SandboxLifecycleState::Paused
                    | SandboxLifecycleState::Suspended
                    | SandboxLifecycleState::Created
            )
            && self.pending.iter().all(|reason| {
                matches!(
                    reason,
                    DrainPendingReason::DrainWork
                        | DrainPendingReason::WindowSlot
                        | DrainPendingReason::Hold
                        | DrainPendingReason::WarmPoolEviction
                ) || (*reason == DrainPendingReason::LifecycleSettling
                    && self.lifecycle == SandboxLifecycleState::Created)
            })
    }

    fn normal_work(&self) -> bool {
        self.healthy()
            && self.pending.iter().any(|reason| {
                matches!(
                    reason,
                    DrainPendingReason::DrainWork
                        | DrainPendingReason::WindowSlot
                        | DrainPendingReason::Hold
                )
            })
    }
}

pub(super) fn read_node_evidence(
    evidence: &DrainPreviewEvidence,
    report: &DrainReport,
    readiness: &mut Readiness,
) -> BTreeMap<SandboxId, LocalRow> {
    let mut rows = BTreeMap::new();
    readiness.orphan_inventory_coverage =
        evidence
            .orphan_inventory_coverage
            .as_ref()
            .and_then(|coverage| {
                Some(OrphanInventoryCoverage {
                    gateway_run_dirs: InventoryState::from_wire(coverage.gateway_run_dirs)?,
                    root_forward_chain: InventoryState::from_wire(coverage.root_forward_chain)?,
                })
            });
    if readiness.orphan_inventory_coverage.is_none() {
        readiness.push(
            Code::OrphanInventoryIncomplete,
            Source::Node,
            None,
            Some("the node did not establish gateway run directory and root network namespace forward-chain coverage".into()),
        );
    }
    if let Some(detail) = over_limit(evidence, report) {
        readiness.push(Code::EvidenceLimit, Source::Node, None, Some(detail));
        return rows;
    }
    let mut invalid = false;
    for row in &evidence.rows {
        // The non-optional wire field uses zero for no cleanup owner.
        // Validate the raw number; the enum accessor defaults unknown values to zero too.
        let (Ok(id), Ok(lifecycle), Ok(cleanup)) = (
            row.sandbox_id.parse(),
            SandboxLifecycleState::try_from(row.lifecycle),
            SandboxCleanupState::try_from(row.cleanup),
        ) else {
            invalid = true;
            continue;
        };
        if lifecycle == SandboxLifecycleState::Unspecified {
            invalid = true;
            continue;
        }
        invalid |= rows
            .insert(
                id,
                LocalRow {
                    lifecycle,
                    cleanup,
                    pending: BTreeSet::new(),
                },
            )
            .is_some();
        let local_reason = match (lifecycle, cleanup) {
            (SandboxLifecycleState::Stopped, _) => Some(Code::Stopped),
            (SandboxLifecycleState::Quarantined, _) => Some(Code::Quarantined),
            (_, SandboxCleanupState::Failed) => Some(Code::CleanupFailed),
            (_, SandboxCleanupState::Required) => Some(Code::LifecycleSettling),
            (
                SandboxLifecycleState::Creating
                | SandboxLifecycleState::Starting
                | SandboxLifecycleState::Stopping
                | SandboxLifecycleState::Deleting
                | SandboxLifecycleState::Pausing
                | SandboxLifecycleState::Resuming
                | SandboxLifecycleState::Checkpointing
                | SandboxLifecycleState::Suspending
                | SandboxLifecycleState::Restoring,
                _,
            ) => Some(Code::LifecycleSettling),
            _ => None,
        };
        if let Some(code) = local_reason {
            readiness.push(code, Source::Node, Some(id), None);
        }
    }
    for finding in &evidence.findings {
        let code = match DrainFindingCode::try_from(finding.code) {
            Ok(DrainFindingCode::RowlessArtifact) => Code::RowlessArtifact,
            Ok(DrainFindingCode::OrphanProcess) => Code::OrphanProcess,
            Ok(DrainFindingCode::OrphanCacheDir) => Code::OrphanCacheDir,
            Ok(DrainFindingCode::OrphanRunDir) => Code::OrphanRunDir,
            Ok(DrainFindingCode::Unspecified) | Err(_) => {
                invalid = true;
                continue;
            }
        };
        let id = match finding.sandbox_id.as_deref().map(str::parse).transpose() {
            Ok(id) => id,
            Err(_) => {
                invalid = true;
                continue;
            }
        };
        readiness.push(
            code,
            Source::Node,
            id,
            Some(finding.detail.clone()).filter(|text| !text.is_empty()),
        );
    }
    // Fail closed if the node reported a blocker that the typed evidence
    // does not account for, rather than reinterpreting its display string.
    invalid |= report.blocked.len() != evidence.findings.len();
    for pending in &report.pending {
        let (Ok(id), Ok(reason)) = (
            pending.sandbox_id.parse::<SandboxId>(),
            DrainPendingReason::try_from(pending.reason_code),
        ) else {
            invalid = true;
            continue;
        };
        let lifecycle = rows.get_mut(&id).map(|row| {
            row.pending.insert(reason);
            row.lifecycle
        });
        // Activation, artifact producers, or evidence rechecks can surface
        // before a row exists. They still prevent a stable verdict.
        if lifecycle.is_none()
            && !matches!(
                reason,
                DrainPendingReason::ActivationInFlight
                    | DrainPendingReason::ArtifactInFlight
                    | DrainPendingReason::RecheckRequired
            )
        {
            invalid = true;
            continue;
        }
        let code = match reason {
            DrainPendingReason::DrainWork
            | DrainPendingReason::WindowSlot
            | DrainPendingReason::Hold
            | DrainPendingReason::WarmPoolEviction => continue,
            DrainPendingReason::Stopped => Code::Stopped,
            DrainPendingReason::Quarantined => Code::Quarantined,
            DrainPendingReason::CleanupFailed => Code::CleanupFailed,
            DrainPendingReason::InvalidSuspendedPin => Code::ExternalWait,
            DrainPendingReason::DiskSpace => Code::DiskSpace,
            DrainPendingReason::SuspendRefused => Code::SuspendRefused,
            DrainPendingReason::ActivationInFlight => Code::ActivationInFlight,
            DrainPendingReason::ArtifactInFlight => Code::ArtifactInFlight,
            DrainPendingReason::RecheckRequired => Code::RecheckRequired,
            DrainPendingReason::LifecycleSettling
                if lifecycle == Some(SandboxLifecycleState::Created) =>
            {
                continue;
            }
            DrainPendingReason::LifecycleSettling => Code::LifecycleSettling,
            DrainPendingReason::Unspecified => {
                invalid = true;
                continue;
            }
        };
        readiness.push(
            code,
            Source::Node,
            Some(id),
            Some(pending.reason.clone()).filter(|text| !text.is_empty()),
        );
    }
    if invalid {
        readiness.push(Code::InvalidEvidence, Source::Node, None, None);
    }
    rows
}

/// What in the receipt exceeds its limits, if anything, each with its count
/// and the limit it exceeds: more than [`EVACUATED_LIMIT`] sandboxes listed
/// evacuated on a full capture, or more than [`EVIDENCE_LIMIT`] in any list
/// once each such sandbox's first entry and suspended row are set aside.
/// A sandbox is the parsed ID, as everywhere else in the check, so one listed
/// under several spellings is set aside once. Setting them aside changes
/// only the counting: every entry and row is still checked.
fn over_limit(evidence: &DrainPreviewEvidence, report: &DrainReport) -> Option<String> {
    let evacuated: HashSet<SandboxId> = report
        .evacuated
        .iter()
        .filter_map(full_capture)
        .map(|(id, _)| id)
        .collect();
    let evacuated_rows: HashSet<SandboxId> = evidence
        .rows
        .iter()
        .filter(|row| row.lifecycle == i32::from(SandboxLifecycleState::Suspended))
        .filter_map(|row| row.sandbox_id.parse().ok())
        .filter(|id| evacuated.contains(id))
        .collect();
    [
        (
            "sandboxes listed evacuated on a full capture",
            evacuated.len(),
            ("evacuated", EVACUATED_LIMIT),
        ),
        (
            "other rows",
            evidence.rows.len() - evacuated_rows.len(),
            ("evidence", EVIDENCE_LIMIT),
        ),
        (
            "other evacuated entries",
            report.evacuated.len() - evacuated.len(),
            ("evidence", EVIDENCE_LIMIT),
        ),
        (
            "pending entries",
            report.pending.len(),
            ("evidence", EVIDENCE_LIMIT),
        ),
        (
            "blocked entries",
            report.blocked.len(),
            ("evidence", EVIDENCE_LIMIT),
        ),
        (
            "findings",
            evidence.findings.len(),
            ("evidence", EVIDENCE_LIMIT),
        ),
    ]
    .into_iter()
    .filter(|&(_, count, (_, limit))| count > limit)
    .map(|(what, count, (name, limit))| {
        format!(
            "{count} {what}, {} over the {name} limit of {limit}",
            count - limit
        )
    })
    .reduce(|all, next| format!("{all}; {next}"))
}

/// The sandbox and capture of a reported evacuation of a full capture, when
/// both parse.
fn full_capture(entry: &DrainEvacuated) -> Option<(SandboxId, Uuid)> {
    match (
        entry.sandbox_id.parse(),
        entry.artifact_id.parse(),
        ArtifactKind::try_from(entry.artifact_kind),
    ) {
        (Ok(id), Ok(artifact), Ok(ArtifactKind::Full)) => Some((id, artifact)),
        _ => None,
    }
}

pub(super) async fn read_postgres(
    db: &Db,
    node_id: NodeId,
    initial: &PreviewNodeIdentity,
    local: &BTreeMap<SandboxId, LocalRow>,
    report: &DrainReport,
    readiness: &mut Readiness,
) -> Result<(), DbError> {
    let mut tx = db.begin_snapshot().await?;
    let Some(final_read) = preview_node(&mut tx, node_id).await? else {
        readiness.push(Code::NodeIdentityChanged, Source::Postgres, None, None);
        return Ok(());
    };
    if final_read.identity != *initial {
        let code = if final_read.identity.has_drain() {
            Code::recorded_drain(&final_read.identity)
        } else {
            Code::NodeIdentityChanged
        };
        readiness.push(code, Source::Postgres, None, None);
        return Ok(());
    }

    let identity = &final_read.identity;
    let supported_substrate = super::drain_v2::drain_v2_drains_substrate(identity.managed_by);
    let node_name = identity
        .k8s_node_name
        .as_deref()
        .filter(|name| !name.is_empty());
    if let Err(refusal) = supported_substrate {
        readiness.push(
            Code::UnsupportedSubstrate,
            Source::Api,
            None,
            Some(refusal.message.to_owned()),
        );
    } else if node_name.is_none() || identity.k8s_node_uid.as_deref().is_none_or(str::is_empty) {
        readiness.push(
            Code::InvalidEvidence,
            Source::Postgres,
            None,
            Some("the node's Kubernetes name or UID is not recorded".into()),
        );
        return Ok(());
    }
    if let Err(refusal) =
        super::drain_v2::drain_v2_needs_instance(super::drain_preview::recorded_instance(identity))
    {
        readiness.push(
            Code::MissingInstance,
            Source::Api,
            None,
            Some(refusal.message.to_owned()),
        );
    }
    if !final_read.heartbeat_fresh {
        readiness.push(Code::StaleHeartbeat, Source::Postgres, None, None);
    }

    // The report's evacuations, parsed and checked before anything uses
    // them: the preview proves a listed row only on the exact capture
    // listed, so a sandbox with an entry that doesn't parse, or with two
    // different captures, is never read as unlisted, and its placement
    // isn't released.
    let mut candidates = BTreeMap::<SandboxId, Uuid>::new();
    let mut unproven = BTreeSet::<SandboxId>::new();
    for entry in &report.evacuated {
        let Some((id, artifact)) = full_capture(entry) else {
            if let Ok(id) = entry.sandbox_id.parse() {
                unproven.insert(id);
            }
            readiness.push(
                Code::InvalidEvidence,
                Source::Node,
                None,
                Some("invalid reported evacuation".into()),
            );
            continue;
        };
        if candidates
            .insert(id, artifact)
            .is_some_and(|previous| previous != artifact)
        {
            unproven.insert(id);
            readiness.push(
                Code::InvalidEvidence,
                Source::Node,
                Some(id),
                Some("conflicting reported artifacts".into()),
            );
        }
    }
    let listed: HashMap<SandboxId, Uuid> = candidates
        .iter()
        .filter(|(id, _)| !unproven.contains(id))
        .map(|(&id, &artifact)| (id, artifact))
        .collect();
    let evidence = preview_node_references(
        &mut tx,
        node_id,
        node_name,
        &listed,
        i64::try_from(RESTORE_EXECUTION_OWNERSHIP_TTL.as_secs()).unwrap_or(i64::MAX),
        // `EVIDENCE_LIMIT` references, plus one for each listed evacuation,
        // whether or not its sandbox references the node: at most
        // `EVIDENCE_LIMIT + EVACUATED_LIMIT` rows, each still checked.
        u32::try_from(EVIDENCE_LIMIT + listed.len()).expect("readiness limit fits in u32"),
    )
    .await?;
    if evidence.overflow {
        readiness.push(
            Code::EvidenceLimit,
            Source::Postgres,
            None,
            Some(format!(
                "more than {} control-plane references to the node: the evidence limit of \
                 {EVIDENCE_LIMIT} and one for each of the {} listed evacuations",
                EVIDENCE_LIMIT + listed.len(),
                listed.len()
            )),
        );
        return Ok(());
    }
    let mut references = BTreeMap::new();
    for reference in evidence.rows {
        let lifecycle = match reference.lifecycle.transpose() {
            Ok(lifecycle) => lifecycle,
            Err(error) => {
                readiness.push(
                    Code::InvalidEvidence,
                    Source::Postgres,
                    Some(reference.sandbox_id),
                    Some(error.to_string()),
                );
                continue;
            }
        };
        references.insert(
            reference.sandbox_id,
            Reference {
                lifecycle,
                active_node_id: reference
                    .holds_active
                    .then_some(node_id)
                    .or(reference.active_node_id.filter(|&id| id != node_id)),
                target_node_id: reference
                    .holds_target
                    .then_some(node_id)
                    .or(reference.target_node_id.filter(|&id| id != node_id)),
                active_execution_here: reference.executions_on_node == 1,
                conflicting_execution: reference.active_executions != reference.executions_on_node
                    || reference.executions_on_node > 1,
                activation_in_flight: reference.activation_in_flight,
                restore_in_flight: reference.restore_in_flight,
                release_covers_references: reference.releases_placement
                    && !unproven.contains(&reference.sandbox_id)
                    && (reference.executions_on_node == 0
                        || (reference.executions_on_node == 1
                            && reference.source_execution_id.is_some())),
            },
        );
    }
    let local_ids = local.keys().copied().collect::<Vec<_>>();
    let reservations = reservation_evidence(&mut tx, &local_ids).await?;
    let mut slots = BTreeMap::new();
    for slot in &reservations {
        let id = slot.reserved_sandbox_id;
        if slots
            .insert(
                id,
                PoolSlot {
                    state: slot.state,
                    node_name: slot.k8s_node_name.as_deref(),
                    has_claim: slot.claim_id.is_some(),
                },
            )
            .is_some()
        {
            readiness.push(
                Code::InvalidEvidence,
                Source::Postgres,
                Some(id),
                Some("multiple warm-pool reservations for the same sandbox".into()),
            );
        }
    }
    let candidates = candidates
        .into_iter()
        .map(|(sandbox_id, artifact_id)| ReportedEvacuation {
            sandbox_id,
            artifact_id,
        })
        .collect::<Vec<_>>();
    let verdicts = evacuation_verdicts(&mut tx, node_id, &candidates).await?;
    tx.commit().await?;
    let mut evacuated = BTreeSet::new();
    for (ReportedEvacuation { sandbox_id: id, .. }, verdict) in candidates.into_iter().zip(verdicts)
    {
        match verdict {
            EvacuationVerdict::Released(_) => {
                evacuated.insert(id);
            }
            EvacuationVerdict::Holds(detail) => readiness.push(
                Code::EvacuationUnrecorded,
                Source::Postgres,
                Some(id),
                Some(detail),
            ),
        }
    }
    cross_check(
        node_id,
        node_name,
        local,
        &references,
        &slots,
        &evacuated,
        readiness,
    );
    Ok(())
}

/// The store returns fence holders and the facts needed to explain them.
/// In particular, a release can only clear the exact placement and source
/// execution that the drain's pin repair would release, by its own proof.
pub(super) struct Reference {
    pub lifecycle: Option<StoredSandboxLifecycle>,
    pub active_node_id: Option<NodeId>,
    pub target_node_id: Option<NodeId>,
    pub active_execution_here: bool,
    pub conflicting_execution: bool,
    pub activation_in_flight: bool,
    pub restore_in_flight: bool,
    pub release_covers_references: bool,
}

pub(super) struct PoolSlot<'a> {
    pub state: PoolSlotState,
    pub node_name: Option<&'a str>,
    pub has_claim: bool,
}

fn coherent_resident(node_id: NodeId, reference: &Reference, row: &LocalRow) -> bool {
    let pg_state = reference.lifecycle;
    let matching_lifecycle = matches!(
        (row.lifecycle, pg_state),
        (
            SandboxLifecycleState::Started,
            Some(StoredSandboxLifecycle::Live(SandboxLifecycle::Started))
        ) | (
            SandboxLifecycleState::Paused,
            Some(StoredSandboxLifecycle::Live(SandboxLifecycle::Paused))
        ) | (
            SandboxLifecycleState::Suspended,
            Some(StoredSandboxLifecycle::Live(SandboxLifecycle::Suspended))
        )
    );
    let suspended = row.lifecycle == SandboxLifecycleState::Suspended;
    matching_lifecycle
        && row.normal_work()
        && reference.active_node_id == Some(node_id)
        && reference
            .target_node_id
            .is_none_or(|target| target == node_id)
        && (suspended || reference.active_execution_here)
        && !reference.conflicting_execution
        && !reference.activation_in_flight
        && !(suspended && reference.restore_in_flight)
}

/// Cross-check by ID, never by ID alone. The local and SQL reads aren't an
/// atomic cross-store snapshot; a disagreement is not proof of readiness.
pub(super) fn cross_check(
    node_id: NodeId,
    node_name: Option<&str>,
    local: &BTreeMap<SandboxId, LocalRow>,
    references: &BTreeMap<SandboxId, Reference>,
    slots: &BTreeMap<SandboxId, PoolSlot<'_>>,
    evacuated: &BTreeSet<SandboxId>,
    readiness: &mut Readiness,
) {
    let mut warm_pool_evictions = 0;
    let ids: BTreeSet<_> = local.keys().chain(references.keys()).copied().collect();
    for id in ids {
        let row = local.get(&id);
        let reference = references.get(&id);
        let slot = slots.get(&id);
        let is_resident = match (reference, row) {
            (Some(reference), Some(row)) => coherent_resident(node_id, reference, row),
            _ => false,
        };
        let push = |readiness: &mut Readiness, code, source| {
            readiness.push(code, source, Some(id), None);
        };
        let pg_blocker = reference.and_then(|reference| match reference.lifecycle {
            Some(StoredSandboxLifecycle::Live(SandboxLifecycle::Stopped)) => Some(Code::Stopped),
            Some(StoredSandboxLifecycle::Live(SandboxLifecycle::Quarantined)) => {
                Some(Code::Quarantined)
            }
            _ => None,
        });
        if let Some(blocker) = pg_blocker {
            push(readiness, blocker, Source::Postgres);
        }
        let in_flight = reference.and_then(|reference| {
            if reference.activation_in_flight {
                Some(Code::ActivationInFlight)
            } else if reference.restore_in_flight
                && !matches!(
                    reference.lifecycle,
                    Some(StoredSandboxLifecycle::Live(
                        SandboxLifecycle::Started | SandboxLifecycle::Paused
                    ))
                )
            {
                Some(Code::LifecycleSettling)
            } else {
                None
            }
        });
        if let Some(code) = in_flight {
            push(readiness, code, Source::Postgres);
        }
        if slot.is_some_and(|slot| slot.state == PoolSlotState::Claimed) && !is_resident {
            push(readiness, Code::PoolClaimInFlight, Source::Postgres);
        }
        let locally_held = row.is_some_and(|row| {
            matches!(
                row.lifecycle,
                SandboxLifecycleState::Stopped | SandboxLifecycleState::Quarantined
            ) || row.cleanup == SandboxCleanupState::Failed
        });
        if pg_blocker.is_some() || locally_held {
            continue;
        }

        if let Some(slot) = slot {
            match slot.state {
                PoolSlotState::Warming | PoolSlotState::Ready => {
                    if reference.is_some() {
                        push(readiness, Code::UnreleasableReference, Source::Postgres);
                    } else if slot.has_claim
                        || slot.node_name.is_some_and(|name| Some(name) != node_name)
                        || (slot.state == PoolSlotState::Ready && slot.node_name.is_none())
                    {
                        push(readiness, Code::PlacementMismatch, Source::Postgres);
                    } else if row.is_some_and(|row| row.lifecycle == SandboxLifecycleState::Created)
                    {
                        push(readiness, Code::LifecycleSettling, Source::Node);
                    } else if row.is_some_and(LocalRow::healthy) {
                        warm_pool_evictions += 1;
                    }
                    // An unhealthy row's reasons still apply. A pool slot
                    // never makes a blocker or a transient safe.
                    continue;
                }
                PoolSlotState::Claimed if !is_resident => continue,
                _ => {}
            }
        }

        if let Some(reference) = reference {
            if in_flight.is_none()
                && !is_resident
                && !(reference.release_covers_references
                    && row.is_none_or(|row| {
                        matches!(
                            row.lifecycle,
                            SandboxLifecycleState::Suspended | SandboxLifecycleState::Failed
                        )
                    }))
            {
                let placement_is_here = reference.active_node_id == Some(node_id)
                    || reference.target_node_id == Some(node_id);
                let code = match (placement_is_here, row.is_some()) {
                    (false, _) => Code::UnreleasableReference,
                    (true, false) => Code::PhantomReference,
                    (true, true) => Code::PlacementMismatch,
                };
                push(readiness, code, Source::Postgres);
            }
        } else if let Some(row) = row {
            match row.lifecycle {
                SandboxLifecycleState::Failed => {}
                SandboxLifecycleState::Suspended if evacuated.contains(&id) => {}
                SandboxLifecycleState::Created if row.healthy() => {
                    push(readiness, Code::ExternalWait, Source::Node)
                }
                SandboxLifecycleState::Started
                | SandboxLifecycleState::Paused
                | SandboxLifecycleState::Suspended
                    if row.healthy() =>
                {
                    push(readiness, Code::PlacementMismatch, Source::Postgres)
                }
                _ => {}
            }
        }
    }
    readiness.warm_pool_evictions = Some(warm_pool_evictions);
}

#[cfg(test)]
mod tests {
    use super::*;
    use pplx_space_sbx_mgr_client::DRAIN_TEXT_LIMIT;
    use pplx_space_sbx_mgr_client::proto::{
        DrainBlocked, DrainFinding, DrainOrphanInventoryCoverage, DrainPending, DrainPreviewRow,
        DrainWait, PreviewDrainNodeResponse,
    };

    fn evaluate(
        lifecycle: SandboxLifecycleState,
        pending: Option<DrainPendingReason>,
    ) -> (StatusCode, serde_json::Value) {
        evaluate_wire(
            lifecycle.into(),
            SandboxCleanupState::Unspecified.into(),
            pending,
        )
    }

    fn evaluate_wire(
        lifecycle: i32,
        cleanup: i32,
        pending: Option<DrainPendingReason>,
    ) -> (StatusCode, serde_json::Value) {
        let sandbox_id = SandboxId::new().to_string();
        let evidence = DrainPreviewEvidence {
            orphan_inventory_coverage: Some(DrainOrphanInventoryCoverage {
                gateway_run_dirs: DrainOrphanResourceState::Enumerated.into(),
                root_forward_chain: DrainOrphanResourceState::Enumerated.into(),
            }),
            rows: vec![DrainPreviewRow {
                sandbox_id: sandbox_id.clone(),
                lifecycle,
                pool_member: false,
                cleanup,
            }],
            ..Default::default()
        };
        let report = DrainReport {
            pending: pending
                .into_iter()
                .map(|reason| DrainPending {
                    sandbox_id: sandbox_id.clone(),
                    reason_code: reason.into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let mut readiness = Readiness::default();
        read_node_evidence(&evidence, &report, &mut readiness);
        readiness.warm_pool_evictions = Some(0);
        let status = readiness.status();
        (
            status,
            readiness.body(status, serde_json::json!({ "blocked": [] })),
        )
    }

    /// The strongest class decides the status, the verdict and the
    /// `reason`, whatever order the reasons arrived in: rejected evidence
    /// outranks a blocker and a settling conflict (200 `unknown`, naming the
    /// rejected code), and no usable evidence outranks rejected evidence
    /// (503). A blocker never names the `reason` of an `unknown` answer,
    /// even one whose cross-check didn't run.
    #[test]
    fn the_strongest_class_decides_the_status_verdict_and_reason() {
        let answer = |codes: &[Code], cross_checked: bool| {
            let mut readiness = Readiness::default();
            for &code in codes {
                readiness.push(code, Source::Node, None, None);
            }
            if cross_checked {
                readiness.warm_pool_evictions = Some(0);
            }
            let status = readiness.status();
            let body = readiness.body(status, serde_json::json!({}));
            (status, body["verdict"].clone(), body.get("reason").cloned())
        };
        let unproven_over_blocker = &[Code::Stopped, Code::InvalidEvidence][..];
        let unproven_over_conflict = &[Code::LifecycleSettling, Code::EvidenceLimit][..];
        let no_evidence_over_unproven =
            &[Code::OrphanInventoryIncomplete, Code::NodeUnreachable][..];
        for (codes, cross_checked, status, verdict, reason) in [
            (
                unproven_over_blocker,
                true,
                StatusCode::OK,
                "unknown",
                Some("invalid_evidence"),
            ),
            (
                unproven_over_conflict,
                true,
                StatusCode::OK,
                "unknown",
                Some("evidence_limit"),
            ),
            (
                no_evidence_over_unproven,
                true,
                StatusCode::SERVICE_UNAVAILABLE,
                "unknown",
                Some("node_unreachable"),
            ),
            (
                &[Code::Stopped, Code::LifecycleSettling][..],
                true,
                StatusCode::CONFLICT,
                "unknown",
                Some("lifecycle_settling"),
            ),
            (
                &[Code::Stopped][..],
                true,
                StatusCode::OK,
                "not_clean",
                None,
            ),
            (
                &[Code::Stopped][..],
                false,
                StatusCode::INTERNAL_SERVER_ERROR,
                "unknown",
                None,
            ),
        ] {
            for order in [codes.to_vec(), codes.iter().rev().copied().collect()] {
                assert_eq!(
                    answer(&order, cross_checked),
                    (
                        status,
                        serde_json::json!(verdict),
                        reason.map(|r| serde_json::json!(r))
                    ),
                    "{order:?}, cross-checked: {cross_checked}"
                );
            }
        }
    }

    #[test]
    fn zero_cleanup_means_no_owner_but_unknown_enums_are_invalid() {
        let started = SandboxLifecycleState::Started.into();
        for (lifecycle, cleanup) in [(started, -1), (0, 0), (-1, 0)] {
            let (status, body) = evaluate_wire(lifecycle, cleanup, None);
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body["verdict"], "unknown");
            assert_eq!(body["reasons"][0]["code"], "invalid_evidence");
        }

        let (status, body) = evaluate_wire(started, 0, None);
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["verdict"], "clean");
        assert_eq!(body["reasons"], serde_json::json!([]));
    }

    #[test]
    fn canonical_cleanup_and_quarantine_keep_their_readiness_meaning() {
        for (lifecycle, cleanup, status, verdict, reason) in [
            (
                SandboxLifecycleState::Started,
                SandboxCleanupState::Required,
                StatusCode::CONFLICT,
                "unknown",
                "lifecycle_settling",
            ),
            (
                SandboxLifecycleState::Started,
                SandboxCleanupState::Failed,
                StatusCode::OK,
                "not_clean",
                "cleanup_failed",
            ),
            (
                SandboxLifecycleState::Quarantined,
                SandboxCleanupState::Unspecified,
                StatusCode::OK,
                "not_clean",
                "quarantined",
            ),
        ] {
            let (actual, body) = evaluate_wire(lifecycle.into(), cleanup.into(), None);
            assert_eq!(actual, status);
            assert_eq!(body["verdict"], verdict);
            assert_eq!(body["reasons"][0]["code"], reason);
        }
    }

    #[test]
    fn a_node_only_stopped_row_blocks_and_projects_into_legacy_blocked() {
        let (status, body) = evaluate(SandboxLifecycleState::Stopped, None);
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["verdict"], "not_clean");
        assert_eq!(body["reasons"][0]["code"], "stopped");
        assert_eq!(body["blocked"][0]["reason"], "stopped");
    }

    #[test]
    fn settling_is_unknown_even_with_a_known_blocker() {
        let (status, body) = evaluate(
            SandboxLifecycleState::Stopped,
            Some(DrainPendingReason::ActivationInFlight),
        );
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["verdict"], "unknown");
        assert_eq!(body["reasons"][0]["code"], "stopped");
        assert_eq!(body["reasons"][1]["code"], "activation_in_flight");
    }

    #[test]
    fn an_unrecognized_pending_reason_is_not_complete_evidence() {
        let (status, body) = evaluate(
            SandboxLifecycleState::Started,
            Some(DrainPendingReason::Unspecified),
        );
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["verdict"], "unknown");
        assert_eq!(body["reasons"][0]["code"], "invalid_evidence");
    }

    #[test]
    fn a_postgres_blocker_does_not_hide_activation_in_flight() {
        let node_id = NodeId::new();
        let mut readiness = Readiness::default();
        cross_check(
            node_id,
            Some("worker"),
            &BTreeMap::new(),
            &BTreeMap::from([(
                SandboxId::new(),
                Reference {
                    lifecycle: Some(StoredSandboxLifecycle::Live(SandboxLifecycle::Stopped)),
                    active_node_id: Some(node_id),
                    target_node_id: None,
                    active_execution_here: true,
                    conflicting_execution: false,
                    activation_in_flight: true,
                    restore_in_flight: false,
                    release_covers_references: false,
                },
            )]),
            &BTreeMap::new(),
            &BTreeSet::new(),
            &mut readiness,
        );
        let status = readiness.status();
        let body = readiness.body(status, serde_json::json!({}));
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["reasons"][0]["code"], "stopped");
        assert_eq!(body["reasons"][1]["code"], "activation_in_flight");
    }

    #[test]
    fn matching_open_slot_needs_no_pool_member_flag_but_never_explains_a_fence_reference() {
        let node_id = NodeId::new();
        let id = SandboxId::new();
        let local = BTreeMap::from([(
            id,
            LocalRow {
                lifecycle: SandboxLifecycleState::Started,
                cleanup: SandboxCleanupState::Unspecified,
                pending: BTreeSet::from([DrainPendingReason::DrainWork]),
            },
        )]);
        let resident = || Reference {
            lifecycle: Some(StoredSandboxLifecycle::Live(SandboxLifecycle::Started)),
            active_node_id: Some(node_id),
            target_node_id: None,
            active_execution_here: true,
            conflicting_execution: false,
            activation_in_flight: false,
            restore_in_flight: false,
            release_covers_references: false,
        };
        let slots = |state, node_name, has_claim| {
            BTreeMap::from([(
                id,
                PoolSlot {
                    state,
                    node_name,
                    has_claim,
                },
            )])
        };
        let check = |local: &BTreeMap<SandboxId, LocalRow>, references, slots| {
            let mut readiness = Readiness::default();
            cross_check(
                node_id,
                Some("worker"),
                local,
                &references,
                &slots,
                &BTreeSet::new(),
                &mut readiness,
            );
            let status = readiness.status();
            readiness.body(status, serde_json::json!({}))
        };
        for (state, name) in [
            (PoolSlotState::Ready, Some("worker")),
            (PoolSlotState::Warming, None),
        ] {
            let body = check(&local, BTreeMap::new(), slots(state, name, false));
            assert_eq!(body["verdict"], "clean");
            assert_eq!(body["warm_pool_evictions"], 1);
            let settling = BTreeMap::from([(
                id,
                LocalRow {
                    lifecycle: SandboxLifecycleState::Created,
                    cleanup: SandboxCleanupState::Unspecified,
                    pending: BTreeSet::from([DrainPendingReason::DrainWork]),
                },
            )]);
            let body = check(&settling, BTreeMap::new(), slots(state, name, false));
            assert_eq!(body["verdict"], "unknown");
            assert_eq!(body["reasons"][0]["code"], "lifecycle_settling");
        }
        for (state, name) in [
            (PoolSlotState::Ready, None),
            (PoolSlotState::Warming, Some("other")),
        ] {
            let body = check(&local, BTreeMap::new(), slots(state, name, false));
            assert_eq!(body["verdict"], "not_clean");
            assert_eq!(body["warm_pool_evictions"], 0);
        }
        let body = check(
            &local,
            BTreeMap::from([(id, resident())]),
            slots(PoolSlotState::Ready, Some("worker"), false),
        );
        assert_eq!(body["reasons"][0]["code"], "unreleasable_reference");
        let body = check(
            &local,
            BTreeMap::new(),
            slots(PoolSlotState::Claimed, Some("worker"), true),
        );
        assert_eq!(body["verdict"], "unknown");
        assert_eq!(body["reasons"][0]["code"], "pool_claim_in_flight");
        let body = check(
            &local,
            BTreeMap::from([(id, resident())]),
            slots(PoolSlotState::Bound, Some("worker"), true),
        );
        assert_eq!(body["verdict"], "clean");
        assert_eq!(body["warm_pool_evictions"], 0);
        let body = check(
            &local,
            BTreeMap::from([(
                id,
                Reference {
                    active_node_id: None,
                    target_node_id: Some(node_id),
                    ..resident()
                },
            )]),
            slots(PoolSlotState::Bound, Some("worker"), true),
        );
        assert_eq!(body["verdict"], "not_clean");
        assert_eq!(body["reasons"][0]["code"], "placement_mismatch");
    }

    /// A receipt from a node holding `evacuated` sandboxes already suspended
    /// with a full capture listed for each, and `pending` started ones still
    /// to move, each pending entry, finding and blocked entry carrying
    /// `text` as its human text.
    fn receipt(
        evacuated: usize,
        pending: usize,
        text: &str,
    ) -> (DrainPreviewEvidence, DrainReport) {
        let mut evidence = DrainPreviewEvidence {
            orphan_inventory_coverage: Some(DrainOrphanInventoryCoverage {
                gateway_run_dirs: DrainOrphanResourceState::Enumerated.into(),
                root_forward_chain: DrainOrphanResourceState::Enumerated.into(),
            }),
            ..Default::default()
        };
        let mut report = DrainReport::default();
        for _ in 0..evacuated {
            let id = SandboxId::new().to_string();
            evidence.rows.push(DrainPreviewRow {
                sandbox_id: id.clone(),
                lifecycle: SandboxLifecycleState::Suspended.into(),
                ..Default::default()
            });
            report.evacuated.push(DrainEvacuated {
                sandbox_id: id,
                artifact_kind: ArtifactKind::Full.into(),
                artifact_id: Uuid::now_v7().to_string(),
            });
        }
        for _ in 0..pending {
            let id = SandboxId::new().to_string();
            evidence.rows.push(DrainPreviewRow {
                sandbox_id: id.clone(),
                lifecycle: SandboxLifecycleState::Started.into(),
                ..Default::default()
            });
            report.pending.push(DrainPending {
                sandbox_id: id,
                reason_code: DrainPendingReason::DrainWork.into(),
                reason: text.to_owned(),
                since: Some(prost_types::Timestamp {
                    seconds: 1_800_000_000,
                    nanos: 0,
                }),
                ..Default::default()
            });
        }
        (evidence, report)
    }

    fn evidence_limits(evidence: &DrainPreviewEvidence, report: &DrainReport) -> Vec<String> {
        let mut readiness = Readiness::default();
        read_node_evidence(evidence, report, &mut readiness);
        readiness
            .reasons
            .iter()
            .filter(|reason| reason.code == Code::EvidenceLimit)
            .map(|reason| reason.detail.clone().unwrap_or_default())
            .collect()
    }

    /// A node whose sandboxes are mostly already evacuated, as a node that
    /// has run for a while is, is read within the limits: its evacuated
    /// sandboxes count only toward their own limit.
    #[test]
    fn evacuated_sandboxes_count_only_toward_their_own_limit() {
        let (evidence, report) = receipt(2000, 100, "");
        assert_eq!(evidence.rows.len(), 2100);
        assert_eq!(evidence_limits(&evidence, &report), Vec::<String>::new());

        let (evidence, report) = receipt(EVACUATED_LIMIT, EVIDENCE_LIMIT, "");
        assert_eq!(evidence_limits(&evidence, &report), Vec::<String>::new());
    }

    /// Each limit still trips, and says which and by how much. A row the
    /// report doesn't list evacuated on a full capture counts toward the
    /// evidence limit, so does an entry that isn't a full capture, and so
    /// does a second entry for an evacuated sandbox.
    #[test]
    fn each_limit_trips_naming_its_count_and_limit() {
        let (evidence, report) = receipt(EVACUATED_LIMIT + 1, 0, "");
        assert_eq!(
            evidence_limits(&evidence, &report),
            [format!(
                "{} sandboxes listed evacuated on a full capture, 1 over the evacuated limit of \
                 {EVACUATED_LIMIT}",
                EVACUATED_LIMIT + 1
            )]
        );

        let (evidence, report) = receipt(0, EVIDENCE_LIMIT + 1, "");
        assert_eq!(
            evidence_limits(&evidence, &report),
            [format!(
                "{over} other rows, 1 over the evidence limit of {EVIDENCE_LIMIT}; \
                 {over} pending entries, 1 over the evidence limit of {EVIDENCE_LIMIT}",
                over = EVIDENCE_LIMIT + 1
            )]
        );

        // A suspended row whose sandbox is listed only on a stopped disk, or
        // not at all, a second row for a listed sandbox, and a second entry
        // for it: none is set aside.
        let (mut evidence, mut report) = receipt(EVIDENCE_LIMIT, 0, "");
        for entry in &mut report.evacuated[1..] {
            entry.artifact_kind = ArtifactKind::Disk.into();
        }
        report.evacuated.push(report.evacuated[0].clone());
        report.evacuated.push(report.evacuated[1].clone());
        evidence.rows.push(DrainPreviewRow {
            sandbox_id: SandboxId::new().to_string(),
            lifecycle: SandboxLifecycleState::Suspended.into(),
            ..Default::default()
        });
        evidence.rows.push(evidence.rows[0].clone());
        assert_eq!(
            evidence_limits(&evidence, &report),
            [format!(
                "{over} other rows, 1 over the evidence limit of {EVIDENCE_LIMIT}; \
                 {over} other evacuated entries, 1 over the evidence limit of {EVIDENCE_LIMIT}",
                over = EVIDENCE_LIMIT + 1
            )]
        );
    }

    /// A sandbox is set aside by its parsed ID: listed again under another
    /// spelling of the same ID, it is still one evacuated sandbox, and the
    /// second entry counts as any second entry does.
    #[test]
    fn a_sandbox_listed_under_several_spellings_is_set_aside_once() {
        let (evidence, mut report) = receipt(EVACUATED_LIMIT, 0, "");
        let respelled: Vec<DrainEvacuated> = report.evacuated[..=EVIDENCE_LIMIT]
            .iter()
            .map(|entry| {
                let id: SandboxId = entry.sandbox_id.parse().unwrap();
                DrainEvacuated {
                    sandbox_id: id.as_uuid().simple().to_string().to_uppercase(),
                    ..entry.clone()
                }
            })
            .collect();
        report.evacuated.extend(respelled);
        assert_eq!(
            evidence_limits(&evidence, &report),
            [format!(
                "{} other evacuated entries, 1 over the evidence limit of {EVIDENCE_LIMIT}",
                EVIDENCE_LIMIT + 1
            )]
        );
    }

    /// What binds both limits: node-api and the admin API each decode the
    /// node's answer at tonic's default limit of 4 MiB. An answer with every
    /// list at its limit, every field of every row and entry set, and 480
    /// bytes of human text in each pending, finding and blocked entry, stays
    /// inside it.
    #[test]
    fn a_receipt_at_both_limits_fits_one_node_answer() {
        use prost::Message;
        // A quarter of tonic's default 4 MiB decode limit is kept as headroom.
        const BUDGET: usize = 3 * 1024 * 1024;
        let text = "x".repeat(DRAIN_TEXT_LIMIT);
        let (mut evidence, mut report) = receipt(EVACUATED_LIMIT, EVIDENCE_LIMIT, &text);
        for row in &mut evidence.rows {
            row.pool_member = true;
            row.cleanup = SandboxCleanupState::Failed.into();
        }
        for entry in &mut report.pending {
            entry.wait = DrainWait::External.into();
            entry.running = true;
            entry.pool_member = true;
        }
        for _ in 0..EVIDENCE_LIMIT {
            evidence.findings.push(DrainFinding {
                code: DrainFindingCode::OrphanProcess.into(),
                sandbox_id: Some(SandboxId::new().to_string()),
                detail: text.clone(),
            });
            report.blocked.push(DrainBlocked {
                reason: text.clone(),
            });
            report.evacuated.push(DrainEvacuated {
                sandbox_id: SandboxId::new().to_string(),
                artifact_kind: ArtifactKind::Disk.into(),
                artifact_id: Uuid::now_v7().to_string(),
            });
        }
        assert_eq!(evidence_limits(&evidence, &report), Vec::<String>::new());
        let answer = PreviewDrainNodeResponse {
            report: Some(report),
            full_evidence: Some(evidence),
        };
        let size = answer.encoded_len();
        assert!(size <= BUDGET, "{size} bytes at the limits, over {BUDGET}");
    }
}
