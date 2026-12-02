//! A dated, read-only readiness observation for starting a v2 drain, not
//! permission to terminate. Requires a complete node receipt and a short
//! Postgres snapshot after the RPC.

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use pplx_space_accounts::NodeId;
use pplx_space_node_model::{NodeManagedBy, NodeRole};
use pplx_space_node_registration_store::drain_v2::{
    PreviewNodeIdentity, StoredV2ArtifactKind, StoredV2Blocked, StoredV2Evacuated, StoredV2Pending,
    StoredV2Wait, preview_node,
};
use pplx_space_postgres_pool::{Db, DbError, DbErrorKind};
use pplx_space_rpc_contracts::drain_node_signals::{
    DRAIN_CALL_IN_PROGRESS_MARKER, PREVIEW_EVIDENCE_ERROR_METADATA, PREVIEW_NODE_READ_FAILED,
    PREVIEW_ORPHAN_INVENTORY_INCOMPLETE, PREVIEW_RECHECK_REQUIRED,
};
use pplx_space_sbx_mgr_client::proto::{ArtifactKind, DrainReport, DrainWait};

use crate::middleware::auth::AuthUser;
use crate::routes::AppState;
use crate::routes::admin::node_store;
use crate::routes::admin::support::{
    ApiError, api_error, read_db_failure, require_managing_org_admin,
};

use super::drain_readiness::{self, Code, Readiness, Source};

/// The longest a drain preview takes once its caller is authorized: reading
/// the node's rows, then finding its node-api, connecting to it, and the call
/// under the probe's own request timeout. The console waits longer than this
/// for a preview (`DRAIN_PREVIEW_TIMEOUT_MS` in
/// `ui/src/lib/drain-preview.ts`), so it covers the whole request.
pub(super) const DRAIN_PREVIEW_DEADLINE: std::time::Duration = std::time::Duration::from_secs(60);

/// Why a drain preview got no answer from the node.
#[derive(Clone, Debug, thiserror::Error)]
pub enum DrainPreviewError {
    /// A read of the node's rows from the admin API's database ran out of
    /// time, the preview's deadline or the database's own bounds, before the
    /// preview asked the node anything; the authorization checks ahead of the
    /// reads answer a pool timeout with 500, as on every admin endpoint.
    #[error("{0}")]
    DatabaseTimeout(String),
    /// The node's node-api couldn't be reached, or the call didn't get
    /// through to its sandbox-manager in time.
    #[error("{0}")]
    Unreachable(String),
    /// The node's node-api or sandbox-manager predates the preview.
    #[error("{0}")]
    Unsupported(String),
    /// Another preview was in progress on the node: `Aborted` carrying
    /// [`DRAIN_CALL_IN_PROGRESS_MARKER`]. Retryable contention, which changed
    /// nothing.
    #[error("{0}")]
    Busy(String),
    /// The node is sealed against VM activations: `FailedPrecondition`
    /// carrying [`ACTIVATIONS_SEALED_MARKER`]. A preview previews only an
    /// unsealed node.
    ///
    /// [`ACTIVATIONS_SEALED_MARKER`]: pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER
    #[error("{0}")]
    Sealed(String),
    /// The node answered without a report. That says nothing about what a
    /// drain would find, so it is a failure, not an empty preview.
    #[error("the node answered the drain preview without a report")]
    NoReport,
    /// The node refused or failed the preview otherwise.
    #[error("{0}")]
    Failed(tonic::Status),
}

impl DrainPreviewError {
    /// `status` the node answered a preview with, by what it means for the
    /// caller. A node-api or sandbox-manager without `PreviewDrainNode`
    /// answers `Unimplemented`. The client's own request timeout surfaces as
    /// `Cancelled` carrying [`tonic::TimeoutExpired`]; any other `Cancelled`,
    /// a handler that panicked among them, is a failure of the node's. An
    /// `Aborted` or `FailedPrecondition` is busy or sealed only with the
    /// node's marker for it: without one, it is a failure of the node's too.
    pub(super) fn from_status(status: tonic::Status) -> Self {
        match status.code() {
            tonic::Code::Aborted if status.message().contains(DRAIN_CALL_IN_PROGRESS_MARKER) => {
                Self::Busy(format!(
                    "another drain preview is in progress on the node; retry shortly: {status}"
                ))
            }
            _ if crate::controllers::is_activation_sealed(&status) => {
                Self::Sealed(status.message().to_owned())
            }
            _ if matches!(
                preview_evidence_error(&status),
                Some(
                    PREVIEW_ORPHAN_INVENTORY_INCOMPLETE
                        | PREVIEW_NODE_READ_FAILED
                        | PREVIEW_RECHECK_REQUIRED
                )
            ) =>
            {
                Self::Failed(status)
            }
            tonic::Code::Unimplemented => Self::Unsupported(format!(
                "the node's sandbox-manager or node-api doesn't support drain previews: {status}"
            )),
            tonic::Code::Unavailable | tonic::Code::DeadlineExceeded => {
                Self::Unreachable(format!("the node didn't answer: {status}"))
            }
            _ if timed_out(&status) => {
                Self::Unreachable(format!("the node didn't answer in time: {status}"))
            }
            _ => Self::Failed(status),
        }
    }

    /// How long a caller is told to wait before it asks again, for a
    /// refusal it should retry.
    pub(super) const fn retry_after(&self) -> Option<std::time::Duration> {
        match self {
            Self::Busy(_) => Some(DRAIN_PREVIEW_BUSY_RETRY_AFTER),
            _ => None,
        }
    }

    /// The answer the admin API gives for it: the `error` message, and a
    /// `reason` a caller can tell the cases apart by. A node that gave no
    /// usable evidence (unreachable, no report, a failed preview) is a 503,
    /// never a 502 or 504 (see [`preview_within`]).
    pub(super) fn response(&self) -> (StatusCode, Json<serde_json::Value>) {
        let (status, reason, error) = match self {
            Self::DatabaseTimeout(message) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "database_timeout",
                message.clone(),
            ),
            Self::Unreachable(message) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "node_unreachable",
                format!("node unreachable: {message}"),
            ),
            Self::Unsupported(message) => (
                StatusCode::NOT_IMPLEMENTED,
                "node_version_unsupported",
                message.clone(),
            ),
            Self::Busy(message) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "node_busy",
                message.clone(),
            ),
            Self::Sealed(message) => (
                StatusCode::CONFLICT,
                ORPHANED_SEAL_REASON,
                format!(
                    "the node is sealed against VM activations, but no v2 drain of it is \
                     recorded: an orphaned seal. With drain v2 enabled and no `refusals` listed, \
                     `:drain {{engine: v2, hold_seconds: N}}` then `:undrain` heals it. \
                     Otherwise, send the node a `DrainNode` cancel under the generation it is \
                     sealed under (docs/troubleshooting.md, 'An orphaned seal'). The node said: \
                     {message}"
                ),
            ),
            Self::NoReport => (
                StatusCode::SERVICE_UNAVAILABLE,
                "node_report_missing",
                format!("{self}: what a drain would find on it is unknown"),
            ),
            Self::Failed(status) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "node_preview_failed",
                format!("drain preview failed: {status}"),
            ),
        };
        (
            status,
            Json(serde_json::json!({ "error": error, "reason": reason })),
        )
    }
}

/// How long a preview refused because another one was in progress is told
/// to wait before it asks again.
pub(super) const DRAIN_PREVIEW_BUSY_RETRY_AFTER: std::time::Duration =
    std::time::Duration::from_secs(5);

/// The `reason` of the 409 a preview of a node with a v2 drain gets.
pub(super) const DRAIN_IN_PROGRESS_REASON: &str = "drain_v2_in_progress";

/// The `reason` of the 409 a preview of a sealed node with no v2 drain
/// recorded gets.
pub(super) const ORPHANED_SEAL_REASON: &str = "orphaned_seal";

/// Whether `status` is the client's own request timeout: tonic reports it
/// with a [`tonic::TimeoutExpired`] in its source chain.
fn timed_out(status: &tonic::Status) -> bool {
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        if error.is::<tonic::TimeoutExpired>() {
            return true;
        }
        source = error.source();
    }
    false
}

/// The preview as the admin API returns it: the node's report, each entry
/// under the keys of the stored v2 report (`StoredV2Report`), a wait or an
/// artifact kind this build doesn't know read as `unspecified` and
/// `unknown`.
pub(super) fn preview_body(node_id: NodeId, report: &DrainReport) -> serde_json::Value {
    let artifact_kind = |value: i32| match ArtifactKind::try_from(value) {
        Ok(ArtifactKind::Full) => StoredV2ArtifactKind::Full,
        Ok(ArtifactKind::Disk) => StoredV2ArtifactKind::Disk,
        _ => StoredV2ArtifactKind::Unknown,
    };
    let wait = |value: i32| match DrainWait::try_from(value) {
        Ok(DrainWait::Hold) => StoredV2Wait::Hold,
        Ok(DrainWait::Moving) => StoredV2Wait::Moving,
        Ok(DrainWait::External) => StoredV2Wait::External,
        Ok(DrainWait::Unspecified) | Err(_) => StoredV2Wait::Unspecified,
    };
    let evacuated: Vec<StoredV2Evacuated> = report
        .evacuated
        .iter()
        .map(|entry| StoredV2Evacuated {
            sandbox_id: entry.sandbox_id.clone(),
            artifact_kind: artifact_kind(entry.artifact_kind),
            artifact_id: entry.artifact_id.clone(),
        })
        .collect();
    let pending: Vec<StoredV2Pending> = report
        .pending
        .iter()
        .map(|entry| StoredV2Pending {
            sandbox_id: entry.sandbox_id.clone(),
            wait: wait(entry.wait),
            running: entry.running,
            reason: entry.reason.clone(),
            since: entry.since.as_ref().map(|since| since.seconds),
            pool_member: entry.pool_member,
        })
        .collect();
    let blocked: Vec<StoredV2Blocked> = report
        .blocked
        .iter()
        .map(|entry| StoredV2Blocked {
            reason: entry.reason.clone(),
        })
        .collect();
    serde_json::json!({
        "node_id": node_id,
        "evacuated": evacuated,
        "pending": pending,
        "blocked": blocked,
    })
}

/// Ask the node what an evacuating v2 drain would find on it now, a
/// `PreviewDrainNode` call ([`super::V2DrainProbe`]). The node seals nothing, starts nothing and
/// writes nothing, so this answers whether or not drain v2 is enabled. The
/// client reaches a Kubernetes node through its node-api pod and a Direct
/// node through the endpoint it registered, so either can be previewed.
/// Only a worker can: a builder's node-api serves no `PreviewDrainNode`. What
/// `:drain` would refuse a v2 drain of the node for, whatever the request
/// asks, is reported as node-level blockers beside the node's own, every
/// refusal where `:drain` answers with the first; when the node can't
/// answer, the error lists them as `refusals`. Past authorization, the
/// request is bounded by [`DRAIN_PREVIEW_DEADLINE`].
///
/// A read: it writes no node row, and being a `GET` it persists no request
/// audit event (`admin_request_should_persist_audit_event`). The admin reads
/// emit no `audit::record` line either; that is for actions.
pub(in crate::routes::admin) async fn preview_node_drain(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Path(node_id): Path<NodeId>,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&Db::from(state.pool.clone()), &actor).await {
        return err.into_response();
    }
    preview_within(&state, node_id, DRAIN_PREVIEW_DEADLINE).await
}

/// [`preview_node_drain`] once its caller is authorized: the node's reads
/// and the node call, all within `deadline`. A preview that runs out says
/// which step it was in, so a slow database read doesn't read as a node
/// that can't be reached.
///
/// A node with a v2 drain recorded, its cancel included, is sealed or about
/// to be: the preview answers 409 ([`DRAIN_IN_PROGRESS_REASON`]) without
/// asking it. Other recorded drains also get 409 but do not establish a v2
/// seal. A node that refuses as sealed with no drain recorded has an
/// orphaned seal: the preview answers 409
/// ([`ORPHANED_SEAL_REASON`]), warns and counts it
/// (`node_drain.v2.orphaned_seal_refusals`); when the re-read that tells
/// the two apart fails, the read's own error answers, with what the node
/// said and the refusals. A node busy with another preview answers 503 with
/// `Retry-After`. A node that gave no usable evidence answers 503 without
/// one: unreachable (`node_unreachable`), without a report
/// (`node_report_missing`), or failing the preview (`node_preview_failed`),
/// except a failure carrying the node's `recheck_required` signal, which
/// answers 409 with the same `reason`. A legacy report with no full evidence
/// receipt answers 501: its lists are preserved, but cannot prove
/// readiness. Evidence the admin API rejects answers 200 with the verdict
/// `unknown`, the typed reasons, and `reason` naming the first rejected
/// code, unless the final database read then fails, which answers that
/// read's 500 or 503. It comes from the node's receipt (over
/// [`drain_readiness::EVIDENCE_LIMIT`], invalid, or without orphan inventory
/// coverage) or from the control-plane snapshot (over the limit, an invalid
/// row, or the node's Kubernetes name or UID not recorded). The admin API
/// logs one warn line for each side whose evidence it rejected
/// (`source=node` or `source=postgres`).
///
/// The preview never answers 502 or 504: an edge proxy in front of the
/// console can replace those with its own page, and the console would show
/// neither the verdict nor the reasons.
async fn preview_within(
    state: &AppState,
    node_id: NodeId,
    deadline: std::time::Duration,
) -> axum::response::Response {
    let db = Db::from(state.pool.clone());
    let until = tokio::time::Instant::now() + deadline;
    let ran_out = |step: &str| format!("the preview didn't finish within {deadline:?}: {step}");
    // The node read the other admin node actions build their target from:
    // it carries the endpoint a Direct node registered.
    let target = match read_node_rows(
        node_id,
        "the node",
        until,
        &ran_out,
        node_store::AdminNodeStore::new(state.pool.clone()).fetch(node_id),
    )
    .await
    {
        Ok(Some(node)) => crate::controllers::substrate::OwnedNodeApiTarget {
            managed_by: node.managed_by,
            role: node.role,
            direct_endpoint: node.node_api_endpoint,
            substrate_node_id: node.substrate_node_id,
        },
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "Node not found").into_response(),
        Err(answer) => return answer.into_response(),
    };
    if target.role != NodeRole::Worker {
        return api_error(
            StatusCode::BAD_REQUEST,
            "a drain preview is only available for worker nodes",
        )
        .into_response();
    }
    let initial = match read_node_rows(
        node_id,
        "the node's readiness identity",
        until,
        &ran_out,
        preview_node(&db, node_id),
    )
    .await
    {
        Ok(Some(initial)) => initial,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "Node not found").into_response(),
        Err(answer) => return answer.into_response(),
    };
    let fingerprint = initial.identity;
    if fingerprint.has_drain() {
        return drain_in_progress(&fingerprint);
    }
    if target.managed_by != fingerprint.managed_by
        || target.role != fingerprint.role
        || (fingerprint.managed_by == NodeManagedBy::Kubernetes
            && target.substrate_node_id != fingerprint.k8s_node_name)
    {
        let mut readiness = Readiness::default();
        readiness.push(Code::NodeIdentityChanged, Source::Postgres, None, None);
        return finish(readiness, serde_json::json!({ "node_id": node_id }));
    }
    let recorded_instance = recorded_instance(&fingerprint);
    let refusals = super::drain_v2_node_refusals(target.managed_by, target.role, recorded_instance);
    let answer = tokio::time::timeout_at(
        until,
        state
            .v2_drain_probe
            .preview_readiness(state.sandbox_controller.substrate(), &target),
    )
    .await
    .unwrap_or_else(|_| {
        Err(DrainPreviewError::Unreachable(ran_out(
            "the node didn't answer the call",
        )))
    });
    match answer {
        Ok(response) => {
            let Some(report) = response.report else {
                tracing::warn!(%node_id, "drain preview failed: the node sent no report");
                return failure_with_refusals(&DrainPreviewError::NoReport, &refusals);
            };
            let mut body = preview_body(node_id, &report);
            let mut readiness = Readiness::default();
            let Some(evidence) = response.full_evidence else {
                readiness.push(Code::UnsupportedVersion, Source::Node, None, None);
                let fields = body.as_object_mut().expect("preview body is an object");
                fields.insert(
                    "error".into(),
                    serde_json::json!("the node did not return a full preview receipt"),
                );
                fields.insert(
                    "reason".into(),
                    serde_json::json!("node_version_unsupported"),
                );
                fields.insert("refusals".into(), serde_json::json!(refusals));
                return finish(readiness, body);
            };
            let rows = drain_readiness::read_node_evidence(&evidence, &report, &mut readiness);
            if readiness.local_evidence_invalid() {
                warn_rejected_evidence(node_id, &readiness, &evidence, &report);
                let fields = body.as_object_mut().expect("preview body is an object");
                fields.insert("refusals".into(), serde_json::json!(refusals));
                return finish(readiness, body);
            }
            if let Err((status, Json(error))) = read_node_rows(
                node_id,
                "the final readiness snapshot",
                until,
                &ran_out,
                drain_readiness::read_postgres(
                    &db,
                    node_id,
                    &fingerprint,
                    &rows,
                    &report,
                    &mut readiness,
                ),
            )
            .await
            {
                // Keep already-read node evidence and the database error,
                // whose status (500, or 503 for a read that ran out of time
                // or lost a lock race) outranks any the readiness read so
                // far would answer.
                readiness.push(Code::PostgresReadFailed, Source::Postgres, None, None);
                copy_fields(&mut body, error);
                warn_rejected_evidence(node_id, &readiness, &evidence, &report);
                return (status, Json(readiness.body(status, body))).into_response();
            }
            warn_rejected_evidence(node_id, &readiness, &evidence, &report);
            finish(readiness, body)
        }
        Err(DrainPreviewError::Sealed(message)) => {
            // A drain started since the columns were read seals the node
            // legitimately; only a seal no drain records is orphaned. The
            // re-read is bounded by the same deadline as the preview's other
            // reads.
            match read_node_rows(
                node_id,
                "the node's readiness identity",
                until,
                &ran_out,
                preview_node(&db, node_id),
            )
            .await
            {
                Ok(Some(node)) if node.identity.has_drain() => drain_in_progress(&node.identity),
                // The node's row went while the node answered: it is gone,
                // not orphaned.
                Ok(None) => api_error(StatusCode::NOT_FOUND, "Node not found").into_response(),
                Ok(Some(node)) if node.identity == fingerprint => {
                    tracing::warn!(
                        %node_id,
                        node_said = %message,
                        "the node refused a drain preview as sealed, but no v2 drain of it is \
                         recorded: an orphaned seal"
                    );
                    crate::metrics::node_drain::v2_orphaned_seal_refusal(&node_id.to_string());
                    failure_with_refusals(&DrainPreviewError::Sealed(message), &refusals)
                }
                Ok(Some(_)) => {
                    let mut readiness = Readiness::default();
                    readiness.push(Code::NodeIdentityChanged, Source::Postgres, None, None);
                    finish(
                        readiness,
                        serde_json::json!({
                            "error": "the node identity changed during the preview",
                            "node_said": message,
                            "refusals": refusals,
                        }),
                    )
                }
                // The re-read failed, so whether the seal is orphaned is
                // unknown: the read's own answer, with what the node said
                // and the admin API's refusals.
                Err((status, Json(mut body))) => {
                    if let Some(fields) = body.as_object_mut() {
                        fields.insert("node_said".to_owned(), serde_json::json!(message));
                        fields.insert("refusals".to_owned(), serde_json::json!(refusals));
                    }
                    (status, Json(body)).into_response()
                }
            }
        }
        Err(error) => {
            tracing::warn!(%node_id, %error, "drain preview failed");
            failure_with_refusals(&error, &refusals)
        }
    }
}

/// Preview does not run on a node with a recorded drain, under any engine.
fn drain_in_progress(identity: &PreviewNodeIdentity) -> axum::response::Response {
    let code = Code::recorded_drain(identity);
    let (reason, error) = if code == Code::DrainInProgress {
        (
            DRAIN_IN_PROGRESS_REASON,
            "a v2 drain of the node is recorded, so the node is sealed or about to \
             be; a preview previews only a node no drain holds",
        )
    } else {
        (
            "non_v2_drain_in_progress",
            "the node has a recorded drain but no v2 engine; \
             a preview previews only a node no drain holds",
        )
    };
    let mut readiness = Readiness::default();
    readiness.push(code, Source::Postgres, None, None);
    (
        StatusCode::CONFLICT,
        Json(readiness.body(
            StatusCode::CONFLICT,
            serde_json::json!({ "error": error, "reason": reason }),
        )),
    )
        .into_response()
}

fn finish(readiness: Readiness, body: serde_json::Value) -> axum::response::Response {
    let status = readiness.status();
    (status, Json(readiness.body(status, body))).into_response()
}

/// Warns, once for each side, about the evidence of `node_id` the admin API
/// rejected, which makes the preview read `unknown`, with what tripped each
/// rejection. The node's receipt is also logged with its sizes against the
/// per-node limit. Nothing rejected, nothing logged.
fn warn_rejected_evidence(
    node_id: NodeId,
    readiness: &Readiness,
    evidence: &pplx_space_sbx_mgr_client::proto::DrainPreviewEvidence,
    report: &DrainReport,
) {
    let rejected = readiness.rejected_evidence();
    let (node, snapshot): (Vec<_>, Vec<_>) = rejected
        .into_iter()
        .partition(|reason| reason.source == Source::Node);
    if !node.is_empty() {
        tracing::warn!(
            %node_id,
            source = "node",
            codes = ?node.iter().map(|reason| reason.code).collect::<Vec<_>>(),
            tripped = ?tripped(&node, "entries in one of the receipt's lists"),
            rows = evidence.rows.len(),
            findings = evidence.findings.len(),
            pending = report.pending.len(),
            evacuated = report.evacuated.len(),
            blocked = report.blocked.len(),
            limit = drain_readiness::EVIDENCE_LIMIT,
            "drain preview: the admin API rejected the node's evidence, so readiness reads unknown"
        );
    }
    if !snapshot.is_empty() {
        tracing::warn!(
            %node_id,
            source = "postgres",
            codes = ?snapshot.iter().map(|reason| reason.code).collect::<Vec<_>>(),
            tripped = ?tripped(&snapshot, "control-plane references to the node"),
            "drain preview: the control-plane snapshot can't establish readiness, so readiness \
             reads unknown"
        );
    }
}

/// What tripped each rejection in `rejected`: its detail, prefixed with its
/// sandbox when it names one. An `evidence_limit` without a detail says that
/// `over_limit` held more than the per-node limit.
fn tripped(rejected: &[&drain_readiness::Reason], over_limit: &str) -> Vec<String> {
    rejected
        .iter()
        .map(|reason| {
            let what = match (&reason.detail, reason.code) {
                (Some(detail), _) => detail.clone(),
                (None, Code::EvidenceLimit) => {
                    format!("more than {} {over_limit}", drain_readiness::EVIDENCE_LIMIT)
                }
                (None, code) => format!("{code:?}"),
            };
            match reason.sandbox_id {
                Some(id) => format!("{id}: {what}"),
                None => what,
            }
        })
        .collect()
}

fn copy_fields(to: &mut serde_json::Value, from: serde_json::Value) {
    if let (Some(to), serde_json::Value::Object(from)) = (to.as_object_mut(), from) {
        to.extend(from);
    }
}

pub(super) fn recorded_instance(identity: &PreviewNodeIdentity) -> bool {
    identity
        .instance_id
        .as_deref()
        .is_some_and(|id| !id.is_empty())
}

/// One of the preview's reads of the node's rows, `read` naming it, by
/// `until`. A read that runs out of time answers 503 `database_timeout`,
/// naming the read, not an unreachable node: one the preview's deadline
/// cuts short, saying so through `ran_out`, and one the database's own
/// bounds end first ([`read_timed_out`]). Those bounds are shorter than the
/// deadline under the public defaults, so they are how a slow read usually
/// ends. Any other failure of the read is answered as a read's
/// ([`read_db_failure`]).
async fn read_node_rows<T>(
    node_id: NodeId,
    read: &str,
    until: tokio::time::Instant,
    ran_out: impl Fn(&str) -> String,
    query: impl std::future::Future<Output = Result<T, DbError>>,
) -> Result<T, ApiError> {
    let error = match tokio::time::timeout_at(until, query).await {
        Ok(Ok(rows)) => return Ok(rows),
        Ok(Err(err)) => match read_timed_out(&err) {
            Some(why) => DrainPreviewError::DatabaseTimeout(format!(
                "the preview's read of {read} from the database timed out: {why}"
            )),
            None => return Err(unknown_db(read_db_failure(err))),
        },
        Err(_) => DrainPreviewError::DatabaseTimeout(ran_out(&format!(
            "it was reading {read} from the database"
        ))),
    };
    tracing::warn!(%node_id, %error, "drain preview timed out");
    Err(unknown_db(error.response()))
}

fn unknown_db((status, Json(body)): ApiError) -> ApiError {
    let mut readiness = Readiness::default();
    readiness.push(Code::PostgresReadFailed, Source::Postgres, None, None);
    (status, Json(readiness.body(status, body)))
}

/// Why `err` is a read the database's own bounds ended, or `None` when it is
/// another failure: the pool handed out no connection within its acquire
/// timeout, the statement was canceled (`57014`, its `statement_timeout` or a
/// cancel), or it waited past `lock_timeout` for a lock (`55P03`).
fn read_timed_out(err: &DbError) -> Option<&'static str> {
    match err.kind() {
        DbErrorKind::PoolTimedOut => Some(
            "the pool handed out no connection within its acquire timeout (all in use, or a new \
             one couldn't be opened)",
        ),
        DbErrorKind::QueryCanceled => {
            Some("the statement was canceled, by its statement timeout or a cancel")
        }
        DbErrorKind::LockNotAvailable => Some("the statement waited past its lock timeout"),
        _ => None,
    }
}

/// `error`'s answer ([`DrainPreviewError::response`]) with what `:drain`
/// would refuse a v2 drain of the node for, every refusal, as `refusals`:
/// the node didn't answer, but the admin API's own refusals stand. A
/// refusal to retry carries `Retry-After`.
fn failure_with_refusals(error: &DrainPreviewError, refusals: &[&str]) -> axum::response::Response {
    let (mut status, Json(mut body)) = error.response();
    if let Some(fields) = body.as_object_mut() {
        fields.insert("refusals".to_owned(), serde_json::json!(refusals));
    }
    // The status is the error's, not the code's class: a failed preview
    // carrying the node's `orphan_inventory_incomplete` signal answers 503
    // `node_preview_failed`, though the same code answers 200 when the admin
    // API rejects a receipt without coverage, and one carrying
    // `recheck_required` answers 409.
    let reason = match error {
        DrainPreviewError::DatabaseTimeout(_) => Code::PostgresReadFailed,
        DrainPreviewError::Unreachable(_) => Code::NodeUnreachable,
        DrainPreviewError::Unsupported(_) => Code::UnsupportedVersion,
        DrainPreviewError::Busy(_) => Code::NodeBusy,
        DrainPreviewError::Sealed(_) => Code::OrphanedSeal,
        DrainPreviewError::NoReport => Code::MissingReport,
        DrainPreviewError::Failed(node_status) => {
            match preview_evidence_error(node_status) {
                Some(PREVIEW_ORPHAN_INVENTORY_INCOMPLETE) => Code::OrphanInventoryIncomplete,
                Some(PREVIEW_RECHECK_REQUIRED) => {
                    status = StatusCode::CONFLICT;
                    Code::RecheckRequired
                }
                // Both the typed node_read_failed signal and an otherwise
                // unclassified node failure are incomplete evidence.
                _ => Code::NodeReadFailed,
            }
        }
    };
    let mut readiness = Readiness::default();
    let source = if reason == Code::PostgresReadFailed {
        Source::Postgres
    } else {
        Source::Node
    };
    readiness.push(reason, source, None, None);
    let mut response = (status, Json(readiness.body(status, body))).into_response();
    if let Some(value) = error
        .retry_after()
        .and_then(crate::controllers::retry_after_header_value)
    {
        response
            .headers_mut()
            .insert(axum::http::header::RETRY_AFTER, value);
    }
    response
}

fn preview_evidence_error(status: &tonic::Status) -> Option<&str> {
    status
        .metadata()
        .get(PREVIEW_EVIDENCE_ERROR_METADATA)
        .and_then(|value| value.to_str().ok())
}

#[cfg(test)]
mod tests;
