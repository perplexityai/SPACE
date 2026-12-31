//! Teardown-suspend operations: job leases, status, and artifact binding.

use super::*;

pub const TEARDOWN_SUSPEND_JOB_KIND: &str = "teardown_suspend";

pub const PLANNED_TEARDOWN_SUSPEND_OPERATION: &str = "planned_teardown";

pub(super) const TEARDOWN_SUSPEND_SUPERSEDED_REASON: &str =
    "superseded by a newer local execution lease";

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
struct TeardownSuspendJobPayload {
    execution_generation: ExecutionGeneration,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    published_artifact_id: Option<LocalArtifactId>,
    /// The pod whose request last claimed the job, when that request named
    /// one. Absent, the job is bound by its generation alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pod_uid: Option<PodUid>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TeardownSuspendOperation {
    pub job_id: JobId,
    pub execution_generation: ExecutionGeneration,
    pub published_artifact_id: Option<LocalArtifactId>,
    /// The pod whose request last claimed the job, if that request named one.
    pub pod_uid: Option<PodUid>,
    pub status: TeardownSuspendOperationStatus,
}

pub type SupersededTeardownGeneration = Option<ExecutionGeneration>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TeardownSuspendOperationStatus {
    Pending,
    Running,
    Completed,
    Failed,
}

impl TeardownSuspendOperationStatus {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    pub const fn is_active(self) -> bool {
        matches!(self, Self::Pending | Self::Running)
    }

    pub const fn can_support_release_proof(self) -> bool {
        matches!(self, Self::Pending | Self::Running | Self::Completed)
    }
}

impl fmt::Display for TeardownSuspendOperationStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unknown teardown suspend job status {0:?}")]
pub struct TeardownSuspendOperationStatusParseError(String);

impl FromStr for TeardownSuspendOperationStatus {
    type Err = TeardownSuspendOperationStatusParseError;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            other => Err(TeardownSuspendOperationStatusParseError(other.to_string())),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TeardownSuspendStatus {
    pub state: SandboxStatus,
    pub operation: Option<TeardownSuspendOperation>,
    pub artifact: Option<LocalArtifactRow>,
    pub backup_completed: bool,
}

impl TeardownSuspendStatus {
    fn is_ready(&self) -> bool {
        self.state.is_unowned(SandboxState::Suspended)
            && self.artifact.is_some()
            && self.backup_completed
    }

    pub fn is_ready_for(&self, execution_generation: ExecutionGeneration) -> bool {
        self.is_ready()
            && self.operation.as_ref().is_some_and(|operation| {
                operation.execution_generation == execution_generation
                    && operation.status.can_support_release_proof()
            })
    }

    pub fn is_durable_for(&self, execution_generation: ExecutionGeneration) -> bool {
        self.is_ready()
            && self.operation.as_ref().is_some_and(|operation| {
                operation.execution_generation == execution_generation
                    && operation.status == TeardownSuspendOperationStatus::Completed
                    && self.artifact.as_ref().is_some_and(|artifact| {
                        operation.published_artifact_id == Some(artifact.local_artifact_id)
                    })
            })
    }
}

/// Why a teardown suspend claim for one pod wasn't made.
#[derive(Debug, thiserror::Error)]
pub enum TeardownSuspendClaimError {
    #[error("teardown suspend database operation failed: {0}")]
    Database(#[from] Error),
    /// The sandbox's route names a pod UID other than the request's, and
    /// [`other_pod_answer`] gives the answer.
    #[error("sandbox route names another pod")]
    OtherPod(OtherPodAnswer),
}

/// The answer to a teardown suspend request for one pod while the sandbox's
/// route names another pod.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OtherPodAnswer {
    /// An activation or a cleanup is in flight: the row is `restoring`, or a
    /// cleanup other than a delete owns it. Which pod holds the sandbox isn't
    /// settled yet.
    Pending,
    /// The other pod holds the sandbox.
    Superseded,
}

/// The answer to a teardown suspend request for the pod `pod_uid` when the
/// sandbox's route names another pod, or `None` when the request goes on as
/// one without a pod UID:
///
/// - the route names `pod_uid`, names no pod UID, or the row is missing;
/// - the row is `suspended` and no cleanup owns it: no pod runs the sandbox,
///   so the pod UID isn't compared.
///
/// Otherwise the route names another pod, and the answer is
/// [`OtherPodAnswer::Pending`] while the row is `restoring` or a cleanup
/// other than a delete owns it, and [`OtherPodAnswer::Superseded`] in every
/// other state.
pub fn other_pod_answer(
    conn: &Connection,
    id: &str,
    pod_uid: &PodUid,
) -> Result<Option<OtherPodAnswer>> {
    let Some((route_pod_uid, state, cleanup_state)) = conn
        .query_row(
            "SELECT space_api_route_pod_uid, state, cleanup_state FROM sandboxes WHERE id = ?1",
            params![id],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()?
    else {
        return Ok(None);
    };
    if route_pod_uid.is_none_or(|route_pod_uid| route_pod_uid == pod_uid.as_str()) {
        return Ok(None);
    }
    Ok(
        match SandboxStatus::from_columns(&state, cleanup_state.as_deref()) {
            Some(SandboxStatus::Unowned(SandboxState::Suspended)) => None,
            Some(SandboxStatus::Unowned(SandboxState::Restoring)) => Some(OtherPodAnswer::Pending),
            Some(SandboxStatus::Owned { teardown, .. }) if teardown != Teardown::Deleting => {
                Some(OtherPodAnswer::Pending)
            }
            _ => Some(OtherPodAnswer::Superseded),
        },
    )
}

/// Run `claim` in one IMMEDIATE transaction and announce the generation it
/// superseded, if any.
fn claim_teardown_suspend<E: From<Error>>(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
    claim: impl FnOnce(&Connection) -> std::result::Result<SupersededTeardownGeneration, E>,
) -> std::result::Result<SupersededTeardownGeneration, E> {
    let tx = immediate_transaction(conn)?;
    let superseded = claim(&tx)?;
    tx.commit()?;
    emit_teardown_suspend_lease_claim(id, execution_generation, superseded);
    Ok(superseded)
}

/// [`claim_teardown_suspend`] for the execution in the pod `pod_uid`. In the
/// same transaction, before anything is written, a request that
/// [`other_pod_answer`] answers is refused with
/// [`TeardownSuspendClaimError::OtherPod`] carrying that answer. A claim that
/// goes on records `pod_uid` on the generation's job, replacing the pod an
/// earlier claim recorded.
fn claim_teardown_suspend_for_pod(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
    pod_uid: &PodUid,
    claim: impl FnOnce(&Connection) -> Result<SupersededTeardownGeneration>,
) -> std::result::Result<SupersededTeardownGeneration, TeardownSuspendClaimError> {
    claim_teardown_suspend(conn, id, execution_generation, |tx| {
        if let Some(answer) = other_pod_answer(tx, id, pod_uid)? {
            return Err(TeardownSuspendClaimError::OtherPod(answer));
        }
        let superseded = claim(tx)?;
        record_teardown_suspend_pod(tx, id, execution_generation, pod_uid)?;
        Ok(superseded)
    })
}

/// Record `pod_uid` on the active job for `execution_generation`, keeping
/// the rest of its payload.
fn record_teardown_suspend_pod(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
    pod_uid: &PodUid,
) -> Result<()> {
    let operation =
        active_teardown_suspend_operation(conn, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if operation.execution_generation != execution_generation {
        return Err(Error::invalid_query());
    }
    if operation.pod_uid.as_ref() == Some(pod_uid) {
        return Ok(());
    }
    write_teardown_suspend_payload(
        conn,
        &operation.job_id,
        &TeardownSuspendJobPayload {
            execution_generation,
            published_artifact_id: operation.published_artifact_id,
            pod_uid: Some(pod_uid.clone()),
        },
    )
}

/// The answer [`other_pod_answer`] gives the pod recorded on the active job
/// for `execution_generation`, or `None` when there is no such job or it
/// records no pod. A [`OtherPodAnswer::Superseded`] answer also ends the job
/// with [`TeardownSuspendFailure::OtherPod`] on `conn`, which must be in a
/// transaction the caller commits.
pub(super) fn end_teardown_suspend_for_other_pod_in(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
) -> Result<Option<OtherPodAnswer>> {
    let Some(operation) = active_teardown_suspend_operation(conn, id)? else {
        return Ok(None);
    };
    if operation.execution_generation != execution_generation {
        return Ok(None);
    }
    let Some(pod_uid) = operation.pod_uid.as_ref() else {
        return Ok(None);
    };
    let answer = other_pod_answer(conn, id, pod_uid)?;
    if answer == Some(OtherPodAnswer::Superseded) {
        super::store_job_failures::fail_job_permanent(
            conn,
            &operation.job_id,
            TeardownSuspendFailure::OtherPod.as_str(),
        )?;
    }
    Ok(answer)
}

/// [`end_teardown_suspend_for_other_pod_in`] in its own transaction. A job
/// that records no pod is answered `None` without a write transaction.
pub fn end_teardown_suspend_for_other_pod(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
) -> Result<Option<OtherPodAnswer>> {
    if active_teardown_suspend_operation(conn, id)?.is_none_or(|operation| {
        operation.execution_generation != execution_generation || operation.pod_uid.is_none()
    }) {
        return Ok(None);
    }
    let tx = immediate_transaction(conn)?;
    let answer = end_teardown_suspend_for_other_pod_in(&tx, id, execution_generation)?;
    tx.commit()?;
    Ok(answer)
}

/// [`update_state_from`] for a teardown suspend of `execution_generation`.
/// In the same transaction, before the write,
/// [`end_teardown_suspend_for_other_pod_in`] refuses it with
/// [`TeardownSuspendClaimError::OtherPod`] when the generation's job records
/// a pod and the sandbox's route names another.
pub fn update_state_from_for_teardown_suspend(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
    edge: &'static Edge,
) -> std::result::Result<StateWriteOutcome, TeardownSuspendClaimError> {
    let tx = immediate_transaction(conn)?;
    if let Some(answer) = end_teardown_suspend_for_other_pod_in(&tx, id, execution_generation)? {
        tx.commit()?;
        return Err(TeardownSuspendClaimError::OtherPod(answer));
    }
    let outcome = update_state_from(&tx, id, edge)?;
    tx.commit()?;
    Ok(outcome)
}

/// The answer [`other_pod_answer`] gives `pod_uid` when the sandbox's runtime
/// runs `execution_generation`, and `None` otherwise, read in one snapshot.
pub fn other_pod_answer_at_generation(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
    pod_uid: &PodUid,
) -> Result<Option<OtherPodAnswer>> {
    let tx = Transaction::deferred(conn)?;
    let answer = if runtime_execution_generation(&tx, id)? == Some(execution_generation) {
        other_pod_answer(&tx, id, pod_uid)?
    } else {
        None
    };
    tx.commit()?;
    Ok(answer)
}

pub fn bind_suspended_teardown_operation(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
) -> Result<SupersededTeardownGeneration> {
    claim_teardown_suspend(conn, id, execution_generation, |tx| {
        bind_suspended_teardown_operation_in(tx, id, execution_generation)
    })
}

/// [`bind_suspended_teardown_operation`] for the execution in one pod: see
/// [`claim_teardown_suspend_for_pod`].
pub fn bind_suspended_teardown_operation_for_pod(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
    pod_uid: &PodUid,
) -> std::result::Result<SupersededTeardownGeneration, TeardownSuspendClaimError> {
    claim_teardown_suspend_for_pod(conn, id, execution_generation, pod_uid, |tx| {
        bind_suspended_teardown_operation_in(tx, id, execution_generation)
    })
}

/// Join the active job for `execution_generation` as the execution in the
/// pod `pod_uid`, in one IMMEDIATE transaction. A request that
/// [`other_pod_answer`] answers is refused with
/// [`TeardownSuspendClaimError::OtherPod`] before anything is written.
/// Otherwise `pod_uid` is recorded on the job, replacing the pod an earlier
/// claim recorded, and `true` is returned. With no active job for
/// `execution_generation`, nothing is written and `false` is returned: a
/// completed or failed job isn't reopened.
pub fn join_teardown_suspend_operation_for_pod(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
    pod_uid: &PodUid,
) -> std::result::Result<bool, TeardownSuspendClaimError> {
    let tx = immediate_transaction(conn)?;
    if let Some(answer) = other_pod_answer(&tx, id, pod_uid)? {
        return Err(TeardownSuspendClaimError::OtherPod(answer));
    }
    if active_teardown_suspend_operation(&tx, id)?
        .is_none_or(|operation| operation.execution_generation != execution_generation)
    {
        return Ok(false);
    }
    record_teardown_suspend_pod(&tx, id, execution_generation, pod_uid)?;
    tx.commit()?;
    Ok(true)
}

fn bind_suspended_teardown_operation_in(
    tx: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
) -> Result<SupersededTeardownGeneration> {
    let has_suspended_artifact = tx.query_row(
        "SELECT EXISTS (
             SELECT 1
             FROM sandboxes AS s
             JOIN local_artifacts AS a
               ON a.local_artifact_id = s.current_local_artifact_id
              AND a.sandbox_id = s.id
             WHERE s.id = ?1
               AND s.state = 'suspended'
               AND s.current_local_artifact_kind = 'full'
               AND s.current_local_artifact_origin = 'suspend'
               AND a.artifact_kind = 'full'
               AND a.artifact_origin = 'suspend'
         )",
        params![id],
        |row| row.get::<_, bool>(0),
    )?;
    if !has_suspended_artifact {
        return Err(Error::no_rows());
    }
    let claim = ensure_teardown_suspend_operation(tx, id, execution_generation)?;
    mark_teardown_suspend_operation_running(tx, id, execution_generation)?;
    Ok(claim)
}

pub(super) fn ensure_teardown_suspend_operation(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
) -> Result<SupersededTeardownGeneration> {
    if runtime_execution_generation(conn, id)?.is_some_and(|current| current > execution_generation)
    {
        return Err(Error::invalid_query());
    }
    if latest_teardown_suspend_operation(conn, id)?
        .is_some_and(|latest| latest.execution_generation > execution_generation)
    {
        return Err(Error::invalid_query());
    }
    if latest_teardown_suspend_operation(conn, id)?.is_some_and(|latest| {
        latest.execution_generation == execution_generation
            && latest.status == TeardownSuspendOperationStatus::Failed
    }) && !teardown_suspend_retry_admissible(conn, id, execution_generation)?
    {
        return Err(Error::no_rows());
    }
    let mut superseded_generation = None;
    if let Some(active) = active_teardown_suspend_operation(conn, id)? {
        if active.execution_generation > execution_generation {
            return Err(Error::invalid_query());
        }
        if active.execution_generation < execution_generation {
            superseded_generation = Some(active.execution_generation);
            super::store_job_failures::fail_job_permanent(
                conn,
                &active.job_id,
                TEARDOWN_SUSPEND_SUPERSEDED_REASON,
            )?;
        }
    }
    if active_teardown_suspend_operation(conn, id)?.is_none() {
        let job_id = JobId::new();
        let payload = serde_json::to_string(&TeardownSuspendJobPayload {
            execution_generation,
            published_artifact_id: None,
            pod_uid: None,
        })
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let dedup_key = format!("{id}:{execution_generation}");
        pplx_space_common_jobs::db::insert_job(
            conn.raw(),
            pplx_space_common_jobs::db::InsertJob {
                job_id: &job_id,
                kind: TEARDOWN_SUSPEND_JOB_KIND,
                payload: &payload,
                subject_id: Some(id),
                dedup_key: Some(&dedup_key),
                max_attempts: 1,
                traceparent: None,
                priority: pplx_space_common_jobs::JobPriority::default(),
            },
        )?;
    }
    Ok(superseded_generation)
}

pub(super) fn emit_teardown_suspend_lease_claim(
    sandbox_id: &str,
    execution_generation: ExecutionGeneration,
    superseded_generation: SupersededTeardownGeneration,
) {
    let Some(previous_generation) = superseded_generation else {
        return;
    };
    emit_sandbox_event(
        sandbox_id,
        SandboxEventType::ExecutionSuspendSuperseded,
        SandboxEventSource::SbxManager,
        SandboxEventDetails::default()
            .operation(PLANNED_TEARDOWN_SUSPEND_OPERATION)
            .trigger(SandboxEventTrigger::System)
            .result("superseded")
            .execution_generation(previous_generation.to_string())
            .reason(format!(
                "superseded by local execution lease generation {execution_generation}"
            )),
    );
}

#[cfg(any(test, feature = "test-support"))]
pub fn claim_teardown_suspend_operation(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
) -> Result<SupersededTeardownGeneration> {
    let tx = immediate_transaction(conn)?;
    let claim = ensure_teardown_suspend_operation(&tx, id, execution_generation)?;
    tx.commit()?;
    emit_teardown_suspend_lease_claim(id, execution_generation, claim);
    Ok(claim)
}

pub fn begin_teardown_suspend_operation(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
) -> Result<SupersededTeardownGeneration> {
    claim_teardown_suspend(conn, id, execution_generation, |tx| {
        begin_teardown_suspend_operation_in(tx, id, execution_generation)
    })
}

/// [`begin_teardown_suspend_operation`] for the execution in one pod: see
/// [`claim_teardown_suspend_for_pod`].
pub fn begin_teardown_suspend_operation_for_pod(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
    pod_uid: &PodUid,
) -> std::result::Result<SupersededTeardownGeneration, TeardownSuspendClaimError> {
    claim_teardown_suspend_for_pod(conn, id, execution_generation, pod_uid, |tx| {
        begin_teardown_suspend_operation_in(tx, id, execution_generation)
    })
}

fn begin_teardown_suspend_operation_in(
    tx: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
) -> Result<SupersededTeardownGeneration> {
    let claim = ensure_teardown_suspend_operation(tx, id, execution_generation)?;
    mark_teardown_suspend_operation_running(tx, id, execution_generation)?;
    Ok(claim)
}

pub(super) fn mark_teardown_suspend_operation_running(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
) -> Result<()> {
    let operation =
        active_teardown_suspend_operation(conn, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if operation.execution_generation != execution_generation {
        return Err(Error::invalid_query());
    }
    if operation.status == TeardownSuspendOperationStatus::Pending {
        pplx_space_common_jobs::db::mark_job_running(conn.raw(), &operation.job_id)?;
    }
    Ok(())
}

pub fn stage_teardown_suspend_artifact(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
    local_artifact_id: LocalArtifactId,
    local_path: &str,
) -> Result<()> {
    let tx = immediate_transaction(conn)?;
    let operation =
        active_teardown_suspend_operation(&tx, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if operation.execution_generation != execution_generation {
        return Err(Error::no_rows());
    }
    // New captures may stage only their admitted identity. Legacy recovery has
    // no attempt record and retains its existing canonical-artifact path.
    if super::read::suspend_attempt(&tx, id)?
        .is_some_and(|attempt| attempt.artifact_id != local_artifact_id)
    {
        return Err(Error::no_rows());
    }
    upsert_suspend_local_artifact(&tx, id, local_artifact_id, local_path)?;
    let changed = tx.execute(
        "UPDATE sandboxes
         SET current_local_artifact_id = ?1,
             current_local_artifact_kind = 'full',
             current_local_artifact_origin = 'suspend',
             suspend_predecessor_artifact_id = NULL,
             updated_at = ?2
         WHERE id = ?3
           AND unowned_state = 'suspending'",
        params![local_artifact_id.to_string(), now()?, id],
    )?;
    if changed != 1 {
        return Err(Error::no_rows());
    }
    tx.commit()?;
    Ok(())
}

pub(super) fn advance_teardown_suspend_lease(
    conn: &Connection,
    sandbox_id: &str,
    execution_generation: ExecutionGeneration,
) -> Result<SupersededTeardownGeneration> {
    if runtime_execution_generation(conn, sandbox_id)?
        .is_some_and(|current| current > execution_generation)
    {
        return Err(Error::invalid_query());
    }
    if latest_teardown_suspend_operation(conn, sandbox_id)?.is_some_and(|latest| {
        latest.execution_generation > execution_generation
            || (latest.execution_generation == execution_generation
                && latest.status == TeardownSuspendOperationStatus::Completed)
    }) {
        return Err(Error::invalid_query());
    }

    let mut superseded_generation = None;
    if let Some(active) = active_teardown_suspend_operation(conn, sandbox_id)? {
        if active.execution_generation == execution_generation {
            return Ok(superseded_generation);
        }
        superseded_generation = Some(active.execution_generation);
        super::store_job_failures::fail_job_permanent(
            conn,
            &active.job_id,
            TEARDOWN_SUSPEND_SUPERSEDED_REASON,
        )?;
    }

    Ok(superseded_generation)
}

pub(super) fn active_teardown_suspend_operation(
    conn: &Connection,
    sandbox_id: &str,
) -> Result<Option<TeardownSuspendOperation>> {
    let mut statement = conn.prepare(
        "SELECT job_id, payload, status
         FROM jobs
         WHERE kind = ?1
           AND subject_id = ?2
           AND status IN ('pending', 'running')
         ORDER BY created_at DESC, job_id DESC
         LIMIT 2",
    )?;
    let rows = statement
        .query_map(params![TEARDOWN_SUSPEND_JOB_KIND, sandbox_id], |row| {
            Ok((
                row.get::<_, JobId>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.len() > 1 {
        return Err(Error::from(rusqlite::Error::FromSqlConversionFailure(
            0,
            Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("multiple active teardown suspend jobs for sandbox {sandbox_id}"),
            )),
        )));
    }
    rows.into_iter()
        .next()
        .map(|(job_id, payload, status)| parse_teardown_suspend_operation(job_id, payload, status))
        .transpose()
        .map_err(Error::from)
}

/// Whether an active teardown-suspend job owns its row's
/// completion: it's `running`, for the generation the row's runtime belongs
/// to. That's the job a poll resumes, and the one the resumer drives (see
/// [`resumable_teardown_suspend_rows`]), so startup leaves only such a row to
/// its teardown (see [`startup_cleanup_intent`]).
fn teardown_job_owns_row(
    status: TeardownSuspendOperationStatus,
    job_generation: ExecutionGeneration,
    route_generation: Option<ExecutionGeneration>,
) -> bool {
    status == TeardownSuspendOperationStatus::Running && route_generation == Some(job_generation)
}

/// Whether `row` is `suspending` under one active teardown-suspend job that
/// owns its completion (see [`teardown_job_owns_row`]). More than one active
/// job, or one that doesn't decode, fails the read.
pub(super) fn teardown_owns_suspending_row(conn: &Connection, row: &SandboxRow) -> Result<bool> {
    if !row.state.is_unowned(SandboxState::Suspending) {
        return Ok(false);
    }
    Ok(
        active_teardown_suspend_operation(conn, &row.id)?.is_some_and(|operation| {
            teardown_job_owns_row(
                operation.status,
                operation.execution_generation,
                row.space_api_route_identity.execution_generation,
            )
        }),
    )
}

/// The resident's job and pin to recheck after waiting for the writer locks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResidentTeardownCapture {
    pub job_id: JobId,
    pub artifact_id: LocalArtifactId,
}

/// A row an active teardown-suspend job owns (see [`scan::resumable_teardown_suspends`]).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResumableTeardownSuspend {
    pub sandbox_id: String,
    pub execution_generation: ExecutionGeneration,
    pub resident: Option<ResidentTeardownCapture>,
}

/// Only a single readable, running job for the runtime's generation can
/// resume. With resident captures enabled, visit never-deferred jobs first,
/// then the earliest retries, breaking ties by sandbox id. A blocked driver
/// defers itself for less than one scan interval, so id order alone could
/// give the same residents every permit on every pass.
pub(crate) fn resumable_teardown_suspend_rows(
    conn: &Connection,
    include_resident_captures: bool,
) -> Result<Vec<ResumableTeardownSuspend>> {
    // Count all active jobs before checking their timestamps or decoding
    // them. Only a singleton supplies the selected columns. Never treat a
    // malformed deadline as a NULL (immediately eligible) retry.
    let mut statement = conn.prepare(sql!(
        "SELECT s.id, j.payload, j.status, s.space_api_route_execution_generation,
                j.job_id, a.local_artifact_id
           FROM sandboxes AS s
           JOIN jobs AS j ON j.subject_id = s.id
           LEFT JOIN local_artifacts AS a
             ON ?2 AND s.unowned_state IN ('paused', 'started')
            AND s.current_local_artifact_kind = 'full'
            AND s.current_local_artifact_origin = 'suspend'
            AND a.local_artifact_id = s.current_local_artifact_id
            AND a.sandbox_id = s.id
            AND a.artifact_kind = 'full' AND a.artifact_origin = 'suspend'
          WHERE (s.unowned_state = 'suspending' OR a.local_artifact_id IS NOT NULL)
            AND j.kind = ?1
            AND j.status IN ('pending', 'running')
          GROUP BY s.id
         HAVING COUNT(*) = 1
            AND (NOT ?2 OR j.next_attempt_at IS NULL
                 OR j.next_attempt_at = datetime(j.next_attempt_at))
          ORDER BY CASE WHEN ?2 THEN j.next_attempt_at END, s.id"
    ))?;
    let jobs = statement
        .query_map(
            params![TEARDOWN_SUSPEND_JOB_KIND, include_resident_captures],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, Option<String>>(5)?,
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut owned = Vec::new();
    for (sandbox_id, payload, status, route_generation, job_id, pin) in jobs {
        let status = TeardownSuspendOperationStatus::from_str(&status).ok();
        let route_generation =
            route_generation.and_then(|value| ExecutionGeneration::new(value).ok());
        match serde_json::from_str::<TeardownSuspendJobPayload>(&payload) {
            Ok(payload)
                if status.is_some_and(|status| {
                    teardown_job_owns_row(status, payload.execution_generation, route_generation)
                }) =>
            {
                let resident = if let Some(pin) = pin {
                    let (Ok(job_id), Ok(artifact_id)) = (job_id.parse(), pin.parse()) else {
                        tracing::warn!(%sandbox_id, "skipping invalid resident teardown identity");
                        continue;
                    };
                    Some(ResidentTeardownCapture {
                        job_id,
                        artifact_id,
                    })
                } else {
                    None
                };
                owned.push(ResumableTeardownSuspend {
                    sandbox_id,
                    execution_generation: payload.execution_generation,
                    resident,
                });
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(%sandbox_id, %error,
                    "skipping a row whose teardown job doesn't decode");
            }
        }
    }
    Ok(owned)
}

db_private_outside_tests! {
    fn latest_teardown_suspend_operation(
        conn: &Connection,
        sandbox_id: &str,
    ) -> Result<Option<TeardownSuspendOperation>> {
        conn.query_row(
            "SELECT job_id, payload, status
         FROM jobs
         WHERE kind = ?1
           AND subject_id = ?2
         ORDER BY created_at DESC, job_id DESC
         LIMIT 1",
            params![TEARDOWN_SUSPEND_JOB_KIND, sandbox_id],
            |row| parse_teardown_suspend_operation(row.get(0)?, row.get(1)?, row.get(2)?),
        )
        .optional()
    }
}

fn parse_teardown_suspend_operation(
    job_id: JobId,
    payload: String,
    status: String,
) -> rusqlite::Result<TeardownSuspendOperation> {
    let payload: TeardownSuspendJobPayload = serde_json::from_str(&payload).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(1, Type::Text, Box::new(error))
    })?;
    let status = TeardownSuspendOperationStatus::from_str(&status).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(2, Type::Text, Box::new(error))
    })?;
    Ok(TeardownSuspendOperation {
        job_id,
        execution_generation: payload.execution_generation,
        published_artifact_id: payload.published_artifact_id,
        pod_uid: payload.pod_uid,
        status,
    })
}

pub struct TeardownReleaseEvidence {
    pub runtime_generation: Option<ExecutionGeneration>,
    pub suspend: Option<TeardownSuspendStatus>,
    pub deleted: bool,
    pub activation_rolled_back: bool,
}

db_private_outside_tests! {
    /// Release evidence must describe one SQLite snapshot: a historical rollback
    /// cannot be combined with ownership from before a replacement activation.
    fn teardown_release_evidence(
        conn: &Connection,
        sandbox_id: &str,
        execution_generation: ExecutionGeneration,
    ) -> Result<TeardownReleaseEvidence> {
        let tx = Transaction::deferred(conn)?;
        let runtime_generation = runtime_execution_generation(&tx, sandbox_id)?;
        let suspend = teardown_suspend_status(&tx, sandbox_id)?;
        let deleted = execution_delete_receipt_covers(&tx, sandbox_id, execution_generation)?;
        // A job ended because another pod held the sandbox doesn't hold the
        // release back, as a completed one doesn't.
        let operation = suspend
            .as_ref()
            .and_then(|status| status.operation.as_ref());
        let operation_settled = match operation {
            None => true,
            Some(operation) => {
                operation.status == TeardownSuspendOperationStatus::Completed
                    || super::teardown_suspend_job_ended_for_other_pod(&tx, &operation.job_id)?
            }
        };
        let activation_rolled_back = match &suspend {
            Some(status)
                if runtime_generation.is_none()
                    && matches!(
                        status.state.unowned(),
                        Some(SandboxState::Created | SandboxState::Stopped)
                    )
                    && operation_settled =>
            {
                completed_activation_rollback_covers(
                    &tx,
                    sandbox_id,
                    status.state,
                    execution_generation,
                )?
            }
            _ => false,
        };
        tx.commit()?;
        Ok(TeardownReleaseEvidence {
            runtime_generation,
            suspend,
            deleted,
            activation_rolled_back,
        })
    }
}

fn completed_activation_rollback_covers(
    conn: &Connection,
    sandbox_id: &str,
    state: SandboxStatus,
    execution_generation: ExecutionGeneration,
) -> Result<bool> {
    let receipt = conn.query_row(
        sql!("SELECT transition_receipt_id, transition_receipt_kind,
                     transition_receipt_target_state, transition_receipt_execution_generation,
                     transition_receipt_reason_code, transition_receipt_activation_attempt_id
                FROM sandboxes s
               WHERE s.id = ?1
                 AND s.state IN ('created', 'stopped')
                 AND s.space_api_route_execution_generation IS NULL
                 AND s.uid IS NULL AND s.slot IS NULL AND s.guest_cid IS NULL
                 AND s.pid IS NULL AND s.spaced_host_pid IS NULL AND s.netgtw_pid IS NULL
                 AND s.vsock_uds_path IS NULL AND s.api_socket_path IS NULL
                 AND s.space_api_route_generation IS NULL
                 AND s.space_api_route_node_id IS NULL
                 AND s.space_api_route_pod_uid IS NULL
                 AND s.space_api_route_substrate_kind IS NULL
                 AND s.space_api_route_activation_attempt_id IS NULL
                 AND s.cleanup_completion IS NULL AND s.cleanup_keep_filesystem IS NULL
                 AND NOT EXISTS (SELECT 1 FROM sandbox_cleanup_episodes e WHERE e.sandbox_id = s.id)"),
        [sandbox_id],
        |row| Ok(RawSandboxStatePublicationMetadata {
            quarantine_reason_code: None,
            transition_receipt_id: row.get(0)?,
            transition_receipt_kind: row.get(1)?,
            transition_receipt_target_state: row.get(2)?,
            transition_receipt_execution_generation: row.get(3)?,
            transition_receipt_reason_code: row.get(4)?,
            transition_receipt_activation_attempt_id: row.get(5)?,
        }),
    ).optional()?;
    // Missing or malformed receipts supply no release authority. In particular,
    // absence of a runtime generation is also normal after a failed suspend.
    Ok(receipt.is_some_and(|receipt| {
        matches!(
            receipt.decode(state),
            Ok(SandboxStatePublicationMetadata::TransitionReceipt(receipt))
                if receipt.kind() == SandboxTransitionReceiptKind::ActivationRollback
                    && receipt.execution_generation() >= execution_generation
        )
    }))
}

db_private_outside_tests! {
    fn teardown_suspend_status(
        conn: &Connection,
        sandbox_id: &str,
    ) -> Result<Option<TeardownSuspendStatus>> {
        let status = conn
            .query_row(
                "SELECT s.state,
                s.current_local_artifact_id,
                s.current_local_artifact_kind,
                s.current_local_artifact_origin,
                a.local_path,
                COALESCE(a.backup_completed_at IS NOT NULL, FALSE),
                s.cleanup_state
         FROM sandboxes AS s
         LEFT JOIN local_artifacts AS a
           ON a.local_artifact_id = s.current_local_artifact_id
          AND a.sandbox_id = s.id
         WHERE s.id = ?1",
                params![sandbox_id],
                |row| {
                    let state_text = row.get::<_, String>(0)?;
                    let cleanup_text = row.get::<_, Option<String>>(6)?;
                    let state = SandboxStatus::from_columns(&state_text, cleanup_text.as_deref())
                        .ok_or_else(|| {
                            rusqlite::Error::FromSqlConversionFailure(
                                0,
                                Type::Text,
                                Box::new(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    format!(
                                        "unknown sandbox state {state_text:?}, cleanup {cleanup_text:?}"
                                    ),
                                )),
                            )
                        })?;
                    let local_artifact_id = row
                        .get::<_, Option<String>>(1)?
                        .map(|value| {
                            LocalArtifactId::from_str(&value).map_err(|error| {
                                rusqlite::Error::FromSqlConversionFailure(
                                    1,
                                    Type::Text,
                                    Box::new(error),
                                )
                            })
                        })
                        .transpose()?;
                    let artifact_kind = row
                        .get::<_, Option<String>>(2)?
                        .map(|value| {
                            ArtifactKind::from_str(&value).map_err(|error| {
                                rusqlite::Error::FromSqlConversionFailure(
                                    2,
                                    Type::Text,
                                    Box::new(error),
                                )
                            })
                        })
                        .transpose()?;
                    let artifact_origin = row
                        .get::<_, Option<String>>(3)?
                        .map(|value| {
                            ArtifactOrigin::from_str(&value).map_err(|error| {
                                rusqlite::Error::FromSqlConversionFailure(
                                    3,
                                    Type::Text,
                                    Box::new(error),
                                )
                            })
                        })
                        .transpose()?;
                    let artifact_path = row.get::<_, Option<String>>(4)?;
                    let backup_completed = row.get::<_, bool>(5)?;

                    let artifact = match (
                        local_artifact_id,
                        artifact_kind,
                        artifact_origin,
                        artifact_path,
                    ) {
                        (None, None, None, None) => None,
                        (
                            Some(local_artifact_id),
                            Some(ArtifactKind::Full),
                            Some(ArtifactOrigin::Suspend),
                            Some(local_path),
                        ) => Some(LocalArtifactRow {
                            local_artifact_id,
                            sandbox_id: sandbox_id.to_string(),
                            artifact_kind: ArtifactKind::Full,
                            artifact_origin: ArtifactOrigin::Suspend,
                            snapshot_name: None,
                            local_path,
                        }),
                        _ => {
                            return Err(rusqlite::Error::FromSqlConversionFailure(
                                1,
                                Type::Text,
                                Box::new(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "sandbox suspend artifact pin is incomplete or invalid",
                                )),
                            ));
                        }
                    };

                    Ok((state, artifact, backup_completed))
                },
            )
            .optional()?;
        let Some((state, artifact, backup_completed)) = status else {
            return Ok(None);
        };
        Ok(Some(TeardownSuspendStatus {
            state,
            operation: latest_teardown_suspend_operation(conn, sandbox_id)?,
            artifact,
            backup_completed,
        }))
    }
}

pub fn complete_teardown_suspend(
    conn: &Connection,
    sandbox_id: &str,
    execution_generation: ExecutionGeneration,
    published_artifact_id: Option<LocalArtifactId>,
) -> Result<bool> {
    let tx = immediate_transaction(conn)?;
    let Some(operation) = active_teardown_suspend_operation(&tx, sandbox_id)? else {
        return Ok(false);
    };
    if operation.execution_generation != execution_generation {
        return Ok(false);
    }
    if let Some(published_artifact_id) = published_artifact_id {
        if !teardown_suspend_artifact_is_current_and_backed(&tx, sandbox_id, published_artifact_id)?
        {
            return Ok(false);
        }
        bind_teardown_suspend_artifact(&tx, &operation, published_artifact_id)?;
    }
    mark_teardown_suspend_operation_running(&tx, sandbox_id, execution_generation)?;
    if !pplx_space_common_jobs::db::complete_job(tx.raw(), &operation.job_id, 0)? {
        return Err(Error::no_rows());
    }
    tx.commit()?;
    Ok(true)
}

pub fn bind_completed_teardown_suspend_artifact(
    conn: &Connection,
    sandbox_id: &str,
    execution_generation: ExecutionGeneration,
    published_artifact_id: LocalArtifactId,
) -> Result<bool> {
    let tx = immediate_transaction(conn)?;
    let Some(operation) = latest_teardown_suspend_operation(&tx, sandbox_id)? else {
        return Ok(false);
    };
    if operation.execution_generation != execution_generation
        || operation.status != TeardownSuspendOperationStatus::Completed
        || operation.published_artifact_id.is_some()
        || !teardown_suspend_artifact_is_current_and_backed(&tx, sandbox_id, published_artifact_id)?
    {
        return Ok(false);
    }
    bind_teardown_suspend_artifact(&tx, &operation, published_artifact_id)?;
    tx.commit()?;
    Ok(true)
}

fn teardown_suspend_artifact_is_current_and_backed(
    conn: &Connection,
    sandbox_id: &str,
    published_artifact_id: LocalArtifactId,
) -> Result<bool> {
    conn.query_row(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes AS s
               JOIN local_artifacts AS a
                 ON a.local_artifact_id = s.current_local_artifact_id
                AND a.sandbox_id = s.id
              WHERE s.id = ?1
                AND s.state = 'suspended'
                AND s.current_local_artifact_id = ?2
                AND s.current_local_artifact_kind = 'full'
                AND s.current_local_artifact_origin = 'suspend'
                AND a.backup_completed_at IS NOT NULL
         )",
        params![sandbox_id, published_artifact_id.to_string()],
        |row| row.get(0),
    )
}

fn bind_teardown_suspend_artifact(
    conn: &Connection,
    operation: &TeardownSuspendOperation,
    published_artifact_id: LocalArtifactId,
) -> Result<()> {
    write_teardown_suspend_payload(
        conn,
        &operation.job_id,
        &TeardownSuspendJobPayload {
            execution_generation: operation.execution_generation,
            published_artifact_id: Some(published_artifact_id),
            pod_uid: operation.pod_uid.clone(),
        },
    )
}

fn write_teardown_suspend_payload(
    conn: &Connection,
    job_id: &JobId,
    payload: &TeardownSuspendJobPayload,
) -> Result<()> {
    let payload = serde_json::to_string(payload)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    if conn.execute(
        "UPDATE jobs SET payload = ?1 WHERE job_id = ?2",
        params![payload, job_id],
    )? != 1
    {
        return Err(Error::no_rows());
    }
    Ok(())
}
