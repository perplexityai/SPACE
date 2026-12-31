//! The grant outlives its session. Only a committed claim may supply a
//! launcher with a send deadline; recovery reads never issue another one.
use super::*;
use pplx_space_accounts::UserId;
use pplx_space_postgres_pool::{Db, Tx};
use sqlx::types::Uuid;

// The supervisor starts fencing halfway through the margin. Allow a
// five-second poll plus a twelve-second attempt before that fallback.
pub const MIN_WITHDRAWAL_MS: u32 = 40_000;

#[derive(Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LaunchSpec {
    pub name: String,
    pub executable: String,
    pub pod_uid: Option<String>,
    pub allow_vm_fence: bool,
    pub withdrawal_margin_ms: u32,
    pub issued_at: i64,
}

#[derive(Clone)]
pub struct Reservation {
    pub request_id: Uuid,
    pub operation_id: Uuid,
    pub actor_id: UserId,
    pub sandbox_id: SandboxId,
    pub org_id: OrgId,
    pub revision: i64,
    pub launch_digest: [u8; 32],
    pub specification: LaunchSpec,
    pub node_id: NodeId,
    pub activation_id: SandboxActivationAttemptId,
    pub execution_generation: ExecutionGeneration,
    pub daemon_id: String,
    pub start_by: OffsetDateTime,
    pub recover_by: OffsetDateTime,
    pub expires_at: OffsetDateTime,
}

/// Run in the session insert transaction. A refusal rolls back both writes.
pub async fn reserve(tx: &mut Tx<'_>, session: &str, grant: &Reservation) -> Result<bool, DbError> {
    // A worker may never have been authorized to poll. Reap only the
    // competing unspent slot under its row lock, never a lost claim.
    sqlx::query(sql!(
        "UPDATE sandbox_policy_grants SET admission_closed_at = clock_timestamp(),
             withdrawn_at = clock_timestamp()
         WHERE sandbox_id = $1 AND execution_generation = $2 AND withdrawn_at IS NULL
           AND spent_at IS NULL AND recover_by <= clock_timestamp()"
    ))
    .bind(grant.sandbox_id)
    .bind(grant.execution_generation)
    .execute((&mut *tx).into_sqlx())
    .await?;
    Ok(sqlx::query(sql!(
        "INSERT INTO sandbox_policy_grants
         (org_id, request_id, operation_id, session_id, sandbox_id, actor_id,
          revision, launch_digest, specification, node_id, activation_id,
          execution_generation, daemon_id, start_by, recover_by, expires_at)
         SELECT d.org_id, $2, $3, d.session_id, d.sandbox_id, d.actor_user_id,
                $4, $5, $6::jsonb || jsonb_build_object('session_epoch', d.revocation_epoch,
                    'org_epoch', COALESCE(o.epoch, 0)),
                $7, $8, $9, $10, $11, $12, $13
         FROM data_plane_sessions d
         LEFT JOIN data_plane_org_revocation_epochs o ON o.org_id = d.org_id
         WHERE d.session_id = $1 AND d.org_id = $14 AND d.sandbox_id = $15
           AND d.actor_user_id = $16 AND d.kind = 'process' AND d.state = 'pending'
           AND d.revocation_status = 'active' AND d.backend_process_id IS NULL
           AND $11 > clock_timestamp() AND $13 <= d.expires_at
           AND $4 > 0 AND $9 > 0 AND $10 <> '' AND jsonb_typeof($6) = 'object'
           AND NOT ($6::jsonb ? 'egress')
         ON CONFLICT DO NOTHING"
    ))
    .bind(session)
    .bind(grant.request_id)
    .bind(grant.operation_id)
    .bind(grant.revision)
    .bind(grant.launch_digest.as_slice())
    .bind(sqlx::types::Json(&grant.specification))
    .bind(grant.node_id)
    .bind(grant.activation_id)
    .bind(grant.execution_generation)
    .bind(&grant.daemon_id)
    .bind(grant.start_by)
    .bind(grant.recover_by)
    .bind(grant.expires_at)
    .bind(grant.org_id)
    .bind(grant.sandbox_id)
    .bind(grant.actor_id)
    .execute(tx.into_sqlx())
    .await?
    .rows_affected()
        == 1)
}

pub struct Claim<'a> {
    pub session_id: &'a str,
    pub actor_id: UserId,
    pub operation_id: Uuid,
    pub node_id: NodeId,
    pub node_execution_id: Uuid,
    pub dispatch_id: Uuid,
    pub launch_digest: &'a [u8; 32],
}

#[derive(FromRow)]
pub struct Subject {
    pub actor_id: UserId,
    pub org_id: OrgId,
    pub sandbox_id: SandboxId,
    pub session_epoch: i64,
    pub org_epoch: i64,
    pub token_hash: String,
}

/// Re-read the binding independently of the adapter's lifetime. A closed
/// session needs a separate output authorization, never its launch token.
pub async fn subject(
    executor: impl Executor<'_>,
    session: &str,
) -> Result<Option<Subject>, DbError> {
    Ok(sqlx::query_as(sql!(
        "SELECT g.actor_id, g.org_id, g.sandbox_id, d.revocation_epoch AS session_epoch,
                COALESCE(o.epoch, 0) AS org_epoch, d.token_hash
         FROM sandbox_policy_grants g
         JOIN data_plane_sessions d USING (session_id, org_id, sandbox_id)
         LEFT JOIN data_plane_org_revocation_epochs o ON o.org_id = d.org_id
         WHERE g.session_id = $1 AND d.actor_user_id = g.actor_id
           AND d.state IN ('pending', 'open') AND d.revocation_status = 'active'
           AND d.token_hash IS NOT NULL AND d.token_expires_at > clock_timestamp()
           AND d.expires_at > clock_timestamp() AND g.expires_at > clock_timestamp()
           AND g.revoked_at IS NULL AND g.admission_closed_at IS NULL
           AND (g.specification->>'session_epoch')::bigint = d.revocation_epoch"
    ))
    .bind(session)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

#[derive(FromRow)]
pub struct Retained {
    pub started: bool,
    pub outcome: Option<String>,
    pub withdrawn: bool,
    pub output_dispatch: Option<Uuid>,
}

/// A current independent read decision is required even after collection.
/// Outcome never exposes guest routing or a reusable launch credential.
pub async fn retained(
    executor: impl Executor<'_>,
    actor: UserId,
    org: OrgId,
    sandbox: SandboxId,
    session: &str,
    operation: Uuid,
    (session_epoch, org_epoch): (i64, i64),
) -> Result<Option<Retained>, DbError> {
    Ok(sqlx::query_as(sql!(
        "SELECT g.started_at IS NOT NULL AS started, g.outcome,
                g.withdrawn_at IS NOT NULL AS withdrawn,
                CASE WHEN g.outcome = 'exited' AND g.revoked_at IS NULL
                      AND (g.specification->>'session_epoch')::bigint = $7
                      AND ((d.session_id IS NULL AND (g.specification->>'org_epoch')::bigint = $6)
                          OR (d.state = 'closed' AND d.revocation_status = 'active'
                          AND d.revocation_epoch = $7 AND d.actor_user_id = g.actor_id
                          AND d.org_id = g.org_id AND d.sandbox_id = g.sandbox_id
                          AND d.backend_process_id = g.session_id))
                      AND g.runtime_proof = 'drained' AND g.withdrawn_at IS NOT NULL
                      AND s.active_node_id = g.node_id AND s.lifecycle = 'started'
                      AND (EXISTS (SELECT 1 FROM sandbox_direct_route_identities r
                         WHERE r.sandbox_id = s.id AND r.current_node_id = g.node_id
                           AND g.specification->>'pod_uid' IS NULL
                           AND r.activation_attempt_id = g.activation_id
                           AND r.execution_generation = g.execution_generation)
                        OR EXISTS (SELECT 1 FROM sandbox_k8s_executions e
                           JOIN node_k8s nk ON nk.k8s_node_name = e.k8s_node_name
                           WHERE e.sandbox_id = g.sandbox_id AND e.active AND nk.node_id = g.node_id
                             AND e.state = 'running'
                             AND e.generation = g.execution_generation AND e.route_activation_id = g.activation_id
                             AND e.pod_uid = g.specification->>'pod_uid' AND e.pod_uid <> ''))
                     THEN g.dispatch_id END AS output_dispatch
         FROM sandbox_policy_grants g JOIN sandboxes s ON s.id = g.sandbox_id AND s.org_id = g.org_id
         LEFT JOIN data_plane_sessions d ON d.session_id = g.session_id
         LEFT JOIN data_plane_org_revocation_epochs o ON o.org_id = g.org_id
         WHERE g.actor_id = $1 AND g.org_id = $2 AND g.sandbox_id = $3
           AND g.session_id = $4 AND g.operation_id = $5 AND COALESCE(o.epoch, 0) = $6"
    )).bind(actor).bind(org).bind(sandbox).bind(session).bind(operation).bind(org_epoch).bind(session_epoch)
        .fetch_optional(executor.into_sqlx()).await?)
}

#[derive(FromRow)]
pub struct Permit {
    pub node_execution_id: Uuid,
    pub activation_id: SandboxActivationAttemptId,
    pub execution_generation: ExecutionGeneration,
    pub revision: i64,
    pub daemon_id: String,
    pub start_by: OffsetDateTime,
    pub expires_at: OffsetDateTime,
    #[sqlx(json)]
    pub specification: LaunchSpec,
}

/// Acquire the same session lock as revocation, then check the live owner
/// and clock after waiting. Never expose a permit before commit.
pub async fn claim(db: &Db, claim: &Claim<'_>) -> Result<Option<Permit>, DbError> {
    let mut tx = db.begin().await?;
    let eligible = sqlx::query_scalar::<_, bool>(sql!(
        "WITH owner AS MATERIALIZED (
             SELECT id, org_id, lifecycle, active_node_id, guest_config_generation,
                    guest_config_applied_generation, guest_config_service_generation, guest_config_apply_state
             FROM sandboxes WHERE id = (SELECT sandbox_id FROM sandbox_policy_grants WHERE operation_id = $3)
             FOR UPDATE
         )
         SELECT true FROM data_plane_sessions d
         JOIN sandbox_policy_grants g USING (session_id, org_id, sandbox_id)
         JOIN owner s ON s.id = g.sandbox_id AND s.org_id = g.org_id
         WHERE d.session_id = $1 AND d.actor_user_id = $2 AND g.actor_id = $2
           AND g.operation_id = $3 AND g.node_id = $4 AND g.launch_digest = $5
           AND d.state = 'pending' AND d.revocation_status = 'active'
           AND d.backend_process_id IS NULL AND g.spent_at IS NULL
           AND g.revoked_at IS NULL AND g.admission_closed_at IS NULL
           AND (g.specification->>'session_epoch')::bigint = d.revocation_epoch
           AND s.lifecycle = 'started' AND s.active_node_id = g.node_id
           AND s.guest_config_generation = g.revision
           AND s.guest_config_applied_generation = g.revision
           AND s.guest_config_service_generation = g.daemon_id
           AND s.guest_config_apply_state = 'applied'
         FOR UPDATE OF d, g"
    ))
    .bind(claim.session_id)
    .bind(claim.actor_id)
    .bind(claim.operation_id)
    .bind(claim.node_id)
    .bind(claim.launch_digest.as_slice())
    .fetch_optional((&mut tx).into_sqlx())
    .await?;
    if eligible.is_none() {
        tx.rollback().await?;
        return Ok(None);
    }
    // Placement locks the sandbox before its route. Acquire route locks
    // only after the preceding statement owns the sandbox row.
    let permit = sqlx::query_as::<_, Permit>(sql!(
        "UPDATE sandbox_policy_grants g
         SET spent_at = clock_timestamp(), dispatch_id = $2, node_execution_id = $3
         WHERE g.operation_id = $1 AND g.start_by > clock_timestamp()
           AND (EXISTS (SELECT 1 FROM sandbox_direct_route_identities r
                    WHERE r.sandbox_id = g.sandbox_id AND r.current_node_id = g.node_id
                      AND g.specification->>'pod_uid' IS NULL
                      AND r.execution_generation = g.execution_generation
                      AND r.activation_attempt_id = g.activation_id FOR SHARE)
             OR EXISTS (SELECT 1 FROM sandbox_k8s_executions e
                    JOIN node_k8s nk ON nk.k8s_node_name = e.k8s_node_name
                    WHERE e.sandbox_id = g.sandbox_id AND e.active AND nk.node_id = g.node_id
                      AND e.state = 'running'
                      AND e.pod_uid = g.specification->>'pod_uid' AND e.pod_uid <> ''
                      AND e.generation = g.execution_generation
                      AND e.route_activation_id = g.activation_id FOR SHARE))
           AND EXISTS (SELECT 1 FROM data_plane_sessions d WHERE d.session_id = g.session_id
             AND d.adapter_state->>'dispatch_id' = $2::uuid::text
             AND d.adapter_state->>'operation_id' = g.operation_id::text
             AND d.expires_at > clock_timestamp() AND d.token_expires_at > clock_timestamp()
             AND d.attach_deadline_at > clock_timestamp())
         RETURNING node_execution_id, activation_id, execution_generation, revision, daemon_id,
                   start_by, expires_at, specification"
    ))
    .bind(claim.operation_id)
    .bind(claim.dispatch_id)
    .bind(claim.node_execution_id)
    .fetch_optional((&mut tx).into_sqlx())
    .await;
    let permit = match permit {
        // Roll back only this claim. The committed reservation remains
        // unspent and recovery closes it at recover_by like any lost claim.
        Err(sqlx::Error::Database(error))
            if error.is_unique_violation()
                && error.constraint() == Some("sandbox_policy_grants_vm") =>
        {
            tx.rollback().await?;
            return Ok(None);
        }
        result => result?,
    };
    if permit.is_some() {
        let bound = sqlx::query(sql!(
            "UPDATE data_plane_sessions SET backend_process_id = session_id,
                backend_process_bound_at = clock_timestamp(), updated_at = clock_timestamp()
             WHERE session_id = $1 AND expires_at > clock_timestamp()
               AND token_expires_at > clock_timestamp() AND attach_deadline_at > clock_timestamp()
               AND EXISTS (SELECT 1 FROM sandbox_policy_grants
                   WHERE operation_id = $2 AND start_by > clock_timestamp())"
        ))
        .bind(claim.session_id)
        .bind(claim.operation_id)
        .execute((&mut tx).into_sqlx())
        .await?;
        if bound.rows_affected() != 1 {
            tx.rollback().await?;
            return Ok(None);
        }
    }
    tx.commit().await?;
    Ok(permit)
}

#[derive(FromRow)]
pub struct Pending {
    #[sqlx(json)]
    pub specification: LaunchSpec,
    pub actor_id: UserId,
    pub sandbox_id: SandboxId,
    pub revision: i64,
    pub launch_digest: Vec<u8>,
    pub expires_at: OffsetDateTime,
    pub admission_closed_at: Option<OffsetDateTime>,
    pub withdrawn_at: Option<OffsetDateTime>,
    pub operation_id: Uuid,
    pub session_id: String,
    pub dispatch_id: Option<Uuid>,
    pub node_execution_id: Option<Uuid>,
    pub activation_id: SandboxActivationAttemptId,
    pub execution_generation: ExecutionGeneration,
    pub daemon_id: String,
    pub recover_by: OffsetDateTime,
    pub revoked_at: Option<OffsetDateTime>,
    pub started_at: Option<OffsetDateTime>,
    pub outcome: Option<String>,
    pub runtime_proof: Option<String>,
}

pub async fn inspect(
    executor: impl Executor<'_>,
    node: NodeId,
    operation: Uuid,
) -> Result<Option<Pending>, DbError> {
    Ok(sqlx::query_as(sql!(
        "SELECT specification, actor_id, sandbox_id, revision, launch_digest, expires_at, admission_closed_at,
                withdrawn_at, operation_id, session_id, dispatch_id, node_execution_id, activation_id,
                execution_generation, daemon_id, recover_by, revoked_at, started_at, outcome, runtime_proof
         FROM sandbox_policy_grants WHERE node_id = $1 AND operation_id = $2"
    ))
    .bind(node)
    .bind(operation)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

pub async fn pending(
    executor: impl Executor<'_>,
    node: NodeId,
    after: Option<(bool, OffsetDateTime, Uuid)>,
) -> Result<Vec<Pending>, DbError> {
    let (revoked, key) = after.map(|(r, t, id)| (r, (t, id))).unzip();
    let (time, id) = key.unzip();
    Ok(sqlx::query_as(sql!(
        "WITH work AS (SELECT specification, actor_id, sandbox_id, revision, launch_digest, expires_at, admission_closed_at,
                withdrawn_at, operation_id, session_id, dispatch_id, node_execution_id, activation_id, execution_generation,
                daemon_id, recover_by, COALESCE(revoked_at, CASE WHEN expires_at <= statement_timestamp() OR NOT EXISTS (
                    SELECT 1 FROM data_plane_sessions d
                    WHERE d.session_id = g.session_id AND d.org_id = g.org_id
                      AND d.actor_user_id = g.actor_id AND d.sandbox_id = g.sandbox_id
                      AND d.state IN ('pending','open','closed') AND d.revocation_status = 'active'
                      AND d.expires_at > statement_timestamp()
                      AND (g.specification->>'session_epoch')::bigint = d.revocation_epoch
                ) THEN statement_timestamp() END) AS revoked_at, started_at, outcome, runtime_proof
         FROM sandbox_policy_grants g WHERE node_id = $1 AND receipt_reclaimed_at IS NULL
           AND ((withdrawn_at IS NULL AND (spent_at IS NOT NULL OR revoked_at IS NOT NULL OR recover_by <= statement_timestamp()))
             OR (runtime_proof = 'drained' AND outcome = 'unknown' AND revoked_at IS NULL
                 AND withdrawn_at > statement_timestamp() - INTERVAL '15 minutes')
             OR (withdrawn_at IS NOT NULL AND spent_at IS NOT NULL AND NOT EXISTS (
                 SELECT 1 FROM sandbox_direct_route_identities r
                 WHERE r.sandbox_id = g.sandbox_id AND r.current_node_id = g.node_id
                   AND r.execution_generation = g.execution_generation)
               AND NOT EXISTS (SELECT 1 FROM sandbox_k8s_executions e
                 WHERE e.sandbox_id = g.sandbox_id AND e.active
                   AND e.generation = g.execution_generation))))
         SELECT * FROM work
         WHERE (revoked_at IS NULL, recover_by, operation_id) >
               (NOT COALESCE($4, true), COALESCE($2, '-infinity'::timestamptz), $3)
         ORDER BY revoked_at IS NULL, recover_by, operation_id LIMIT 32"
    ))
    .bind(node)
    .bind(time)
    .bind(id)
    .bind(revoked)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// A worker reports observations, never a decision to release capacity.
#[derive(Clone, Copy, Debug)]
pub enum Evidence {
    Started,
    Exited,
    Unknown,
    AdmissionClosed,
    TreeDrained,
    RuntimeStopped,
    Unused,
    ReceiptReclaimed,
}

/// Closing the runtime ends observation, not necessarily with an exit code.
/// A delayed positive report can refine uncertainty without reopening admission.
/// The last required enforcer releases occupancy in the same write.
pub async fn report(
    db: &Db,
    node: NodeId,
    operation: Uuid,
    dispatch: Option<Uuid>,
    evidence: Evidence,
) -> Result<bool, DbError> {
    let event = match evidence {
        Evidence::Started => "started",
        Evidence::Exited => "exited",
        Evidence::Unknown => "unknown",
        Evidence::AdmissionClosed => "closed",
        Evidence::TreeDrained => "drained",
        Evidence::RuntimeStopped => "stopped",
        Evidence::Unused => "unused",
        Evidence::ReceiptReclaimed => "reclaimed",
    };
    let mut tx = db.begin().await?;
    // Match revocation's session-before-grant order. Either exit observer
    // may win; an expired, collected or revoked session stays untouched.
    if matches!(evidence, Evidence::Exited) {
        sqlx::query(sql!(
            "UPDATE data_plane_sessions d SET state = 'closed', adapter_state = '{}'::jsonb,
                    updated_at = clock_timestamp()
             FROM sandbox_policy_grants g
             WHERE g.node_id = $1 AND g.operation_id = $2 AND g.dispatch_id = $3
               AND d.session_id = g.session_id AND d.backend_process_id = g.session_id
               AND d.org_id = g.org_id AND d.sandbox_id = g.sandbox_id AND d.actor_user_id = g.actor_id
               AND d.state IN ('pending','open') AND d.revocation_status = 'active'
               AND d.revocation_epoch = (g.specification->>'session_epoch')::bigint
               AND d.expires_at > clock_timestamp() AND g.revoked_at IS NULL"
        )).bind(node).bind(operation).bind(dispatch).execute((&mut tx).into_sqlx()).await?;
    }
    let updated = sqlx::query(sql!(
        "UPDATE sandbox_policy_grants
         SET receipt_reclaimed_at = CASE WHEN $4 = 'reclaimed'
                 THEN COALESCE(receipt_reclaimed_at, clock_timestamp()) ELSE receipt_reclaimed_at END,
             started_at = CASE WHEN $4 IN ('started','exited')
                 THEN COALESCE(started_at, clock_timestamp()) ELSE started_at END,
             outcome = CASE WHEN $4 = 'exited' THEN 'exited'
                 WHEN $4 IN ('unknown','drained','stopped') THEN COALESCE(outcome, 'unknown')
                 ELSE outcome END,
             admission_closed_at = CASE WHEN $4 IN ('closed','drained','stopped','unused')
                 THEN COALESCE(admission_closed_at, clock_timestamp()) ELSE admission_closed_at END,
             runtime_proof = CASE WHEN $4 IN ('drained','stopped')
                 THEN COALESCE(runtime_proof, $4) ELSE runtime_proof END,
             withdrawn_at = CASE WHEN $4 IN ('unused','drained','stopped')
                 THEN COALESCE(withdrawn_at, clock_timestamp()) ELSE withdrawn_at END
         WHERE node_id = $1 AND operation_id = $2 AND dispatch_id IS NOT DISTINCT FROM $3
           AND CASE $4::text
             WHEN 'unused' THEN spent_at IS NULL AND (revoked_at IS NOT NULL OR recover_by <= clock_timestamp())
             WHEN 'reclaimed' THEN spent_at IS NOT NULL AND withdrawn_at IS NOT NULL
             WHEN 'drained' THEN spent_at IS NOT NULL AND admission_closed_at IS NOT NULL
             WHEN 'unknown' THEN spent_at IS NOT NULL AND started_at IS NULL AND recover_by <= clock_timestamp()
             ELSE spent_at IS NOT NULL END"
    )).bind(node).bind(operation).bind(dispatch).bind(event)
        .execute((&mut tx).into_sqlx()).await?.rows_affected() == 1;
    tx.commit().await?;
    Ok(updated)
}
