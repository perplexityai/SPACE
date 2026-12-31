//! Only a fresh claim returns a last-start deadline. Worker recovery returns
//! observations, not a replayable command or send permission.
use super::*;
use crate::proto::{
    ClaimProcessDispatchRequest, ClaimProcessDispatchResponse, GetNodeSandboxDesiredStateRequest,
    GetNodeSandboxDesiredStateResponse, ProcessDispatchStatus, ReportProcessDispatchRequest,
    process_dispatch_status::{Outcome, Runtime},
    report_process_dispatch_request::Evidence,
};
use pplx_space_data_plane_session_store::direct::grants;
use pplx_space_node_model::NodeRole;
use pplx_space_rpc_auth::{AuthenticatedNodeIdentity, NodeApiAuthenticatedCaller};
use pplx_space_sbx_mgr_client::operations::ProcessDispatch;

fn refused() -> Status {
    Status::failed_precondition("dispatch binding is not current")
}

fn storage_error(error: pplx_space_postgres_pool::DbError) -> Status {
    tracing::warn!(kind = ?error.kind(), "dispatch storage unavailable");
    Status::unavailable("dispatch storage unavailable")
}

async fn worker<T>(db: &Db, request: &Request<T>) -> Result<NodeId, Status> {
    let denied = || Status::permission_denied("authorized dispatch worker required");
    let caller = request
        .extensions()
        .get::<NodeApiAuthenticatedCaller>()
        .ok_or_else(denied)?;
    if !caller.process_dispatch_allowed() {
        return Err(denied());
    }
    use pplx_space_node_registration_store::{lookup, nodes_for_identity};
    match caller.node_identity() {
        AuthenticatedNodeIdentity::Kubernetes(identity) => {
            let nodes =
                nodes_for_identity(db, identity.name(), identity.uid(), &[NodeRole::Worker])
                    .await
                    .map_err(storage_error)?;
            return match nodes.as_slice() {
                [(node, Some(true))] => Ok(*node),
                _ => Err(denied()),
            };
        }
        AuthenticatedNodeIdentity::RemoteAddress => {}
        _ => return Err(denied()),
    }
    let address = crate::normalize_ip(request.remote_addr().ok_or_else(denied)?.ip());
    let nodes = lookup::live_nodes_at_address(db, address)
        .await
        .map_err(storage_error)?;
    let [node] = nodes.as_slice() else {
        return Err(denied());
    };
    lookup::node_api_target(db, *node)
        .await
        .map_err(storage_error)?
        .filter(|target| {
            target.role == NodeRole::Worker && target.managed_by == NodeManagedBy::Space
        })
        .map(|_| *node)
        .ok_or_else(denied)
}

fn id(value: &[u8]) -> Result<Uuid, Status> {
    Uuid::from_slice(value)
        .ok()
        .filter(|v| !v.is_nil())
        .ok_or_else(refused)
}

fn timestamp(value: OffsetDateTime) -> prost_types::Timestamp {
    std::time::SystemTime::from(value).into()
}

fn withdrawal_at(row: &grants::Pending) -> Option<OffsetDateTime> {
    let margin = row.specification.withdrawal_margin_ms;
    if !(grants::MIN_WITHDRAWAL_MS..300_000).contains(&margin) {
        return None;
    }
    row.expires_at
        .checked_sub(time::Duration::milliseconds(i64::from(margin)))
        .filter(|deadline| *deadline > row.recover_by)
}

fn status(row: &grants::Pending) -> ProcessDispatchStatus {
    let outcome = match row.outcome.as_deref() {
        Some("unknown") if row.started_at.is_none() => Outcome::Unknown,
        Some("exited") => Outcome::Exited,
        _ if row.started_at.is_some() => Outcome::Started,
        _ => Outcome::Unspecified,
    };
    let runtime = match row.runtime_proof.as_deref() {
        Some("drained") => Runtime::Drained,
        Some("stopped") => Runtime::Stopped,
        Some(_) => Runtime::Unspecified,
        None if row.admission_closed_at.is_some() => Runtime::Closed,
        None => Runtime::Open,
    };
    ProcessDispatchStatus {
        node_execution_id: row
            .node_execution_id
            .map(|v| v.as_bytes().to_vec())
            .unwrap_or_default(),
        sandbox_id: row.sandbox_id.to_string(),
        dispatch: Some(ProcessDispatch {
            process_id: row.session_id.clone(),
            operation_id: row.operation_id.as_bytes().to_vec(),
            dispatch_id: row
                .dispatch_id
                .map(|v| v.as_bytes().to_vec())
                .unwrap_or_default(),
            activation_id: row.activation_id.as_uuid().as_bytes().to_vec(),
            execution_generation: row.execution_generation.get(),
            policy_revision: row.revision,
            daemon_id: row.daemon_id.clone(),
            launch_digest: row.launch_digest.clone(),
            withdraw_by: withdrawal_at(row).map(timestamp),
        }),
        recover_by: Some(timestamp(row.recover_by)),
        revoked: row.revoked_at.is_some(),
        runtime: runtime as i32,
        settled: row.withdrawn_at.is_some(),
        outcome: outcome as i32,
    }
}

async fn lookup(db: &Db, node: NodeId, operation: &[u8]) -> Result<grants::Pending, Status> {
    grants::inspect(db, node, id(operation)?)
        .await
        .map_err(storage_error)?
        .ok_or_else(refused)
}

pub(crate) async fn claim(
    db: &Db,
    request: Request<ClaimProcessDispatchRequest>,
) -> Result<ClaimProcessDispatchResponse, Status> {
    let node = worker(db, &request).await?;
    let request = request.into_inner();
    let target = request.reference.ok_or_else(refused)?;
    let guest = request.guest.ok_or_else(refused)?;
    let row = lookup(db, node, &target.operation_id).await?;
    let dispatch_id = id(&target.dispatch_id)?;
    let executable = &row.specification.executable;
    let digest = guest
        .qualified_launches
        .get(executable)
        .ok_or_else(refused)?;
    if row.dispatch_id.is_some()
        || row.sandbox_id.to_string() != request.sandbox_id
        || target.process_id != row.session_id
        || request.activation_id != row.activation_id.as_uuid().as_bytes()
        || request.execution_generation != row.execution_generation.get()
        || guest.level() != pplx_space_sbx_mgr_client::operations::ConfinementLevel::Landlock
        || guest.service_generation != row.daemon_id
        || i64::try_from(guest.generation).ok() != Some(row.revision)
        || guest.qualified_launches.len() > 16
        || digest != &row.launch_digest
    {
        return Err(refused());
    }
    let spec = &row.specification;
    let withdraw = withdrawal_at(&row).ok_or_else(refused)?;
    if !spec.allow_vm_fence {
        return Err(refused());
    }
    let permit = grants::claim(
        db,
        &grants::Claim {
            session_id: &target.process_id,
            actor_id: row.actor_id,
            operation_id: row.operation_id,
            node_id: node,
            dispatch_id,
            node_execution_id: id(&request.node_execution_id)?,
            launch_digest: digest.as_slice().try_into().map_err(|_| refused())?,
        },
    )
    .await
    .map_err(storage_error)?
    .ok_or_else(refused)?;
    if permit.specification != row.specification
        || permit.expires_at != row.expires_at
        || permit.start_by >= row.recover_by
    {
        return Err(refused());
    }
    let mut claimed = status(&row);
    claimed.node_execution_id = permit.node_execution_id.as_bytes().to_vec();
    claimed.dispatch.as_mut().ok_or_else(refused)?.dispatch_id = target.dispatch_id;
    Ok(ClaimProcessDispatchResponse {
        status: Some(claimed),
        start_by: Some(timestamp(permit.start_by)),
        stop_by: Some(timestamp(permit.expires_at)),
        withdraw_at: Some(timestamp(withdraw + (permit.expires_at - withdraw) / 2)),
    })
}

pub(crate) async fn pending(
    db: &Db,
    request: Request<GetNodeSandboxDesiredStateRequest>,
) -> Result<GetNodeSandboxDesiredStateResponse, Status> {
    let node = worker(db, &request).await?;
    let request = request.into_inner();
    if !request.sandbox_ids.is_empty() || !request.node_id.is_empty() || request.role.is_some() {
        return Err(refused());
    }
    let request = request.dispatch_cursor.ok_or_else(refused)?;
    let cursor = match request.after_recover_by {
        Some(t) => Some((
            request.after_revoked,
            std::time::SystemTime::try_from(t)
                .map_err(|_| refused())?
                .into(),
            id(&request.after_operation_id)?,
        )),
        None if request.after_operation_id.is_empty() && !request.after_revoked => None,
        None => return Err(refused()),
    };
    let rows = grants::pending(db, node, cursor)
        .await
        .map_err(storage_error)?;
    Ok(GetNodeSandboxDesiredStateResponse {
        pending_dispatches: rows.iter().map(status).collect(),
        ..Default::default()
    })
}

pub(crate) async fn report(
    db: &Db,
    request: Request<ReportProcessDispatchRequest>,
) -> Result<ProcessDispatchStatus, Status> {
    use grants::Evidence as Fact;
    let node = worker(db, &request).await?;
    let request = request.into_inner();
    let fact = match request.evidence() {
        Evidence::Started => Fact::Started,
        Evidence::Exited => Fact::Exited,
        Evidence::Unknown => Fact::Unknown,
        Evidence::AdmissionClosed => Fact::AdmissionClosed,
        Evidence::TreeDrained => Fact::TreeDrained,
        Evidence::RuntimeStopped => Fact::RuntimeStopped,
        Evidence::ReceiptReclaimed => Fact::ReceiptReclaimed,
        Evidence::Unused if request.dispatch_id.is_empty() => Fact::Unused,
        _ => return Err(refused()),
    };
    let dispatch = if matches!(fact, Fact::Unused) {
        None
    } else {
        Some(id(&request.dispatch_id)?)
    };
    if !grants::report(db, node, id(&request.operation_id)?, dispatch, fact)
        .await
        .map_err(storage_error)?
    {
        return Err(refused());
    }
    Ok(status(&lookup(db, node, &request.operation_id).await?))
}
