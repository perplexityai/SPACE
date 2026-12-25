//! The volume point calls and the list of a sandbox's volumes. Each call is
//! sent once and waits no longer than the caller says. A caller that gets no
//! clear answer is told that the outcome is unknown; it never learns that from
//! a second send.

use std::future::Future;
use std::time::Duration;

use pplx_space_node_mgr_protocol::volume_point::{VolumeListFault, VolumePointRequestError};
use tonic::{Code, Request, Response, Status};

use crate::NodeManagerGrpcClient;
use crate::proto::{
    DropVolumePointsRequest, DropVolumePointsResponse, ListSandboxVolumesRequest,
    ListSandboxVolumesResponse, PointVolumeRequest, PointVolumeResponse, RestoreVolumePointRequest,
    RestoreVolumePointResponse, drop_volume_points_response::Outcome as DropOutcome,
    list_sandbox_volumes_response::Outcome as ListOutcome,
    point_volume_response::Outcome as PointOutcome,
    restore_volume_point_response::Outcome as RestoreOutcome,
};

/// The longest wait of one call; a longer one is cut to this. The deadline
/// header of a call cannot carry every duration.
pub const MAX_VOLUME_POINT_CALL_TIME: Duration = Duration::from_secs(60 * 60);

/// Why a call was not sent.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VolumePointCallError {
    #[error(transparent)]
    Request(#[from] VolumePointRequestError),
    #[error("no time is left for the call")]
    NoTimeLeft,
}

/// Why [`list_sandbox_volumes_once`] gives no answer.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VolumeListError {
    /// Nothing was sent.
    #[error(transparent)]
    NotSent(#[from] VolumePointCallError),
    /// The node answered, and its answer is not a list.
    #[error(transparent)]
    BrokenList(#[from] VolumeListFault),
}

fn call_time(time_left: Duration) -> Result<Duration, VolumePointCallError> {
    if time_left.is_zero() {
        return Err(VolumePointCallError::NoTimeLeft);
    }
    Ok(time_left.min(MAX_VOLUME_POINT_CALL_TIME))
}

// Sets the deadline of the call, sends it once and waits no longer than that.
// The deadline header alone bounds the wait only until the reply starts.
pub(crate) async fn send_once<Q, A, F>(
    message: Q,
    time: Duration,
    send: impl FnOnce(Request<Q>) -> F,
) -> Result<Response<A>, Status>
where
    F: Future<Output = Result<Response<A>, Status>>,
{
    let mut request = Request::new(message);
    request.set_timeout(time);
    tokio::time::timeout(time, send(request))
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded("no answer in time")))
}

/// Checks the request and sends it once. An error means that nothing was sent.
/// A node that does not know the call answers POINTS_UNSUPPORTED; a lost or
/// unreadable reply answers POINT_OUTCOME_UNKNOWN, after which a point may be
/// under the key.
pub async fn point_volume_once(
    client: &mut NodeManagerGrpcClient,
    request: PointVolumeRequest,
    time_left: Duration,
) -> Result<PointVolumeResponse, VolumePointCallError> {
    request.validate()?;
    let time = call_time(time_left)?;
    Ok(point_reply(
        send_once(request, time, |request| client.point_volume(request)).await,
    ))
}

/// As [`point_volume_once`]. After RESTORE_OUTCOME_UNKNOWN the disk may be
/// replaced and its number raised.
pub async fn restore_volume_point_once(
    client: &mut NodeManagerGrpcClient,
    request: RestoreVolumePointRequest,
    time_left: Duration,
) -> Result<RestoreVolumePointResponse, VolumePointCallError> {
    request.validate()?;
    let time = call_time(time_left)?;
    Ok(restore_reply(
        send_once(request, time, |request| {
            client.restore_volume_point(request)
        })
        .await,
    ))
}

/// As [`point_volume_once`]: a lost reply never means "dropped".
pub async fn drop_volume_points_once(
    client: &mut NodeManagerGrpcClient,
    request: DropVolumePointsRequest,
    time_left: Duration,
) -> Result<DropVolumePointsResponse, VolumePointCallError> {
    request.validate()?;
    let time = call_time(time_left)?;
    Ok(drop_reply(
        send_once(request, time, |request| client.drop_volume_points(request)).await,
    ))
}

/// As [`point_volume_once`]: a failed read is never an empty list. A LISTED
/// answer whose entries break the rules of the wire is refused as
/// [`VolumeListError::BrokenList`].
pub async fn list_sandbox_volumes_once(
    client: &mut NodeManagerGrpcClient,
    request: ListSandboxVolumesRequest,
    time_left: Duration,
) -> Result<ListSandboxVolumesResponse, VolumeListError> {
    request.validate().map_err(VolumePointCallError::from)?;
    let time = call_time(time_left)?;
    Ok(list_reply(
        send_once(request, time, |request| {
            client.list_sandbox_volumes(request)
        })
        .await,
    )?)
}

// The client library makes an UNIMPLEMENTED of its own for a reply whose
// compression it cannot read, and marks it with the encodings it accepts. That
// reply may follow work, so it is not the node's refusal.
fn is_refusal(status: &Status) -> bool {
    status.code() == Code::Unimplemented && !status.metadata().contains_key("grpc-accept-encoding")
}

// In the four reply rules a node that predates the call is a refusal. Every
// other error, and a reply with no outcome this build knows, may hide work that
// happened.
fn point_reply(result: Result<Response<PointVolumeResponse>, Status>) -> PointVolumeResponse {
    let outcome = match result {
        Ok(reply) => {
            let reply = reply.into_inner();
            match reply.outcome() {
                PointOutcome::Unspecified => PointOutcome::PointOutcomeUnknown,
                PointOutcome::PointTaken if reply.save_counter.is_none() => {
                    PointOutcome::PointOutcomeUnknown
                }
                _ => return reply,
            }
        }
        Err(status) if is_refusal(&status) => PointOutcome::PointsUnsupported,
        Err(_) => PointOutcome::PointOutcomeUnknown,
    };
    PointVolumeResponse {
        outcome: outcome.into(),
        save_counter: None,
        evidence: None,
    }
}

fn restore_reply(
    result: Result<Response<RestoreVolumePointResponse>, Status>,
) -> RestoreVolumePointResponse {
    let outcome = match result {
        Ok(reply) => {
            let reply = reply.into_inner();
            match reply.outcome() {
                RestoreOutcome::Unspecified => RestoreOutcome::RestoreOutcomeUnknown,
                RestoreOutcome::PointRestored if reply.save_counter.is_none() => {
                    RestoreOutcome::RestoreOutcomeUnknown
                }
                _ => return reply,
            }
        }
        Err(status) if is_refusal(&status) => RestoreOutcome::PointsUnsupported,
        Err(_) => RestoreOutcome::RestoreOutcomeUnknown,
    };
    RestoreVolumePointResponse {
        outcome: outcome.into(),
        save_counter: None,
        evidence: None,
    }
}

fn drop_reply(
    result: Result<Response<DropVolumePointsResponse>, Status>,
) -> DropVolumePointsResponse {
    let outcome = match result {
        Ok(reply) if reply.get_ref().outcome() != DropOutcome::Unspecified => {
            return reply.into_inner();
        }
        Err(status) if is_refusal(&status) => DropOutcome::PointsUnsupported,
        _ => DropOutcome::DropOutcomeUnknown,
    };
    DropVolumePointsResponse {
        outcome: outcome.into(),
    }
}

fn list_reply(
    result: Result<Response<ListSandboxVolumesResponse>, Status>,
) -> Result<ListSandboxVolumesResponse, VolumeListFault> {
    let outcome = match result {
        Ok(reply) => {
            let reply = reply.into_inner();
            match reply.outcome() {
                ListOutcome::Unspecified => ListOutcome::ListUnreadable,
                ListOutcome::Listed => return reply.check_list().map(|()| reply),
                // Entries that come with any other outcome are dropped.
                other => other,
            }
        }
        Err(status) if is_refusal(&status) => ListOutcome::ListUnsupported,
        Err(_) => ListOutcome::ListUnreadable,
    };
    Ok(ListSandboxVolumesResponse {
        outcome: outcome.into(),
        volumes: Vec::new(),
    })
}

#[cfg(test)]
mod tests;
