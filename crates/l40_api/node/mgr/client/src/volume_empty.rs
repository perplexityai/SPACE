//! The emptying of one volume of a stopped sandbox. The call is sent once and
//! waits no longer than the caller says, nor than its own limit. A caller that
//! gets no clear answer is told that the outcome is unknown.

use std::time::Duration;

use pplx_space_node_mgr_protocol::volume_empty::VolumeEmptyRequestError;
use tonic::{Response, Status};

use crate::NodeManagerGrpcClient;
use crate::proto::{
    EmptySandboxVolumeRequest, EmptySandboxVolumeResponse, empty_sandbox_volume_response::Outcome,
};
use crate::volume_point::{MAX_VOLUME_POINT_CALL_TIME, send_once};
use crate::volume_seal::no_such_call;

/// Why a call was not sent.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VolumeEmptyCallError {
    #[error(transparent)]
    Request(#[from] VolumeEmptyRequestError),
    #[error("no time is left for the call")]
    NoTimeLeft,
}

/// Checks the request and sends it once, waiting at most
/// [`MAX_VOLUME_POINT_CALL_TIME`]. An error means that nothing was sent. A node
/// that does not know the call answers EMPTY_UNSUPPORTED; a lost or unreadable
/// reply answers EMPTY_OUTCOME_UNKNOWN, after which the counter may be stored
/// and parts of the volume may be gone.
pub async fn empty_sandbox_volume_once(
    client: &mut NodeManagerGrpcClient,
    request: EmptySandboxVolumeRequest,
    time_left: Duration,
) -> Result<EmptySandboxVolumeResponse, VolumeEmptyCallError> {
    request.validate()?;
    if time_left.is_zero() {
        return Err(VolumeEmptyCallError::NoTimeLeft);
    }
    let time = time_left.min(MAX_VOLUME_POINT_CALL_TIME);
    Ok(empty_reply(
        send_once(request, time, |request| {
            client.empty_sandbox_volume(request)
        })
        .await,
    ))
}

fn empty_reply(
    result: Result<Response<EmptySandboxVolumeResponse>, Status>,
) -> EmptySandboxVolumeResponse {
    let outcome = match result {
        Ok(reply) => {
            let mut reply = reply.into_inner();
            match reply.outcome() {
                // Also a number that this build does not know.
                Outcome::Unspecified => Outcome::EmptyOutcomeUnknown,
                outcome => {
                    reply.nothing_changed &= outcome == Outcome::EmptyFailed;
                    return reply;
                }
            }
        }
        Err(status) if no_such_call(&status) => Outcome::EmptyUnsupported,
        Err(_) => Outcome::EmptyOutcomeUnknown,
    };
    EmptySandboxVolumeResponse {
        outcome: outcome.into(),
        nothing_changed: false,
    }
}

#[cfg(test)]
mod tests;
