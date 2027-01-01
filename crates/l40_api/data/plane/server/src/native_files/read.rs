//! `files:stat`, `files:list`, `files:walk` and `files:read`, in the steps and order of the
//! API's handlers for them.

use axum::{
    Json,
    body::Body,
    extract::State,
    http::{Request, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures_util::StreamExt as _;
use pplx_space_native_files::{
    FileOperation, WalkAnswer, admit_list_entry, list_depth, list_request, parse_guest_path,
    parse_guest_user, public_file_info, read_request, start_read, stat_entry, stat_request,
    validate_read_length, walk_request, walk_unsupported,
};
use pplx_space_node_api_client::NodeApiOperationBudget;
use pplx_space_public_api::{
    FileListRequest, FileListResponse, FileReadRequest, FileStatRequest, FileStatResponse,
    FileWalkRequest,
};

use super::call::{CallFailure, Reconnect, SandboxCall, WorkerCallError};
use super::{FileRequest, Refusal, json_body, rejected};
use crate::DataPlaneState;

pub(super) async fn stat_file(
    State(state): State<DataPlaneState>,
    request: Request<Body>,
) -> Response {
    stat(&state, request)
        .await
        .unwrap_or_else(IntoResponse::into_response)
}

pub(super) async fn list_files(
    State(state): State<DataPlaneState>,
    request: Request<Body>,
) -> Response {
    list(&state, request)
        .await
        .unwrap_or_else(IntoResponse::into_response)
}

pub(super) async fn walk_files(
    State(state): State<DataPlaneState>,
    request: Request<Body>,
) -> Response {
    walk(&state, request)
        .await
        .unwrap_or_else(IntoResponse::into_response)
}

pub(super) async fn read_file(
    State(state): State<DataPlaneState>,
    request: Request<Body>,
) -> Response {
    read(&state, request)
        .await
        .unwrap_or_else(IntoResponse::into_response)
}

async fn stat(state: &DataPlaneState, request: Request<Body>) -> Result<Response, Refusal> {
    const OPERATION: FileOperation = FileOperation::Stat;
    let (request, body) = FileRequest::receive(state, OPERATION, request).await?;
    let checks = async {
        let body: FileStatRequest = json_body(&request, body).await?;
        let user = parse_guest_user(body.user).map_err(rejected)?;
        let path = parse_guest_path(body.path).map_err(rejected)?;
        Ok((user, path, body.resolve))
    };
    let (user, path, resolve) = request.checked(checks.await).await?;
    let call = SandboxCall::prepare(state, &request, None).await?;
    let message = stat_request(call.grant().sandbox_id, path, user.as_ref(), resolve);
    let response = call
        .call(
            "spaced_stat",
            Reconnect::ReadOnly,
            Some(NodeApiOperationBudget::FilesystemMetadata),
            message,
            |mut client, request| async move { client.spaced_stat(request).await },
        )
        .await
        .map_err(|failure| failure.into_refusal(OPERATION))?;
    let entry = stat_entry(response, resolve).map_err(rejected)?;
    Ok(Json(FileStatResponse {
        entry,
        resolved: resolve,
    })
    .into_response())
}

async fn list(state: &DataPlaneState, request: Request<Body>) -> Result<Response, Refusal> {
    const OPERATION: FileOperation = FileOperation::List;
    let (request, body) = FileRequest::receive(state, OPERATION, request).await?;
    let checks = async {
        let body: FileListRequest = json_body(&request, body).await?;
        let depth = list_depth(body.depth).map_err(rejected)?;
        let user = parse_guest_user(body.user).map_err(rejected)?;
        let path = parse_guest_path(body.path).map_err(rejected)?;
        Ok((depth, user, path))
    };
    let (depth, user, path) = request.checked(checks.await).await?;
    let call = SandboxCall::prepare(state, &request, None).await?;
    let message = list_request(call.grant().sandbox_id, path, Some(depth), user.as_ref());
    pplx_space_native_files::metadata_response(
        NodeApiOperationBudget::FilesystemMetadata.timeout(),
        async {
            let mut stream = call
                .call(
                    "spaced_list",
                    Reconnect::BeforeStream,
                    None,
                    message,
                    |mut client, request| async move { client.spaced_list(request).await },
                )
                .await
                .map_err(|failure| failure.into_refusal(OPERATION))?;
            let mut entries = Vec::new();
            while let Some(entry) = stream.next().await {
                admit_list_entry(entries.len()).map_err(rejected)?;
                let entry = entry.map_err(|status| {
                    CallFailure::Worker(WorkerCallError::Status(status)).into_refusal(OPERATION)
                })?;
                entries.push(public_file_info(entry));
            }
            Ok(Json(FileListResponse { entries }).into_response())
        },
    )
    .await
}

async fn walk(state: &DataPlaneState, request: Request<Body>) -> Result<Response, Refusal> {
    const OPERATION: FileOperation = FileOperation::Walk;
    let (request, body) = FileRequest::receive(state, OPERATION, request).await?;
    let checks = async {
        let mut body: FileWalkRequest = json_body(&request, body).await?;
        let user = parse_guest_user(body.user.take()).map_err(rejected)?;
        body.path = parse_guest_path(body.path).map_err(rejected)?;
        Ok((body, user))
    };
    let (body, user) = request.checked(checks.await).await?;
    let call = SandboxCall::prepare(state, &request, None).await?;
    let message = walk_request(call.grant().sandbox_id, body, user.as_ref());
    pplx_space_native_files::metadata_response(
        NodeApiOperationBudget::FilesystemMetadata.timeout(),
        async {
            let opened = call
                .call(
                    "spaced_walk",
                    Reconnect::BeforeStream,
                    None,
                    message,
                    |mut client, request| async move { client.spaced_walk(request).await },
                )
                .await;
            let mut stream = match opened {
                Ok(stream) => stream,
                // A node or sandbox runtime that predates the walk has no such method.
                Err(CallFailure::Worker(WorkerCallError::Status(status)))
                    if status.code() == tonic::Code::Unimplemented =>
                {
                    return Err(rejected(walk_unsupported()));
                }
                Err(failure) => return Err(failure.into_refusal(OPERATION)),
            };
            let mut answer = WalkAnswer::default();
            while let Some(event) = stream.next().await {
                let event = event.map_err(|status| {
                    CallFailure::Worker(WorkerCallError::Status(status)).into_refusal(OPERATION)
                })?;
                answer.take(event).map_err(rejected)?;
            }
            Ok(Json(answer.finish().map_err(rejected)?).into_response())
        },
    )
    .await
}

async fn read(state: &DataPlaneState, request: Request<Body>) -> Result<Response, Refusal> {
    const OPERATION: FileOperation = FileOperation::Read;
    let (request, body) = FileRequest::receive(state, OPERATION, request).await?;
    let checks = async {
        let body: FileReadRequest = json_body(&request, body).await?;
        validate_read_length(body.length).map_err(rejected)?;
        let user = parse_guest_user(body.user).map_err(rejected)?;
        let path = parse_guest_path(body.path).map_err(rejected)?;
        Ok((body.offset, body.length, user, path))
    };
    let (offset, length, user, path) = request.checked(checks.await).await?;
    let call = SandboxCall::prepare(state, &request, None).await?;
    let message = read_request(call.grant().sandbox_id, path, offset, length, user.as_ref());
    let stream = call
        .call(
            "spaced_read",
            Reconnect::BeforeStream,
            Some(NodeApiOperationBudget::FilesystemTransferOpen),
            message,
            |mut client, request| async move { client.spaced_read(request).await },
        )
        .await
        .map_err(|failure| failure.into_refusal(OPERATION))?;
    let stream = start_read(
        stream,
        NodeApiOperationBudget::FilesystemTransferOpen.timeout(),
    )
    .await
    .map_err(|status| {
        CallFailure::Worker(WorkerCallError::Status(status)).into_refusal(OPERATION)
    })?;
    let stream = stream.map(|chunk| {
        chunk.map(|chunk| chunk.data).map_err(|status| {
            // The 200 and part of the body are already sent, so only the
            // aborted response tells the client. Record it on this side too.
            tracing::warn!(
                code = ?status.code(),
                grpc_message = status.message(),
                "native file read failed mid-stream"
            );
            std::io::Error::other(status.message().to_owned())
        })
    });
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/octet-stream")],
        Body::from_stream(stream),
    )
        .into_response())
}
