use std::time::Duration;

use pplx_space_sandbox_grpc::record_sandbox_id;
use pplx_space_snapshot_model::TransferScopeId;
use pplx_space_uds_peer_auth::UdsPeerPrincipal;
use pplx_space_volmgr_client::proto::cancel_transfer_request::Selector as CancelTransferSelector;
use pplx_space_volmgr_client::proto::volume_manager_server::VolumeManager;
use pplx_space_volmgr_client::proto::{
    AttachVolumeRequest, AttachVolumeResponse, CancelTransferRequest, CancelTransferResponse,
    DetachVolumeRequest, DetachVolumeResponse, GetTransferJobRequest, GetTransferJobResponse,
    ListTransferJobsRequest, ListTransferJobsResponse, ListVolumesRequest, ListVolumesResponse,
    PullFileRequest, PullFileResponse, PullFilesAsyncRequest, PullFilesAsyncResponse,
    PushFileRequest, PushFileResponse, PushFilesAsyncRequest, PushFilesAsyncResponse,
    SubmitTransferResponse, TransferJobStatus, VolumeReadDirRequest, VolumeReadDirResponse,
    VolumeReadRequest, VolumeReadResponse, VolumeStatRequest, VolumeStatResponse,
};
use pplx_space_volmgr_store::{
    AttachmentSandboxKey, delete_attachment, list_attachments, transfer_scope_job_ids,
    upsert_attachment,
};
use tonic::{Request, Response, Status};

use super::auth::{ROOT_PEERS, SANDBOX_MANAGER_PEERS, TRANSFER_MANAGER_PEERS};
use super::transfers::{
    attachment_to_proto, db_err, effective_pull_snapshot_artifact, job_bytes_to_u64, job_to_proto,
    parse_job_id, parse_request_subject, parse_uri, proto_to_attachment, pull_job_failure_status,
    submit_pull, submit_push, wait_for_transfer_job,
};
use super::{PULL_ARTIFACT_KIND, PULL_KIND, VolumeManagerService};

#[tonic::async_trait]
impl VolumeManager for VolumeManagerService {
    async fn attach_volume(
        &self,
        request: Request<AttachVolumeRequest>,
    ) -> Result<Response<AttachVolumeResponse>, Status> {
        self.peer_authorizer
            .authorize_request(&request, "attach_volume", SANDBOX_MANAGER_PEERS)?;
        let _admission = self.transfer_admission.enter()?;
        let req = request.into_inner();
        let spec = req
            .volume
            .ok_or_else(|| Status::invalid_argument("volume spec required"))?;
        // Volumes cannot use a customer key yet. Dropping the key would store
        // the data without it, so refuse before anything is recorded.
        if self.byok_volume_encryption
            || spec
                .byok_key_id
                .as_deref()
                .is_some_and(|key| !key.is_empty())
        {
            return Err(Status::unimplemented(
                "volumes cannot be encrypted with a customer-managed key yet",
            ));
        }
        let attachment = proto_to_attachment(spec);
        record_sandbox_id(&tracing::Span::current(), &req.sandbox_id);
        let sandbox_id = req
            .sandbox_id
            .parse::<AttachmentSandboxKey>()
            .map_err(|error| Status::invalid_argument(format!("invalid sandbox_id: {error}")))?;
        let conn = self.lock_db()?;
        upsert_attachment(&conn, &sandbox_id, &attachment).map_err(db_err)?;
        tracing::info!(
            sandbox_id = %req.sandbox_id,
            volume_name = %attachment.name,
            bucket = %attachment.s3_bucket,
            "volume attached"
        );
        Ok(Response::new(AttachVolumeResponse {}))
    }

    async fn detach_volume(
        &self,
        request: Request<DetachVolumeRequest>,
    ) -> Result<Response<DetachVolumeResponse>, Status> {
        self.peer_authorizer
            .authorize_request(&request, "detach_volume", SANDBOX_MANAGER_PEERS)?;
        let _admission = self.transfer_admission.enter()?;
        let req = request.into_inner();
        record_sandbox_id(&tracing::Span::current(), &req.sandbox_id);
        let sandbox_id = req
            .sandbox_id
            .parse::<AttachmentSandboxKey>()
            .map_err(|error| Status::invalid_argument(format!("invalid sandbox_id: {error}")))?;
        let conn = self.lock_db()?;
        delete_attachment(&conn, &sandbox_id, &req.volume_name).map_err(db_err)?;
        tracing::info!(
            sandbox_id = %req.sandbox_id,
            volume_name = %req.volume_name,
            "volume detached"
        );
        Ok(Response::new(DetachVolumeResponse {}))
    }

    async fn list_volumes(
        &self,
        request: Request<ListVolumesRequest>,
    ) -> Result<Response<ListVolumesResponse>, Status> {
        self.peer_authorizer
            .authorize_request(&request, "list_volumes", SANDBOX_MANAGER_PEERS)?;
        let req = request.into_inner();
        record_sandbox_id(&tracing::Span::current(), &req.sandbox_id);
        let sandbox_id = req
            .sandbox_id
            .parse::<AttachmentSandboxKey>()
            .map_err(|error| Status::invalid_argument(format!("invalid sandbox_id: {error}")))?;
        let conn = self.lock_db()?;
        let attachments = list_attachments(&conn, &sandbox_id).map_err(db_err)?;
        Ok(Response::new(ListVolumesResponse {
            volumes: attachments.into_iter().map(attachment_to_proto).collect(),
        }))
    }

    async fn volume_read_dir(
        &self,
        request: Request<VolumeReadDirRequest>,
    ) -> Result<Response<VolumeReadDirResponse>, Status> {
        self.peer_authorizer
            .authorize_request(&request, "volume_read_dir", ROOT_PEERS)?;
        Err(Status::unimplemented(
            "VolumeReadDir is not yet implemented",
        ))
    }

    async fn volume_stat(
        &self,
        request: Request<VolumeStatRequest>,
    ) -> Result<Response<VolumeStatResponse>, Status> {
        self.peer_authorizer
            .authorize_request(&request, "volume_stat", ROOT_PEERS)?;
        Err(Status::unimplemented("VolumeStat is not yet implemented"))
    }

    type VolumeReadStream = tokio_stream::Once<Result<VolumeReadResponse, Status>>;

    async fn volume_read(
        &self,
        request: Request<VolumeReadRequest>,
    ) -> Result<Response<Self::VolumeReadStream>, Status> {
        self.peer_authorizer
            .authorize_request(&request, "volume_read", ROOT_PEERS)?;
        Err(Status::unimplemented("VolumeRead is not yet implemented"))
    }

    async fn push_file(
        &self,
        request: Request<PushFileRequest>,
    ) -> Result<Response<PushFileResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "push_file",
            TRANSFER_MANAGER_PEERS,
        )?;
        let admission = self.transfer_admission.enter()?;
        let req = request.into_inner();
        let subject = parse_request_subject(&req.subject_id)?;
        self.authorize_sandbox_subject(&peer, &subject, "push_file")?;
        parse_uri(&req.s3_uri)?;
        let job = self
            .transfer_admission
            .until_waits_end(self.worker.submit_and_wait(
                async {
                    let job_id = submit_push(&self.worker, &self.staging, &req).await;
                    drop(admission);
                    job_id
                },
                self.worker.worst_case_runtime(),
            ))
            .await?;
        if job.status == "completed" {
            Ok(Response::new(PushFileResponse {
                bytes_uploaded: job_bytes_to_u64(job.bytes_processed)?,
            }))
        } else {
            Err(Status::internal(format!(
                "push failed: {}",
                job.error.as_deref().unwrap_or("unknown error")
            )))
        }
    }

    async fn pull_file(
        &self,
        request: Request<PullFileRequest>,
    ) -> Result<Response<PullFileResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "pull_file",
            TRANSFER_MANAGER_PEERS,
        )?;
        let admission = self.transfer_admission.enter()?;
        let req = request.into_inner();
        let subject = parse_request_subject(&req.subject_id)?;
        self.authorize_transfer_subject(&peer, &subject, "pull_file")?;
        parse_uri(&req.s3_uri)?;
        let artifact = effective_pull_snapshot_artifact(&req)?;
        let assignment = self.materialization_assignment(&subject, [artifact]);
        let job = self
            .transfer_admission
            .until_waits_end(self.worker.submit_and_wait(
                async {
                    let job_id = submit_pull(&self.worker, &req, assignment);
                    drop(admission);
                    job_id
                },
                self.worker.worst_case_runtime(),
            ))
            .await?;
        if job.status == "completed" {
            Ok(Response::new(PullFileResponse {
                bytes_downloaded: job_bytes_to_u64(job.bytes_processed)?,
            }))
        } else {
            Err(pull_job_failure_status(&job))
        }
    }

    async fn submit_push_file(
        &self,
        request: Request<PushFileRequest>,
    ) -> Result<Response<SubmitTransferResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "submit_push_file",
            TRANSFER_MANAGER_PEERS,
        )?;
        let _admission = self.transfer_admission.enter_queued()?;
        let req = request.into_inner();
        let subject = parse_request_subject(&req.subject_id)?;
        self.authorize_sandbox_subject(&peer, &subject, "submit_push_file")?;
        parse_uri(&req.s3_uri)?;
        let job_id = submit_push(&self.worker, &self.staging, &req).await?;
        Ok(Response::new(SubmitTransferResponse {
            job_id: job_id.to_string(),
        }))
    }

    async fn get_push_capabilities(
        &self,
        request: Request<crate::proto::GetPushCapabilitiesRequest>,
    ) -> Result<Response<crate::proto::GetPushCapabilitiesResponse>, Status> {
        self.peer_authorizer.authorize_request(
            &request,
            "get_push_capabilities",
            TRANSFER_MANAGER_PEERS,
        )?;
        // Negotiate through the actual service identity before the producer
        // omits its file. Old servers and deployments without socket/peer
        // permission must keep materializing sends during rolling upgrades.
        let ready = if self.btrfs_push_enabled {
            let mut node_manager = self
                .node_manager
                .clone()
                .unwrap_or_else(pplx_space_node_mgr_client::lazy);
            let probe = async move {
                node_manager
                    .get_btrfs_send_capabilities(
                        pplx_space_node_mgr_client::proto::GetBtrfsSendCapabilitiesRequest {},
                    )
                    .await
                    .map(|response| response.into_inner().supported)
            };
            matches!(
                tokio::time::timeout(Duration::from_secs(1), probe).await,
                Ok(Ok(true))
            )
        } else {
            false
        };
        Ok(Response::new(crate::proto::GetPushCapabilitiesResponse {
            btrfs_send: ready,
        }))
    }

    async fn submit_push_btrfs_send(
        &self,
        request: Request<crate::proto::PushBtrfsSendRequest>,
    ) -> Result<Response<SubmitTransferResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "submit_push_btrfs_send",
            TRANSFER_MANAGER_PEERS,
        )?;
        let _admission = self.transfer_admission.enter_queued()?;
        let req = request.into_inner();
        let subject = parse_request_subject(&format!("sandbox:{}", req.sandbox_id))?;
        self.authorize_sandbox_subject(&peer, &subject, "submit_push_btrfs_send")?;
        parse_uri(&req.s3_uri)?;
        // Existing sources must remain recoverable after disabling new capture.
        self.submit_btrfs_push(req).await.map(Response::new)
    }

    async fn pull_btrfs_receive(
        &self,
        request: Request<crate::proto::PullBtrfsReceiveRequest>,
    ) -> Result<Response<crate::proto::PullBtrfsReceiveResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "pull_btrfs_receive",
            SANDBOX_MANAGER_PEERS,
        )?;
        let admission = self.transfer_admission.enter()?;
        let req = request.into_inner();
        let target_subject = parse_request_subject(&format!("sandbox:{}", req.sandbox_id))?;
        self.authorize_sandbox_subject(&peer, &target_subject, "pull_btrfs_receive")?;
        let subject = parse_request_subject(&req.subject_id)?;
        self.authorize_transfer_subject(&peer, &subject, "pull_btrfs_receive")?;
        let uri = parse_uri(&req.s3_uri)?;
        self.execute_pull_btrfs_receive(&subject, &uri, req, admission)
            .await
            .map(Response::new)
    }

    async fn submit_pull_file(
        &self,
        request: Request<PullFileRequest>,
    ) -> Result<Response<SubmitTransferResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "submit_pull_file",
            TRANSFER_MANAGER_PEERS,
        )?;
        let _admission = self.transfer_admission.enter_queued()?;
        let req = request.into_inner();
        let subject = parse_request_subject(&req.subject_id)?;
        self.authorize_transfer_subject(&peer, &subject, "submit_pull_file")?;
        parse_uri(&req.s3_uri)?;
        let artifact = effective_pull_snapshot_artifact(&req)?;
        let assignment = self.materialization_assignment(&subject, [artifact]);
        let job_id = submit_pull(&self.worker, &req, assignment)?;
        Ok(Response::new(SubmitTransferResponse {
            job_id: job_id.to_string(),
        }))
    }

    async fn submit_copy_object(
        &self,
        request: Request<crate::proto::CopyObjectRequest>,
    ) -> Result<Response<SubmitTransferResponse>, Status> {
        self.submit_object_copy(request, "submit_copy_object", crate::executor::copy::KIND)
    }

    async fn promote_push(
        &self,
        request: Request<GetTransferJobRequest>,
    ) -> Result<Response<GetTransferJobResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "promote_push",
            SANDBOX_MANAGER_PEERS,
        )?;
        let id = parse_job_id(&request.into_inner().job_id)?;
        let _admission = self.transfer_admission.enter()?;
        let job = self
            .worker
            .get_job(&id)?
            .ok_or_else(|| Status::not_found("transfer job not found"))?;
        self.authorize_job(&peer, &job, "promote_push")?;
        if !matches!(
            job.kind.as_str(),
            super::PUSH_KIND | crate::btrfs_push::KIND
        ) {
            return Err(Status::failed_precondition("expected a snapshot push"));
        }
        self.worker.promote_pending_job(
            &job.kind,
            &id,
            pplx_space_volmgr_store::jobs::JobPriority::new(
                pplx_space_volmgr_client::FOREGROUND_PUSH_PRIORITY,
            ),
        )?;
        Ok(Response::new(GetTransferJobResponse {
            job: Some(job_to_proto(job)?),
        }))
    }

    async fn get_transfer_job(
        &self,
        request: Request<GetTransferJobRequest>,
    ) -> Result<Response<GetTransferJobResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "get_transfer_job",
            TRANSFER_MANAGER_PEERS,
        )?;
        let req = request.into_inner();
        let job = self
            .worker
            .get_job(&parse_job_id(&req.job_id)?)?
            .ok_or_else(|| Status::not_found(format!("transfer job not found: {}", req.job_id)))?;
        self.authorize_job(&peer, &job, "get_transfer_job")?;
        Ok(Response::new(GetTransferJobResponse {
            job: Some(job_to_proto(job)?),
        }))
    }

    async fn wait_transfer_job(
        &self,
        request: Request<GetTransferJobRequest>,
    ) -> Result<Response<GetTransferJobResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "wait_transfer_job",
            TRANSFER_MANAGER_PEERS,
        )?;
        let request = request.into_inner();
        let job_id = parse_job_id(&request.job_id)?;
        let job = self.worker.get_job(&job_id)?.ok_or_else(|| {
            Status::not_found(format!("transfer job not found: {}", request.job_id))
        })?;
        self.authorize_job(&peer, &job, "wait_transfer_job")?;
        Ok(Response::new(
            self.transfer_admission
                .until_waits_end(wait_for_transfer_job(&self.worker, &job_id))
                .await?,
        ))
    }

    async fn list_transfer_jobs(
        &self,
        request: Request<ListTransferJobsRequest>,
    ) -> Result<Response<ListTransferJobsResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "list_transfer_jobs",
            TRANSFER_MANAGER_PEERS,
        )?;
        let req = request.into_inner();
        match req.subject_id.as_deref() {
            Some(subject_id) => {
                let subject = parse_request_subject(subject_id)?;
                self.authorize_transfer_subject(&peer, &subject, "list_transfer_jobs")?;
            }
            None if !matches!(peer.principal(), UdsPeerPrincipal::Root) => {
                return Err(Status::permission_denied(
                    "subject_id filter is required for this local peer",
                ));
            }
            None => {}
        }
        let status_str = req
            .status_filter
            .and_then(|v| TransferJobStatus::try_from(v).ok())
            .and_then(|s| match s {
                TransferJobStatus::Pending => Some("pending"),
                TransferJobStatus::Running => Some("running"),
                TransferJobStatus::Completed => Some("completed"),
                TransferJobStatus::Failed => Some("failed"),
                TransferJobStatus::Cancelling => Some("cancelling"),
                TransferJobStatus::Cancelled => Some("cancelled"),
                TransferJobStatus::Unspecified => None,
            });
        let jobs = self
            .worker
            .list_jobs(req.subject_id.as_deref(), status_str, req.limit)?;
        Ok(Response::new(ListTransferJobsResponse {
            jobs: jobs
                .into_iter()
                .map(job_to_proto)
                .collect::<Result<Vec<_>, Status>>()?,
        }))
    }

    async fn cancel_transfer(
        &self,
        request: Request<CancelTransferRequest>,
    ) -> Result<Response<CancelTransferResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "cancel_transfer",
            TRANSFER_MANAGER_PEERS,
        )?;
        let _admission = self.transfer_admission.enter()?;
        let request = request.into_inner();
        let (job_ids, cancel_scope) = match request.selector {
            Some(CancelTransferSelector::JobId(job_id)) => {
                let job_id = parse_job_id(&job_id)?;
                let job = self.worker.get_job(&job_id)?.ok_or_else(|| {
                    Status::not_found(format!("transfer job not found: {job_id}"))
                })?;
                self.authorize_job(&peer, &job, "cancel_transfer")?;
                if !matches!(job.kind.as_str(), PULL_KIND | PULL_ARTIFACT_KIND) {
                    return Err(Status::failed_precondition(format!(
                        "transfer job {job_id} is not a pull"
                    )));
                }
                (vec![job_id], None)
            }
            Some(CancelTransferSelector::TransferScopeId(scope)) => {
                let scope: TransferScopeId = scope.parse().map_err(|error| {
                    Status::invalid_argument(format!("transfer_scope_id: {error}"))
                })?;
                let conn = self.lock_db()?;
                let job_ids = transfer_scope_job_ids(&conn, scope).map_err(|error| {
                    Status::internal(format!("query transfer scope jobs: {error}"))
                })?;
                (job_ids, Some(scope))
            }
            None => {
                return Err(Status::invalid_argument(
                    "cancel transfer selector is required",
                ));
            }
        };

        // Validate the complete scope before cancelling any member so a
        // mixed or legacy scope cannot be partially mutated.
        for job_id in &job_ids {
            let job = self
                .worker
                .get_job(job_id)?
                .ok_or_else(|| Status::not_found(format!("transfer job not found: {job_id}")))?;
            self.authorize_job(&peer, &job, "cancel_transfer")?;
        }
        let stream_wait = if let Some(scope) = cancel_scope {
            let allow_retire_when_empty = SANDBOX_MANAGER_PEERS.contains(&peer.principal());
            Some(self.stream_receive_scopes.begin_cancel_scope(
                scope,
                allow_retire_when_empty,
                |subject| self.authorize_transfer_subject(&peer, subject, "cancel_transfer"),
            )?)
        } else {
            None
        };

        // Request every cancellation concurrently so a large restore scope
        // does not keep later transfers writing while the first one drains.
        let durable_cancel =
            futures_util::future::join_all(job_ids.into_iter().map(|job_id| async move {
                self.worker
                    .cancel_job_and_wait(&job_id, self.worker.worst_case_runtime())
                    .await
            }));
        let stream_cancel = async move {
            match stream_wait {
                Some(wait) => {
                    crate::btrfs_receive::StreamReceiveScopeRegistry::wait_for_cancelled_scope(wait)
                        .await
                }
                None => Ok(()),
            }
        };
        let (cancelled_results, stream_cancel_result) = tokio::join!(durable_cancel, stream_cancel);
        stream_cancel_result?;
        let cancelled = cancelled_results
            .into_iter()
            .collect::<Result<Vec<_>, Status>>()?;
        Ok(Response::new(CancelTransferResponse {
            jobs: cancelled
                .into_iter()
                .map(job_to_proto)
                .collect::<Result<Vec<_>, _>>()?,
        }))
    }

    async fn push_files_async(
        &self,
        request: Request<PushFilesAsyncRequest>,
    ) -> Result<Response<PushFilesAsyncResponse>, Status> {
        self.handle_push_files_async(request).await
    }

    async fn pull_files_async(
        &self,
        request: Request<PullFilesAsyncRequest>,
    ) -> Result<Response<PullFilesAsyncResponse>, Status> {
        self.handle_pull_files_async(request).await
    }
}
