use pplx_space_host_layout::identities::user_names;
use pplx_space_subject_model::SubjectId;
use pplx_space_uds_peer_auth::{AuthorizedUdsPeer, UdsPeerPrincipal};
use pplx_space_volmgr_store::jobs::Job;
use tonic::Status;

use super::VolumeManagerService;
use super::transfers::parse_subject;

// Socket-group membership grants connectivity, not authority. Keep this list
// to workload identities so local operator and observer accounts fail closed.
pub(super) const ROOT_PEERS: &[UdsPeerPrincipal] = &[UdsPeerPrincipal::Root];
pub(super) const SANDBOX_MANAGER_PEERS: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Service(user_names::SPACE_SBXMGR),
];
pub(super) const TRANSFER_MANAGER_PEERS: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Service(user_names::SPACE_SBXMGR),
    UdsPeerPrincipal::Service(user_names::SPACE_TMPLMGR),
];

impl VolumeManagerService {
    pub(super) fn authorize_sandbox_subject(
        &self,
        peer: &AuthorizedUdsPeer,
        subject: &SubjectId,
        operation: &str,
    ) -> Result<(), Status> {
        if matches!(peer.principal(), UdsPeerPrincipal::Root)
            || matches!(
                (peer.principal(), subject),
                (
                    UdsPeerPrincipal::Service(user_names::SPACE_SBXMGR),
                    SubjectId::Sandbox(_)
                )
            )
        {
            return Ok(());
        }
        self.reject_subject(peer, subject, operation)
    }

    pub(super) fn authorize_transfer_subject(
        &self,
        peer: &AuthorizedUdsPeer,
        subject: &SubjectId,
        operation: &str,
    ) -> Result<(), Status> {
        if matches!(peer.principal(), UdsPeerPrincipal::Root)
            || matches!(
                (peer.principal(), subject),
                (
                    UdsPeerPrincipal::Service(user_names::SPACE_SBXMGR),
                    SubjectId::Sandbox(_)
                ) | (
                    UdsPeerPrincipal::Service(user_names::SPACE_TMPLMGR),
                    SubjectId::Template(_)
                )
            )
        {
            return Ok(());
        }
        self.reject_subject(peer, subject, operation)
    }

    pub(super) fn authorize_artifact_job(
        &self,
        peer: &AuthorizedUdsPeer,
        requested_subject: &SubjectId,
        job: &Job,
        operation: &str,
    ) -> Result<(), Status> {
        if artifact_job_matches_subject_class(job, requested_subject) {
            return self.authorize_job(peer, job, operation);
        }
        tracing::warn!(
            operation,
            job_id = %job.job_id,
            peer_principal = peer.principal().as_str(),
            requested_subject_kind = %requested_subject.kind(),
            "rejecting artifact job outside the authorized subject class"
        );
        Err(Status::permission_denied(
            "artifact job is not authorized for this local peer and subject class",
        ))
    }

    pub(super) fn authorize_job(
        &self,
        peer: &AuthorizedUdsPeer,
        job: &Job,
        operation: &str,
    ) -> Result<(), Status> {
        if matches!(peer.principal(), UdsPeerPrincipal::Root) {
            return Ok(());
        }
        let Some(subject_id) = job.subject_id.as_deref() else {
            tracing::warn!(
                operation,
                job_id = %job.job_id,
                peer_principal = peer.principal().as_str(),
                "rejecting access to transfer job without an authorization subject"
            );
            return Err(Status::permission_denied(
                "transfer job is not authorized for this local peer",
            ));
        };
        let subject = parse_subject(subject_id).map_err(|error| {
            tracing::warn!(
                operation,
                job_id = %job.job_id,
                peer_principal = peer.principal().as_str(),
                %error,
                "rejecting access to transfer job with an invalid authorization subject"
            );
            Status::permission_denied("transfer job is not authorized for this local peer")
        })?;
        self.authorize_transfer_subject(peer, &subject, operation)
    }

    fn reject_subject(
        &self,
        peer: &AuthorizedUdsPeer,
        subject: &SubjectId,
        operation: &str,
    ) -> Result<(), Status> {
        tracing::warn!(
            operation,
            peer_uid = peer.identity().uid(),
            peer_gid = peer.identity().gid(),
            peer_pid = ?peer.identity().pid(),
            peer_principal = peer.principal().as_str(),
            subject_kind = %subject.kind(),
            "rejecting local RPC for unauthorized subject kind"
        );
        Err(Status::permission_denied(format!(
            "local peer {} is not authorized for {operation} on {} subjects",
            peer.principal().as_str(),
            subject.kind()
        )))
    }
}

pub(super) fn artifact_job_matches_subject_class(job: &Job, requested_subject: &SubjectId) -> bool {
    job.subject_id
        .as_deref()
        .and_then(|subject_id| parse_subject(subject_id).ok())
        .is_some_and(|persisted_subject| persisted_subject.kind() == requested_subject.kind())
}
