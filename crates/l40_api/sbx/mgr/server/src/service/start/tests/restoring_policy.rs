//! A Start that restores a sandbox this node has no row for, and names an
//! expected policy reference, while the sandbox's network policy arrives.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1, network_policy_hash,
};
use pplx_space_sandbox_model::SandboxId;
use tonic::Status;

use super::guarded_policy::{policy, seed_template_default_of};
use crate::proto::{SetNetworkPolicyRequest, StartRequest, StartResponse};
use crate::service::SandboxManagerService;
use crate::service::activation_support::{internal_request, space_api_route_identity_to_wire};
use crate::service::create::tests::{
    SuspendedLocalSnapshot, restore_node_manager, restored_vm_launches, suspended_local_snapshot,
};
use crate::service::create_support::SUSPEND_CHECKPOINT;
use crate::service::policy_refresh::test_support::Recorder;
use crate::service::recovery_cross_node::tests::{
    disk_artifact_meta, restore_route, write_received,
};
use crate::snapshot_restore::tests::{Downloading, SCOPED_RECEIVE, ScopedReceive};
use crate::state::SandboxState;

const GENERATION: u64 = 7;

/// A full suspend snapshot of a sandbox this node has no row for.
struct Remote {
    dir: tempfile::TempDir,
    service: Arc<SandboxManagerService>,
    _node: crate::node_manager_transport::fake::ServedNodeManager,
    id: String,
    request: StartRequest,
    policy: NetworkPolicyV1,
    reference: String,
    /// The reference of the template default a new row inherits.
    default_reference: String,
    downloads: Arc<AtomicUsize>,
    refresh: Recorder,
}

impl Remote {
    /// `answer` is what a request for the sandbox's policy answers.
    async fn new(answer: Option<Result<(), tonic::Code>>) -> Self {
        let refresh = Recorder::answering(answer);
        let dir = tempfile::tempdir().unwrap();
        let snapshot: SuspendedLocalSnapshot =
            suspended_local_snapshot(&crate::db::test_conn(), &dir.path().join("fixture"));
        let node = restored_vm_launches(restore_node_manager(&snapshot, &Default::default()))
            .unary(
                "RestoreVmState",
                |_: pplx_space_node_mgr_client::proto::RestoreVmStateRequest| {
                    Ok(pplx_space_node_mgr_client::proto::RestoreVmStateResponse {})
                },
            )
            .serve();
        let mut options = crate::service::SandboxManagerServiceOptions::for_test_in(dir.path());
        options.node_manager = node.connector();
        options.policy_refresh_sender = Some(refresh.sender());
        let service = SandboxManagerService::new_with_options(crate::db::test_conn(), options);
        std::fs::create_dir_all(service.cache_root()).unwrap();

        let sandbox_id = SandboxId::new();
        let id = sandbox_id.to_string();
        let mut meta = disk_artifact_meta().0;
        meta.sandbox_id = id.clone();
        meta.execution = Some(
            pplx_space_execution_spec::SnapshotExecutionMetadata::new(snapshot.producer.clone())
                .unwrap(),
        );
        meta.rootfs_diff_format =
            Some(crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1.into());
        meta.artifact_kind = Some(pplx_space_snapshot_model::ArtifactKind::Full);
        meta.artifact_origin = Some(pplx_space_snapshot_model::ArtifactOrigin::Suspend);
        meta.artifact_snapshot_name = None;
        meta.local_artifact_id = Some(pplx_space_snapshot_model::LocalArtifactId::new());
        let source: pplx_space_artifact_model::ExactStorageUri = format!(
            "s3://snapshots/suspend/{id}/{}?region=us-east-1",
            pplx_space_snapshot_model::SnapshotId::new()
        )
        .parse()
        .unwrap();
        write_received(&dir.path().join("download"), &source, &meta);
        let default = policy("default.example.test");
        seed_template_default_of(&service, &meta.source.template_id, &default, 4).await;
        let default_reference = EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Template,
            &meta.source.template_id,
            4,
            network_policy_hash(&default),
        )
        .unwrap()
        .to_string();

        let policy = policy("restored.example.test");
        let reference = EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &id,
            GENERATION,
            network_policy_hash(&policy),
        )
        .unwrap()
        .to_string();
        let request = StartRequest {
            sandbox_id: id.clone(),
            checkpoint: Some(SUSPEND_CHECKPOINT.into()),
            suspend_restore_storage_uri: Some(source.as_wire().to_owned()),
            suspend_restore_source_node: Some("another-node".into()),
            route_identity: space_api_route_identity_to_wire(&restore_route(sandbox_id)),
            expected_policy_ref: reference.clone(),
            ..Default::default()
        };
        Self {
            dir,
            service: Arc::new(service),
            _node: node,
            id,
            request,
            policy,
            reference,
            default_reference,
            downloads: Arc::default(),
            refresh,
        }
    }

    fn deliver(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let service = Arc::clone(&self.service);
        let request = SetNetworkPolicyRequest {
            sandbox_id: self.id.clone(),
            policy: Some((&self.policy).into()),
            policy_generation: GENERATION,
            authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
            expected_policy_ref: self.reference.clone(),
            sync_to_gateway: false,
            ..Default::default()
        };
        async move {
            service
                .set_network_policy(internal_request(request))
                .await
                .expect("the row takes a network policy update");
        }
    }

    /// One Start, with `downloading` run while its large files download.
    async fn start(&self, downloading: Downloading) -> Result<StartResponse, Status> {
        let downloads = Arc::clone(&self.downloads);
        let receive = ScopedReceive {
            canonical: self.service.cache_root().join(&self.id),
            download: self.dir.path().join("download"),
            scopes: Default::default(),
            downloading: Some(Arc::new(move || {
                downloads.fetch_add(1, Ordering::SeqCst);
                downloading()
            })),
        };
        let start = Box::pin(self.service.start_sandbox(self.request.clone(), false));
        SCOPED_RECEIVE
            .scope(receive, start)
            .await
            .map(tonic::Response::into_inner)
    }

    fn assert_holds_the_policy(&self, state: SandboxState) {
        let row = self.service.lookup_sandbox(&self.id).unwrap();
        assert!(row.state.is_unowned(state), "{}", row.state);
        assert_eq!(row.network_policy_override.as_ref(), Some(&self.policy));
        assert_eq!(row.network_policy_generation, GENERATION);
    }

    fn assert_restoring_without_the_policy(&self) {
        let row = self.service.lookup_sandbox(&self.id).unwrap();
        assert!(
            row.state.is_unowned(SandboxState::Restoring),
            "{}",
            row.state
        );
        assert_eq!(row.network_policy_override, None);
    }

    fn assert_launched(&self, response: &StartResponse, downloads: usize) {
        assert_eq!(response.pid, 4242);
        assert_eq!(response.accepted_policy_ref, self.reference);
        assert_eq!(self.downloads.load(Ordering::SeqCst), downloads);
        // The write that follows the guest's readiness, which this fixture
        // has no guest to report.
        {
            let db = self.service.db_conn().unwrap();
            let cleanup = crate::db::read::sandbox_view(&db, &self.id)
                .cleanup_episode()
                .strict()
                .unwrap()
                .map(|episode| episode.id);
            assert!(
                crate::db::mark_restore_succeeded(&db, &self.id, SandboxState::Started, cleanup)
                    .unwrap()
            );
        }
        self.assert_holds_the_policy(SandboxState::Started);
    }

    fn asked(&self) -> usize {
        self.refresh.sent().len()
    }

    async fn finish(&self) {
        self.service.shutdown_token.cancel();
        self.service.task_tracker.close();
        self.service.task_tracker.wait().await;
    }
}

/// A download that finds the row restoring without the policy, and stores
/// the policy.
fn delivering(remote: &Arc<Remote>) -> Downloading {
    let remote = Arc::clone(remote);
    Arc::new(move || {
        let remote = Arc::clone(&remote);
        Box::pin(async move {
            remote.assert_restoring_without_the_policy();
            remote.deliver().await;
            remote.assert_holds_the_policy(SandboxState::Restoring);
        })
    })
}

/// A download during which nothing arrives.
fn uneventful() -> Downloading {
    Arc::new(|| Box::pin(std::future::ready(())))
}

/// The sandbox's policy arrives while its row is restoring and the large
/// files are still downloading. The row stores it, the rest of the restore
/// keeps it, and the first Start launches after one download.
#[tokio::test]
async fn a_policy_delivered_during_the_download_is_kept_and_the_first_start_launches() {
    let remote = Arc::new(Remote::new(Some(Ok(()))).await);
    let response = remote
        .start(delivering(&remote))
        .await
        .expect("the first Start is accepted");
    remote.assert_launched(&response, 1);
    remote.finish().await;
}

/// A download that waits until the sandbox's policy has been asked for.
fn asked_for(remote: &Arc<Remote>) -> Downloading {
    let remote = Arc::clone(remote);
    Arc::new(move || {
        let remote = Arc::clone(&remote);
        Box::pin(async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                while remote.asked() == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the policy is asked for before the download completes");
        })
    })
}

/// A download that waits until the first request for the sandbox's policy
/// has ended, so a refusal after it asks again.
fn first_request_ended(remote: &Arc<Remote>) -> Downloading {
    let (asked, remote) = (asked_for(remote), Arc::clone(remote));
    Arc::new(move || {
        let (asked, remote) = (asked(), Arc::clone(&remote));
        Box::pin(async move {
            asked.await;
            let id = remote.id.parse().unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
                while remote.service.policy_refresh.is_in_flight(id) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the first request ends before the download completes");
        })
    })
}

/// A download that waits until the sandbox's policy has been asked for, then
/// stops the clock, so the request can't time out. The clock stays stopped,
/// and doesn't advance on its own, until the returned sender is dropped.
fn asked_for_with_the_clock_stopped(
    remote: &Arc<Remote>,
) -> (Downloading, std::sync::mpsc::Sender<()>) {
    let asked = asked_for(remote);
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Arc::new(std::sync::Mutex::new(Some(released)));
    let downloading: Downloading = Arc::new(move || {
        let (asked, released) = (asked(), released.lock().unwrap().take().unwrap());
        Box::pin(async move {
            asked.await;
            tokio::time::pause();
            // A paused clock doesn't advance while a blocking task runs.
            tokio::task::spawn_blocking(move || released.recv());
        })
    });
    (downloading, release)
}

/// A Start of a sandbox new to this node asks for its policy once while the
/// large files download. The policy arrives before they finish, so the first
/// Start launches.
#[tokio::test]
async fn a_restored_sandboxs_policy_is_asked_for_during_the_download() {
    let remote = Arc::new(Remote::new(Some(Ok(()))).await);
    let (asked, delivering) = (asked_for(&remote), delivering(&remote));
    let response = remote
        .start(Arc::new(move || {
            let (asked, delivering) = (asked(), delivering());
            Box::pin(async move {
                asked.await;
                delivering.await;
            })
        }))
        .await
        .expect("the first Start is accepted");
    remote.assert_launched(&response, 1);
    assert_eq!(remote.asked(), 1);
    remote.finish().await;
}

/// The request made during the download succeeds, fails or is still waiting,
/// and the policy hasn't arrived when the download completes. The Start is
/// refused and leaves the sandbox suspended; the refusal asks again unless
/// the first request is still waiting. The next Start, after the policy
/// arrives, is accepted.
#[tokio::test]
async fn a_policy_that_misses_the_download_refuses_the_start_until_it_arrives() {
    for (answer, asked) in [
        (Some(Ok(())), 2),
        (Some(Err(tonic::Code::Unavailable)), 2),
        (None, 1),
    ] {
        let remote = Arc::new(Remote::new(answer).await);
        let (downloading, stopped_clock) = if answer.is_some() {
            (first_request_ended(&remote), None)
        } else {
            let (downloading, release) = asked_for_with_the_clock_stopped(&remote);
            (downloading, Some(release))
        };
        let refused = remote
            .start(downloading)
            .await
            .expect_err("the row doesn't hold the policy");
        assert!(
            pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&refused),
            "{answer:?}: {refused:?}"
        );
        let row = remote.service.lookup_sandbox(&remote.id).unwrap();
        assert!(
            row.state.is_unowned(SandboxState::Suspended),
            "{}",
            row.state
        );
        assert_eq!(row.network_policy_override, None);
        // A refusal records its request before the Start returns.
        assert_eq!(remote.asked(), asked, "{answer:?}");
        if let Some(release) = stopped_clock {
            drop(release);
            tokio::time::resume();
        }

        remote.deliver().await;
        let response = remote
            .start(uneventful())
            .await
            .expect("the retry is accepted");
        remote.assert_launched(&response, 2);
        if answer.is_none() {
            // The unanswered request reaches its timeout on the paused clock.
            tokio::time::pause();
        }
        remote.finish().await;
        if answer.is_none() {
            tokio::time::resume();
        }
    }
}

/// Nothing is asked for when the Start names no reference, or names the
/// policy the new row already has.
#[tokio::test]
async fn a_restore_asks_for_nothing_without_a_reference_or_with_a_matching_policy() {
    for matching in [false, true] {
        let mut remote = Remote::new(Some(Ok(()))).await;
        remote.request.expected_policy_ref = if matching {
            remote.default_reference.clone()
        } else {
            String::new()
        };
        let response = remote.start(uneventful()).await.unwrap();
        assert_eq!(response.pid, 4242);
        assert_eq!(remote.downloads.load(Ordering::SeqCst), 1);
        remote.finish().await;
        assert_eq!(remote.asked(), 0, "matching={matching}");
    }
}
