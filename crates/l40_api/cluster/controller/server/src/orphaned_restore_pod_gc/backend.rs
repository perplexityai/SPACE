//! Dependency-injection seams so the reconciler core is testable without a
//! live cluster or Postgres:
//!
//! - [`PodBackend`] — enumerate restore and terminal pods from the reflector
//!   cache, re-read one authoritatively, and delete one with a UID +
//!   resourceVersion precondition. Live impl: [`KubernetesPodBackend`].
//! - [`SandboxStore`] — classify the owning `sandboxes` rows for a batch of
//!   sandbox ids, each with its pods' lowest generation. Live impl:
//!   [`super::store::SandboxDbStore`].

use std::collections::HashMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Pod;
use kube::api::{Api, DeleteParams, Preconditions};
use pplx_space_control_plane::controllers::substrate::kubernetes::{
    KubernetesSubstrate, SandboxPodKey,
};
use pplx_space_k8s_ids::PodUid;
use pplx_space_postgres_pool::DbError;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::SANDBOX_POOL_ROLE_WARM;

use super::classify::{RestorePodSnapshot, SandboxRestoreState};

/// Outcome of a pod delete attempt against the apiserver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteOutcome {
    Deleted,
    /// 404 — the pod was already gone (benign).
    NotFound,
    /// 409 — a delete precondition (UID or resourceVersion) failed; the object
    /// changed under us (benign; we skip it).
    StaleIdentity,
}

#[derive(Debug, thiserror::Error)]
pub enum BackendError {
    /// An unexpected apiserver error on the verify GET or DELETE. The benign
    /// 404 / 409 delete outcomes are mapped to [`DeleteOutcome`] before this,
    /// so this variant is the genuinely-unexpected case; the source is
    /// preserved via `#[from]` and rendered by `{0}` so `to_string()` carries
    /// the kube status/message operators need.
    #[error("kube api error: {0}")]
    Kube(#[from] kube::Error),
}

/// Kubernetes pod access. All reads are cache-first except [`PodBackend::read_pod_fresh`],
/// which is an authoritative cache-bypassing GET for the verify-before-destroy
/// step.
pub trait PodBackend: Send + Sync {
    /// True once the sandbox-pod reflector cache has completed its initial
    /// list. The loop skips ticks until then so it never acts on a cold cache.
    fn caches_ready(&self) -> bool;

    /// Snapshot every *restore* pod and every *terminal* (`Succeeded` or
    /// `Failed`) pod currently in the reflector cache, and with
    /// `running_pods` on, every other pod too; with `suspended_warm_pods` on,
    /// every running warm-pool pod. Otherwise a running or pending
    /// fresh-create pod carries no restore annotation and is excluded; the
    /// reconciler decides which of the listed pods it classifies (see
    /// [`RestorePodSnapshot::is_scanned`]).
    fn list_restore_pods(
        &self,
    ) -> impl std::future::Future<Output = Vec<RestorePodSnapshot>> + Send;

    /// Authoritative re-read of a single pod (cache-bypassing GET) for the
    /// verify-before-destroy check.
    fn read_pod_fresh(
        &self,
        pod_name: &str,
    ) -> impl std::future::Future<Output = Result<Option<RestorePodSnapshot>, BackendError>> + Send;

    /// Delete the pod, guarded by UID + resourceVersion preconditions so a
    /// same-name pod from a newer generation, or a same-UID pod whose status
    /// changed (e.g. it bound to a node) between the verify GET and the delete,
    /// produces a benign conflict instead of a collateral removal.
    fn delete_pod(
        &self,
        pod_name: &str,
        pod_uid: &PodUid,
        resource_version: Option<&str>,
    ) -> impl std::future::Future<Output = Result<DeleteOutcome, BackendError>> + Send;
}

/// Postgres access: classify the owning rows for a set of sandbox ids.
pub trait SandboxStore: Send + Sync {
    /// Look up the lifecycle and execution rows for each `(sandbox id, floor)`
    /// in `floors`, where the floor is the lowest generation among that
    /// sandbox's restore pods: the rows returned are the active execution and
    /// those at or above the floor. Ids with no `sandboxes` row are simply absent from the
    /// map (the caller treats a missing entry as `SandboxMissing`, or for a warm
    /// pod as unclaimed). No lock:
    /// the reaper only deletes provably-superseded pods (see
    /// [`super::classify::classify_disposition`]) and backed-up retired warm
    /// pods (see [`super::classify::classify_suspended_warm_pod`]), which no
    /// restore can adopt, so a stale read can never cause a live pod to be
    /// reaped.
    fn classify_sandboxes(
        &self,
        floors: &[(SandboxId, i64)],
    ) -> impl std::future::Future<Output = Result<HashMap<SandboxId, SandboxRestoreState>, DbError>> + Send;

    /// Whether the sandbox's backup covers everything the pod `pod_uid`, which
    /// ran its execution at `generation`, suspended with. `false` whenever the
    /// catalog doesn't prove it (see
    /// [`pplx_space_sandbox_store::retired_pod_backup`]). A point read, not a
    /// fence.
    fn retired_pod_is_backed_up(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: &PodUid,
    ) -> impl std::future::Future<Output = Result<bool, DbError>> + Send;
}

pub struct KubernetesPodBackend {
    substrate: Arc<KubernetesSubstrate>,
    /// List every sandbox pod, not just restore and terminal ones
    /// (`running_pods`).
    list_running: bool,
    /// List running warm-pool pods too (`suspended_warm_pods`).
    list_warm: bool,
}

impl KubernetesPodBackend {
    pub fn new(substrate: Arc<KubernetesSubstrate>, list_running: bool, list_warm: bool) -> Self {
        Self {
            substrate,
            list_running,
            list_warm,
        }
    }
}

impl PodBackend for KubernetesPodBackend {
    fn caches_ready(&self) -> bool {
        self.substrate.readiness().is_ready()
    }

    async fn list_restore_pods(&self) -> Vec<RestorePodSnapshot> {
        self.substrate
            .sandbox_pod_store()
            .state()
            .iter()
            // Gate the (allocating) snapshot build on the cheap annotation
            // and phase checks so the per-tick cost scales with the restore
            // and terminal subset, not every sandbox pod in the cache. A
            // restored sandbox's pod keeps the annotation after the restore
            // completes, so the sandbox-row disposition, not this filter,
            // decides orphanhood. With `running_pods` on every pod is listed,
            // and the reconciler's age and warm-pool checks narrow it.
            .filter(|pod| {
                self.list_running
                    || pod.has_restore_annotation()
                    || pod.is_terminal()
                    || (self.list_warm
                        && pod.label(SandboxPodKey::PoolRole) == Some(SANDBOX_POOL_ROLE_WARM))
            })
            .map(|pod| RestorePodSnapshot::from_pod(pod))
            .collect()
    }

    async fn read_pod_fresh(
        &self,
        pod_name: &str,
    ) -> Result<Option<RestorePodSnapshot>, BackendError> {
        match self.substrate.read_sandbox_pod_uncached(pod_name).await {
            Ok(Some(pod)) => Ok(Some(RestorePodSnapshot::from_pod(&pod))),
            Ok(None) => Ok(None),
            Err(err) => Err(BackendError::Kube(err)),
        }
    }

    async fn delete_pod(
        &self,
        pod_name: &str,
        pod_uid: &PodUid,
        resource_version: Option<&str>,
    ) -> Result<DeleteOutcome, BackendError> {
        let pods: Api<Pod> = Api::namespaced(
            self.substrate.k8s.client.clone(),
            &self.substrate.k8s.sandbox_namespace,
        );
        let params = DeleteParams {
            preconditions: Some(Preconditions {
                uid: Some(pod_uid.as_str().to_string()),
                resource_version: resource_version.map(str::to_string),
            }),
            ..DeleteParams::default()
        };
        match pods.delete(pod_name, &params).await {
            Ok(_) => Ok(DeleteOutcome::Deleted),
            Err(kube::Error::Api(err)) if err.code == 404 => Ok(DeleteOutcome::NotFound),
            Err(kube::Error::Api(err)) if err.code == 409 => Ok(DeleteOutcome::StaleIdentity),
            Err(err) => Err(BackendError::Kube(err)),
        }
    }
}
