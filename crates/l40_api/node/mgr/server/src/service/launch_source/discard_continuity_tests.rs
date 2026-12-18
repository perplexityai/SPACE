use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::Poll;
use std::time::Duration;

use pplx_space_execution_common::proto::ExecutionSelectionMode as Mode;
use pplx_space_execution_spec::RuntimeKind;
use pplx_space_node_runtime_core::runtime_inventory::{RuntimeInstallationRoot, RuntimeInventory};
use pplx_space_rpc_contracts::artifact_backup_signals::NODE_MANAGER_SANDBOX_BUSY_MARKER;
use pplx_space_sandbox_model::SandboxId;
use tonic::Code;

use super::AttemptDisk;
use crate::lifecycle_limiter::LifecycleMethod;
use crate::proto::{
    CommitAttemptDiskRequest, CreateBtrfsSnapshotRequest, DiscardAttemptDiskRequest,
    ExecutionFence, LaunchDiskSource, LaunchSandboxRequest, PrepareSandboxRequest,
};
use crate::runtime_supervisor_client::tests::{SupervisorScript, scripted_in_process_client};
use crate::service::NodeManagerService;
use crate::service::tests::service_tests::{
    allocate_test_lease, bind_test_execution, installed_runtime, refuse_host_work, root_request,
    service_for_unit_tests,
};

const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";
const ATTEMPT_DISK_DISABLED: &str = "attempt-disk launch is disabled on this node";
const SIMULATED_SUPERVISOR_FAILURE: &str = "simulated supervisor failure";

type BoxRpc<'a> = Pin<Box<dyn Future<Output = Result<(), tonic::Status>> + 'a>>;

#[cfg(target_os = "linux")]
struct ReleaseOnDrop(Option<mpsc::Sender<()>>);

#[cfg(target_os = "linux")]
impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

/// Pins the sole worker thread of a `max_blocking_threads(1)` Tokio runtime so
/// subsequent `spawn_blocking` / `off_runtime` calls queue with their captured
/// guards still held until `release()` (or drop on unwind).
struct BlockingPoolBlocker {
    release: Option<mpsc::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl BlockingPoolBlocker {
    async fn occupy() -> Self {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let task = tokio::task::spawn_blocking(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        entered_rx.await.expect("blocking worker never started");
        Self {
            release: Some(release_tx),
            task: Some(task),
        }
    }

    async fn release(mut self) {
        if let Some(tx) = self.release.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            task.await.unwrap();
        }
    }
}

impl Drop for BlockingPoolBlocker {
    fn drop(&mut self) {
        if let Some(tx) = self.release.take() {
            let _ = tx.send(());
        }
    }
}

fn run_single_blocking_thread<F: Future<Output = ()>>(future: F) {
    tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(future);
}

struct TestCtx {
    svc: NodeManagerService,
    id: String,
    uid: u32,
    fence: ExecutionFence,
    calls: Arc<AtomicUsize>,
    baseline_filesystem_permits: usize,
}

impl TestCtx {
    async fn new(
        id: String,
        paths: crate::config::RuntimePaths,
        open_gate: bool,
        block_host_work: bool,
    ) -> Self {
        let mut svc = service_for_unit_tests().await;
        svc.runtime_paths = paths;
        let inv = RuntimeInventory::discover(
            [RuntimeInstallationRoot::new(
                RuntimeKind::Firecracker,
                &svc.runtime_paths.vendor,
            )],
            &svc.runtime_paths.assets,
            &svc.runtime_paths.kernels,
        )
        .unwrap();
        svc.runtime_inventory.store(Some(Arc::new(inv)));
        svc.attempt_disk_gate.set_open(open_gate);
        let calls = Arc::new(AtomicUsize::new(0));
        svc.runtime_supervisor = Self::supervisor(calls.clone(), None);
        if block_host_work {
            refuse_host_work(&mut svc).await;
        }
        // `refuse_host_work` pins a cancelled `ArtifactWork` sentinel holding
        // one `Filesystem` permit for the lifetime of `svc`.
        let baseline_filesystem_permits = svc
            .lifecycle_limiter
            .snapshot(LifecycleMethod::Filesystem)
            .0;
        let fence = bind_test_execution(&svc, &id);
        let uid = allocate_test_lease(&svc, &id).sandbox_uid;
        Self {
            svc,
            id,
            uid,
            fence,
            calls,
            baseline_filesystem_permits,
        }
    }

    fn supervisor(
        calls: Arc<AtomicUsize>,
        pause: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
    ) -> crate::runtime_supervisor_client::RuntimeSupervisorLazyClient {
        let pause = Arc::new(Mutex::new(pause));
        scripted_in_process_client(SupervisorScript {
            launch: Some(Arc::new(move |_| {
                if let Some((entered, release)) = pause.lock().unwrap().take() {
                    entered
                        .send(())
                        .expect("test dropped launch rendezvous receiver");
                    match release.recv_timeout(Duration::from_secs(10)) {
                        Ok(()) => {}
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            panic!("timed out waiting for test to release parked LaunchSandbox");
                        }
                        Err(mpsc::RecvTimeoutError::Disconnected) => {
                            panic!("test dropped launch release channel without releasing");
                        }
                    }
                }
                calls.fetch_add(1, Ordering::SeqCst);
                Err(tonic::Status::unavailable(SIMULATED_SUPERVISOR_FAILURE))
            })),
            ..Default::default()
        })
    }

    #[cfg(target_os = "linux")]
    fn pause_next_launch(&mut self) -> (mpsc::Receiver<()>, ReleaseOnDrop) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        self.svc.runtime_supervisor =
            Self::supervisor(self.calls.clone(), Some((entered_tx, release_rx)));
        (entered_rx, ReleaseOnDrop(Some(release_tx)))
    }

    async fn artifact_lock(&self) -> Arc<tokio::sync::Mutex<()>> {
        NodeManagerService::sandbox_cgroup_family_lock(&self.svc.sandbox_artifact_locks, &self.id)
            .await
    }

    async fn discard(&self) -> Result<bool, tonic::Status> {
        let req = root_request(DiscardAttemptDiskRequest {
            sandbox_id: self.id.clone(),
            attempt_id: ATTEMPT.into(),
            execution_fence: Some(self.fence.clone()),
        });
        Box::pin(self.svc.discard_attempt_disk(req))
            .await
            .map(|r| r.into_inner().was_present)
    }

    async fn commit(&self) -> Result<bool, tonic::Status> {
        let req = root_request(CommitAttemptDiskRequest {
            sandbox_id: self.id.clone(),
            attempt_id: ATTEMPT.into(),
            execution_fence: Some(self.fence.clone()),
        });
        Box::pin(self.svc.commit_attempt_disk(req))
            .await
            .map(|r| r.into_inner().already_committed)
    }

    async fn clone_attempt(&self) -> Result<(), tonic::Status> {
        let req = root_request(CreateBtrfsSnapshotRequest {
            sandbox_id: self.id.clone(),
            snapshot_name: AttemptDisk::parse(&self.id, ATTEMPT)
                .unwrap()
                .snapshot_name(),
            writable: true,
            execution_fence: Some(self.fence.clone()),
        });
        Box::pin(self.svc.create_btrfs_snapshot(req))
            .await
            .map(drop)
    }

    async fn prepare(&self, vm_config_json: Option<String>) -> Result<(), tonic::Status> {
        let req = root_request(PrepareSandboxRequest {
            sandbox_id: self.id.clone(),
            uid: self.uid,
            runtime: "firecracker".into(),
            execution_selection_mode: Mode::NewColdBoot.into(),
            vm_config_json,
            execution_fence: Some(self.fence.clone()),
            launch_disk_source: Some(LaunchDiskSource {
                attempt_id: ATTEMPT.into(),
            }),
            ..Default::default()
        });
        Box::pin(self.svc.prepare_sandbox(req)).await.map(drop)
    }

    fn launch_request(&self) -> tonic::Request<LaunchSandboxRequest> {
        root_request(LaunchSandboxRequest {
            sandbox_id: self.id.clone(),
            uid: self.uid,
            gid: self.uid,
            runtime: "firecracker".into(),
            execution_selection_mode: Mode::NewColdBoot.into(),
            execution_fence: Some(self.fence.clone()),
            launch_disk_source: Some(LaunchDiskSource {
                attempt_id: ATTEMPT.into(),
            }),
            ..Default::default()
        })
    }

    async fn launch(&self) -> Result<(), tonic::Status> {
        Box::pin(self.svc.launch_sandbox(self.launch_request()))
            .await
            .map(drop)
    }

    fn lifecycle_op(&self, is_launch: bool) -> (LifecycleMethod, BoxRpc<'_>) {
        if is_launch {
            (LifecycleMethod::LaunchSandbox, Box::pin(self.launch()))
        } else {
            (
                LifecycleMethod::PrepareSandbox,
                Box::pin(self.prepare(None)),
            )
        }
    }

    fn artifact_op(&self, is_commit: bool) -> BoxRpc<'_> {
        if is_commit {
            Box::pin(async { self.commit().await.map(drop) })
        } else {
            Box::pin(async { self.discard().await.map(drop) })
        }
    }

    fn assert_mutation_busy(&self) {
        let err = self
            .svc
            .claim_sandbox_mutation(&self.id)
            .err()
            .expect("sandbox mutation claim should be busy");
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        assert!(
            err.message().contains(NODE_MANAGER_SANDBOX_BUSY_MARKER),
            "{err:?}"
        );
    }

    async fn assert_artifact_rpcs_unavailable(&self) {
        for (name, fut) in [
            ("DiscardAttemptDisk", self.artifact_op(false)),
            (
                "CreateBtrfsSnapshot",
                Box::pin(self.clone_attempt()) as BoxRpc<'_>,
            ),
            ("CommitAttemptDisk", self.artifact_op(true)),
        ] {
            let err = tokio::time::timeout(Duration::from_secs(2), fut)
                .await
                .unwrap_or_else(|_| panic!("{name} hung instead of failing fast while busy"))
                .unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{name}: {err:?}");
            assert!(
                err.message().contains(NODE_MANAGER_SANDBOX_BUSY_MARKER),
                "{name}: {err:?}"
            );
        }
    }

    async fn assert_guards_released(&self, sandbox_id: &SandboxId) {
        drop(
            within_timeout("artifact_lock lookup", self.artifact_lock())
                .await
                .try_lock()
                .unwrap(),
        );
        drop(
            within_timeout(
                "sandbox_cgroup_gate_lock lookup",
                self.svc.sandbox_cgroup_gate_lock(&self.id),
            )
            .await
            .try_write()
            .unwrap(),
        );
        drop(
            within_timeout(
                "sandbox_cgroup_family_lock lookup",
                NodeManagerService::sandbox_cgroup_family_lock(
                    &self.svc.sandbox_vm_cgroup_locks,
                    &self.id,
                ),
            )
            .await
            .try_lock()
            .unwrap(),
        );
        drop(
            within_timeout(
                "sandbox_device_stack_lock lookup",
                self.svc.sandbox_device_stack_lock(sandbox_id),
            )
            .await
            .try_lock()
            .unwrap(),
        );
        drop(self.svc.claim_sandbox_mutation(&self.id).unwrap());
        for method in LifecycleMethod::ALL {
            let expected = if *method == LifecycleMethod::Filesystem {
                (self.baseline_filesystem_permits, 0)
            } else {
                (0, 0)
            };
            assert_eq!(
                self.svc.lifecycle_limiter.snapshot(*method),
                expected,
                "leaked lifecycle permit for {method:?}"
            );
        }
    }
}

/// Polls `request` until `parked()` reports it holds its prior guard and is
/// parked on the contended guard. Leaves `request` pending for live probes.
async fn poll_until_parked<T>(
    request: &mut Pin<Box<impl Future<Output = T> + ?Sized>>,
    parked: impl Fn() -> bool,
) {
    let reach = async {
        loop {
            assert_pending(request).await;
            if parked() {
                return;
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), reach)
        .await
        .expect("never reached held guard");
}

async fn assert_pending<T>(request: &mut Pin<Box<impl Future<Output = T> + ?Sized>>) {
    std::future::poll_fn(|cx| {
        assert!(
            Future::poll(request.as_mut(), cx).is_pending(),
            "request proceeded while the conflicting guard was still held"
        );
        Poll::Ready(())
    })
    .await;
}

async fn within_timeout<T>(label: &str, fut: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), fut)
        .await
        .unwrap_or_else(|_| panic!("{label} timed out"))
}

async fn finish_err(request: BoxRpc<'_>, expected: Code) -> tonic::Status {
    let err = within_timeout("request stayed stuck after guard dropped", request)
        .await
        .unwrap_err();
    assert_eq!(err.code(), expected, "{err:?}");
    err
}

async fn finish_err_exact(request: BoxRpc<'_>, expected: Code, message: &str) {
    let err = finish_err(request, expected).await;
    assert_eq!(err.message(), message, "{err:?}");
}

/// Pins mutual exclusion across `DiscardAttemptDisk`, `CommitAttemptDisk`, and
/// `CreateBtrfsSnapshot` (attempt clone): all three take `run_artifact_mutation`
/// (`attempt_discard.rs:160`, `commit_exchange.rs:1002`, `snapshots.rs:1059`,
/// `filesystem_work.rs:75-85`, `service.rs:652-664`) and the
/// `lock_sandbox_cgroups` write lock (`attempt_discard.rs:162`,
/// `commit_exchange.rs:1004`, `snapshots.rs:1074`, `service.rs:594-599`).
///
/// Lock lifetime is verified deterministically without sleeps:
/// - `CreateBtrfsSnapshot` is parked on `sandbox_device_stack_lock` while
///   holding both `run_artifact_mutation` and the `lock_sandbox_cgroups` write
///   lock, with live `try_lock` probes and bounded competing RPCs in flight.
/// - `DiscardAttemptDisk` and `CommitAttemptDisk` are parked at `off_runtime`
///   dispatch (`attempt_discard.rs:168`, `commit_exchange.rs:1010`,
///   `cleanup_helpers.rs:94-105`) by occupying the sole blocking worker of a
///   `max_blocking_threads(1)` runtime until `device_op_tasks.len()` grows by
///   2, proving `gate` is acquired and still held when the blocking closure is
///   queued (dropping `gate` inside the blocking closure once it begins
///   executing still isn't covered without a production hook).
#[test]
fn exclusivity_discard_commit_and_create_btrfs_snapshot() {
    run_single_blocking_thread(async {
        let (_rt, paths) = installed_runtime();
        let sandbox_id = SandboxId::new();
        let id = sandbox_id.to_string();
        let ctx = TestCtx::new(id.clone(), paths.clone(), true, true).await;

        // Outer layer: holding either guard refuses all three handlers immediately.
        let artifacts = ctx.artifact_lock().await;
        {
            let _guard = artifacts.lock_owned().await;
            ctx.assert_artifact_rpcs_unavailable().await;
        }
        {
            let _mutation = ctx.svc.claim_sandbox_mutation(&id).unwrap();
            ctx.assert_artifact_rpcs_unavailable().await;
        }

        // CreateBtrfsSnapshot parked on `sandbox_device_stack_lock` while holding
        // `run_artifact_mutation` AND the `lock_sandbox_cgroups` write lock.
        {
            let ctx = TestCtx::new(id.clone(), paths.clone(), true, true).await;
            let gate = ctx.svc.sandbox_cgroup_gate_lock(&id).await;
            let artifacts = ctx.artifact_lock().await;
            let dev = ctx
                .svc
                .sandbox_device_stack_lock(&sandbox_id)
                .await
                .lock_owned()
                .await;
            let mut clone_req: BoxRpc<'_> = Box::pin(ctx.clone_attempt());
            poll_until_parked(&mut clone_req, || gate.try_read().is_err()).await;
            artifacts.try_lock().unwrap_err();
            ctx.assert_mutation_busy();
            assert!(ctx.svc.pool.try_claim_sandbox_work(&id).is_none());
            ctx.assert_artifact_rpcs_unavailable().await;
            assert_pending(&mut clone_req).await;
            ctx.svc.artifact_work_cancel.cancel();
            drop(dev);
            finish_err(clone_req, Code::Cancelled).await;
            ctx.assert_guards_released(&sandbox_id).await;
        }

        // Discard and Commit parked at `off_runtime` dispatch (blocking pool
        // occupied): `device_op_tasks.len()` grows by 2 (`run_artifact_mutation`
        // + `off_runtime`), proving `lock_sandbox_cgroups` write lock was taken
        // and remains held across dispatch.
        for is_commit in [false, true] {
            let ctx = TestCtx::new(id.clone(), paths.clone(), true, true).await;
            let gate = ctx.svc.sandbox_cgroup_gate_lock(&id).await;
            let artifacts = ctx.artifact_lock().await;
            let base_tasks = ctx.svc.device_op_tasks.len();
            let blocker = BlockingPoolBlocker::occupy().await;
            let mut req = ctx.artifact_op(is_commit);
            poll_until_parked(&mut req, || ctx.svc.device_op_tasks.len() >= base_tasks + 2).await;
            gate.try_read()
                .expect_err("cgroup write lock must be held across off_runtime dispatch");
            artifacts.try_lock().unwrap_err();
            ctx.assert_mutation_busy();
            assert!(ctx.svc.pool.try_claim_sandbox_work(&id).is_none());
            ctx.assert_artifact_rpcs_unavailable().await;
            assert_pending(&mut req).await;
            ctx.svc.artifact_work_cancel.cancel();
            blocker.release().await;
            finish_err(req, Code::Cancelled).await;
            ctx.assert_guards_released(&sandbox_id).await;
        }
    });
}

/// Pins mutual exclusion between artifact mutations (`DiscardAttemptDisk`,
/// `CommitAttemptDisk`, `CreateBtrfsSnapshot`) and both `PrepareSandbox` and
/// `LaunchSandbox` across both locking layers, without timing sleeps:
/// - outer claims: `claim_sandbox_mutation` (`filesystem_work.rs:85`) vs
///   `wait_for_sandbox_work` (`launch_prepare.rs:311, 885`, `service.rs:700-713`);
/// - inner cgroup gate: `lock_sandbox_cgroups` write lock (`service.rs:594-599`)
///   vs `lock_sandbox_vm_cgroup_launch` read lock (`launch_prepare.rs:67, 379`,
///   `service.rs:601-615`);
/// - post-family-lock seam: `PrepareSandbox` parked inside `resolve_clone_dir`
///   (`launch_source.rs:290`) via `max_blocking_threads(1)`, proving the cgroup
///   read lock and VM-family mutex stay held across clone-dir resolution.
#[test]
fn exclusivity_discard_and_prepare_or_launch() {
    run_single_blocking_thread(async {
        let (_rt, paths) = installed_runtime();
        let sandbox_id = SandboxId::new();
        let id = sandbox_id.to_string();

        // Prepare / Launch parked on `sandbox_vm_cgroup_locks` while holding both
        // `wait_for_sandbox_work` and the cgroup gate read lock. Closing the
        // attempt-disk gate while parked makes post-release refusal host-independent.
        for is_launch in [false, true] {
            let ctx = TestCtx::new(id.clone(), paths.clone(), true, true).await;
            let gate = ctx.svc.sandbox_cgroup_gate_lock(&id).await;
            let family = NodeManagerService::sandbox_cgroup_family_lock(
                &ctx.svc.sandbox_vm_cgroup_locks,
                &id,
            )
            .await
            .lock_owned()
            .await;
            let (method, mut req) = ctx.lifecycle_op(is_launch);
            poll_until_parked(&mut req, || gate.try_write().is_err()).await;
            assert_eq!(ctx.svc.lifecycle_limiter.snapshot(method), (1, 0));
            ctx.assert_mutation_busy();
            ctx.assert_artifact_rpcs_unavailable().await;
            assert_pending(&mut req).await;
            ctx.svc.attempt_disk_gate.set_open(false);
            drop(family);
            finish_err_exact(req, Code::FailedPrecondition, ATTEMPT_DISK_DISABLED).await;
            ctx.assert_guards_released(&sandbox_id).await;
        }

        // Prepare parked AFTER `acquire_preparation_ownership` and the
        // post-family `attempt_disk_gate` recheck (`launch_prepare.rs:920-930`)
        // inside `resolve_clone_dir` (`launch_source.rs:290`):
        // 1. Park Prepare on `family` so `runtime_inventory()` finishes its own
        //    `spawn_blocking` check (`service.rs:511`).
        // 2. Occupy the sole blocking worker, drop `family_guard`, and yield so
        //    the woken child runs past `acquire_preparation_ownership` and the
        //    recheck (`launch_prepare.rs:929-930`) into `resolve_clone_dir`'s
        //    `spawn_blocking`.
        // 3. Close `attempt_disk_gate` BEFORE probing and leave it closed:
        //    requiring `resolve_clone_dir`'s path-specific status (never
        //    `ATTEMPT_DISK_DISABLED`) after release proves the child had already
        //    passed line 930 with no intervening `.await` before `spawn_blocking`.
        {
            let ctx = TestCtx::new(id.clone(), paths.clone(), true, true).await;
            let gate = ctx.svc.sandbox_cgroup_gate_lock(&id).await;
            let family = NodeManagerService::sandbox_cgroup_family_lock(
                &ctx.svc.sandbox_vm_cgroup_locks,
                &id,
            )
            .await;
            let family_guard = family.clone().lock_owned().await;
            let mut req: BoxRpc<'_> = Box::pin(ctx.prepare(None));
            poll_until_parked(&mut req, || gate.try_write().is_err()).await;
            let blocker = BlockingPoolBlocker::occupy().await;
            drop(family_guard);
            tokio::task::yield_now().await;
            ctx.svc.attempt_disk_gate.set_open(false);
            family
                .try_lock()
                .expect_err("VM-family lock must be held across resolve_clone_dir");
            gate.try_write()
                .expect_err("cgroup read lock must be held across resolve_clone_dir");
            assert_eq!(
                ctx.svc
                    .lifecycle_limiter
                    .snapshot(LifecycleMethod::PrepareSandbox),
                (1, 0)
            );
            ctx.assert_mutation_busy();
            ctx.assert_artifact_rpcs_unavailable().await;
            assert_pending(&mut req).await;
            blocker.release().await;
            let err = tokio::time::timeout(Duration::from_secs(10), req)
                .await
                .expect("PrepareSandbox stayed stuck after blocking pool released")
                .unwrap_err();
            // `resolve_clone_dir` (`launch_source.rs:291`) opens the sandbox
            // dir after `launch_prepare.rs:929-930`'s attempt-disk gate recheck:
            // hosts with `/space` report `NotFound` (`trusted_paths.rs:117`);
            // hosts without `/space` report `FailedPrecondition` starting with
            // `"unsafe or unavailable privileged path:"` (`trusted_paths.rs:21, 94`),
            // never `ATTEMPT_DISK_DISABLED`.
            match err.code() {
                Code::NotFound => assert_eq!(
                    err.message(),
                    "privileged directory component is absent",
                    "{err:?}"
                ),
                Code::FailedPrecondition => {
                    assert_ne!(
                        err.message(),
                        ATTEMPT_DISK_DISABLED,
                        "PrepareSandbox had not passed the post-family gate recheck before probes ran"
                    );
                    assert!(
                        err.message()
                            .starts_with("unsafe or unavailable privileged path:"),
                        "{err:?}"
                    );
                }
                other => panic!("unexpected resolve_clone_dir status {other:?}: {err:?}"),
            }
            ctx.assert_guards_released(&sandbox_id).await;
        }

        // Real parked `CreateBtrfsSnapshot` (holding outer mutation claim + inner
        // cgroup write lock) blocks Prepare and Launch before permit acquisition
        // and before `run_owned_operation` spawns on `device_op_tasks` (`service.rs:735-748`).
        for is_launch in [false, true] {
            let ctx = TestCtx::new(id.clone(), paths.clone(), true, true).await;
            let gate = ctx.svc.sandbox_cgroup_gate_lock(&id).await;
            let dev = ctx
                .svc
                .sandbox_device_stack_lock(&sandbox_id)
                .await
                .lock_owned()
                .await;
            let mut clone_req: BoxRpc<'_> = Box::pin(ctx.clone_attempt());
            poll_until_parked(&mut clone_req, || gate.try_read().is_err()).await;
            let tasks_while_clone_parked = ctx.svc.device_op_tasks.len();
            let (method, mut req) = ctx.lifecycle_op(is_launch);
            assert_pending(&mut req).await;
            assert_eq!(ctx.svc.lifecycle_limiter.snapshot(method), (0, 0));
            assert_eq!(
                ctx.svc.device_op_tasks.len(),
                tasks_while_clone_parked,
                "Prepare/Launch spawned an owned task while mutation claim was held"
            );
            ctx.svc.attempt_disk_gate.set_open(false);
            drop(dev);
            finish_err_exact(clone_req, Code::FailedPrecondition, ATTEMPT_DISK_DISABLED).await;
            finish_err_exact(req, Code::FailedPrecondition, ATTEMPT_DISK_DISABLED).await;
            ctx.assert_guards_released(&sandbox_id).await;
        }

        // Inner read lock -> Discard & Commit (proves write-preferring waiter
        // queues on `gate` via `gate.try_read().is_err()` while read guard is held).
        for is_commit in [false, true] {
            let ctx = TestCtx::new(id.clone(), paths.clone(), true, true).await;
            let gate = ctx.svc.sandbox_cgroup_gate_lock(&id).await;
            let artifacts = ctx.artifact_lock().await;
            let vm_guard = ctx.svc.lock_sandbox_vm_cgroup_launch(&id).await;
            drop(gate.try_read().unwrap());
            let mut req = ctx.artifact_op(is_commit);
            poll_until_parked(&mut req, || gate.try_read().is_err()).await;
            artifacts.try_lock().unwrap_err();
            ctx.assert_artifact_rpcs_unavailable().await;
            assert_pending(&mut req).await;
            ctx.svc.artifact_work_cancel.cancel();
            drop(vm_guard);
            finish_err(req, Code::Cancelled).await;
            ctx.assert_guards_released(&sandbox_id).await;
        }

        // Inner write lock -> Prepare & Launch.
        for is_launch in [false, true] {
            let ctx = TestCtx::new(id.clone(), paths.clone(), true, true).await;
            let gate = ctx.svc.lock_sandbox_cgroups(&id).await;
            let (method, mut req) = ctx.lifecycle_op(is_launch);
            poll_until_parked(&mut req, || {
                ctx.svc.lifecycle_limiter.snapshot(method).0 == 1
            })
            .await;
            ctx.assert_mutation_busy();
            ctx.assert_artifact_rpcs_unavailable().await;
            assert_pending(&mut req).await;
            ctx.svc.attempt_disk_gate.set_open(false);
            drop(gate);
            finish_err_exact(req, Code::FailedPrecondition, ATTEMPT_DISK_DISABLED).await;
            ctx.assert_guards_released(&sandbox_id).await;
            assert_eq!(ctx.calls.load(Ordering::SeqCst), 0);
        }
    });
}

/// Pins coordinator requirement (a) for the attempt-disk gate: when
/// `attempt_disk_gate` is closed, both `PrepareSandbox`
/// (`launch_prepare.rs:898-899, 929-930`) and `LaunchSandbox`
/// (`launch_prepare.rs:331-332, 386-387`) carrying `launch_disk_source` are
/// refused (`FailedPrecondition`), never silently treated as plain `instance/`
/// launches. Individual handler and mid-wait gate checks are isolated in
/// `attempt_disk_gate/tests.rs:41-80` and `launch_prepare/tests.rs:1150-1213`.
#[tokio::test]
async fn closed_attempt_disk_gate_refuses_launch_disk_source_without_fallback() {
    let (_rt, paths) = installed_runtime();
    let id = SandboxId::new().to_string();
    let ctx = TestCtx::new(id.clone(), paths, false, true).await;
    assert!(!ctx.svc.attempt_disk_gate.is_open());

    for err in [
        ctx.prepare(None).await.unwrap_err(),
        ctx.launch().await.unwrap_err(),
    ] {
        assert_eq!(err.code(), Code::FailedPrecondition);
        assert_eq!(err.message(), ATTEMPT_DISK_DISABLED);
    }
    assert_eq!(ctx.calls.load(Ordering::SeqCst), 0);
    assert_eq!(ctx.svc.pool.get(&id).unwrap().unwrap().pid, None);
}

#[cfg(target_os = "linux")]
mod privileged_btrfs {
    use std::fs;
    use std::io::Write as _;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use nix::mount::{MntFlags, MsFlags, mount, umount2};
    use nix::sched::{CloneFlags, unshare};
    use pplx_space_execution_spec::RuntimeKind;
    use pplx_space_host_layout::paths;
    use pplx_space_sandbox_model::SandboxId;
    use tonic::Code;

    use super::{ATTEMPT, SIMULATED_SUPERVISOR_FAILURE, TestCtx, finish_err_exact, within_timeout};
    use crate::device_backing::tests::btrfs_fixture_dir;
    use crate::proto::{AttemptDiskState, InspectAttemptDiskRequest};
    use crate::service::artifact_fs::{self, btrfs};
    use crate::service::commit_exchange::{
        FileIdentity, booted_files_at, commit_in, file_identity,
    };
    use crate::service::launch_source::AttemptDisk;
    use crate::service::tests::service_tests::root_request;
    use crate::service::{CACHE_DIR, RUN_DIR, trusted_paths};

    const ROOTFS: &str = "rootfs.ext4";

    #[derive(Debug, PartialEq, Eq)]
    struct InstanceState {
        identity: FileIdentity,
        dir_owner_mode: (u32, u32, u32),
        rootfs_owner_mode: (u32, u32, u32),
    }

    /// Runs `body` inside a private mount namespace where `/space/cache` is
    /// bind-mounted from a fresh tempdir under `btrfs_fixture_dir()` and
    /// `/space/run` lives on a private tmpfs.
    fn run_in_btrfs_namespace<F, Fut>(body: F)
    where
        F: FnOnce(NamespaceHarness) -> Fut + Send,
        Fut: std::future::Future<Output = ()>,
    {
        let Some(btrfs_root) = btrfs_fixture_dir() else {
            return;
        };
        if !Path::new("/space").is_dir() {
            let required = std::env::var_os(pplx_space_test_env::REQUIRE_TEST_PRIVILEGE)
                .is_some_and(|value| !value.is_empty() && value != "0");
            assert!(
                !required,
                "CI requires privileged btrfs coverage: /space mountpoint is absent"
            );
            eprintln!(
                "SKIPPED: /space mountpoint is absent; run through the btrfs fixture wrapper"
            );
            return;
        }
        // Overmounting `/space` with a private tmpfs would hide a `TMPDIR` under
        // `/space` (even a symlink targeting `/tmp`) from nested `tempfile`
        // callers such as `service_for_unit_tests`.
        let temp_root = std::env::temp_dir();
        assert!(
            !temp_root.starts_with("/space"),
            "TMPDIR must be outside /space for privileged continuity tests (got {})",
            temp_root.display()
        );
        let canonical_temp = fs::canonicalize(&temp_root)
            .expect("failed to canonicalize TMPDIR for privileged continuity tests");
        assert!(
            !canonical_temp.starts_with("/space"),
            "canonical TMPDIR must be outside /space for privileged continuity tests (got {} -> {})",
            temp_root.display(),
            canonical_temp.display()
        );
        let cache_temp = tempfile::tempdir_in(btrfs_root).unwrap();
        let cache_backing = cache_temp.path().canonicalize().unwrap();
        // Keep staging-dir ownership in the joining parent so the directory is
        // always cleaned up after the namespace thread exits, even on panic.
        let stage_temp = tempfile::tempdir_in(&canonical_temp).unwrap();
        let stage_path = stage_temp.path().canonicalize().unwrap();
        assert!(
            !stage_path.starts_with("/space"),
            "staging dir {} must live outside /space",
            stage_path.display()
        );
        let result = std::thread::scope(|s| {
            s.spawn(move || {
                enter_private_space_namespace(&cache_backing, &stage_path);
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(3)
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async { body(NamespaceHarness::new().await).await });
            })
            .join()
        });
        let stage_cleanup = stage_temp.close();
        let cache_cleanup = cache_temp.close();
        if let Err(payload) = result {
            if let Err(err) = stage_cleanup {
                let _ = writeln!(
                    std::io::stderr(),
                    "cleanup staging tempdir after panic failed: {err}"
                );
            }
            if let Err(err) = cache_cleanup {
                let _ = writeln!(
                    std::io::stderr(),
                    "cleanup cache tempdir after panic failed: {err}"
                );
            }
            std::panic::resume_unwind(payload);
        }
        stage_cleanup.expect("remove staging tempdir");
        cache_cleanup.expect("remove btrfs cache tempdir");
    }

    fn enter_private_space_namespace(cache_backing: &Path, stage_path: &Path) {
        let bind = |s: &Path, d: &Path| {
            mount(Some(s), d, None::<&str>, MsFlags::MS_BIND, None::<&str>).unwrap();
        };
        unshare(CloneFlags::CLONE_NEWNS).unwrap();
        let none: Option<&str> = None;
        mount(none, "/", none, MsFlags::MS_REC | MsFlags::MS_PRIVATE, none).unwrap();
        // Stage outside `/space` before overmounting `/space` so the fixture root
        // works even when it lives under `/space/cache` (as in `with-nocow-test-filesystem.sh`).
        bind(cache_backing, stage_path);
        mount(
            Some("tmpfs"),
            "/space",
            Some("tmpfs"),
            MsFlags::MS_NOSUID | MsFlags::MS_NODEV,
            Some("mode=0755"),
        )
        .unwrap();
        fs::create_dir("/space/cache").unwrap();
        fs::create_dir("/space/run").unwrap();
        bind(stage_path, Path::new("/space/cache"));
        umount2(stage_path, MntFlags::MNT_DETACH).unwrap();
        for dir in [
            CACHE_DIR,
            "/space/cache/firecracker/jails/firecracker",
            RUN_DIR,
        ] {
            fs::create_dir_all(dir).unwrap();
        }
    }

    /// Builds `RuntimePaths` under `/space/cache`; when `populate` is true,
    /// installs fake Firecracker/jailer/kernel files on the same btrfs mount.
    fn runtime_paths_in(root: &Path, populate: bool) -> crate::config::RuntimePaths {
        let paths = crate::config::RuntimePaths {
            vendor: root.join("vendor"),
            assets: root.join("assets"),
            kernels: root.join("kernels"),
            store: crate::config::ArtifactStorePaths {
                releases: [(RuntimeKind::Firecracker, root.join("store/releases"))].into(),
                kernels: root.join("store/kernels"),
                staging: root.join("staging"),
                catalog: root.join("catalog"),
            },
        };
        if populate {
            let bin = paths.vendor.join("v1.16.0/bin");
            fs::create_dir_all(&bin).unwrap();
            for name in ["firecracker", "jailer"] {
                let p = bin.join(name);
                fs::write(&p, "#!/bin/sh\nexit 42\n").unwrap();
                fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            }
            symlink("v1.16.0", paths.vendor.join("default")).unwrap();
            fs::create_dir_all(paths.kernels.join("vmlinux-6.1.158")).unwrap();
            fs::write(paths.kernels.join("vmlinux-6.1.158/vmlinux.bin"), b"kernel").unwrap();
            for marker in ["default", "legacy-default"] {
                symlink("vmlinux-6.1.158", paths.kernels.join(marker)).unwrap();
            }
            fs::create_dir(&paths.assets).unwrap();
        }
        paths
    }

    fn expected_supervisor_failure_message() -> String {
        format!(
            "runtime-supervisor launch failed: {}",
            tonic::Status::unavailable(SIMULATED_SUPERVISOR_FAILURE)
        )
    }

    struct NamespaceHarness {
        ctx: TestCtx,
        sandbox_id: SandboxId,
        disk: AttemptDisk,
        runtime_root: PathBuf,
    }

    impl Drop for NamespaceHarness {
        fn drop(&mut self) {
            let jail_root = self.jail_root();
            let _ = umount2(&jail_root.join(ROOTFS), MntFlags::MNT_DETACH);
            let _ = fs::remove_dir_all(jail_root.parent().unwrap_or(&jail_root));
            let sandbox_dir = PathBuf::from(self.disk.sandbox_dir());
            if let Ok(sb) = trusted_paths::open_directory(&sandbox_dir) {
                if let Ok(snaps) = trusted_paths::open_directory(&sandbox_dir.join("snapshots"))
                    && let Ok(entries) = artifact_fs::entries(&snaps)
                {
                    for name in entries {
                        let _ = artifact_fs::remove_at(&snaps, &name);
                    }
                }
                let _ = artifact_fs::remove_at(&sb, "instance".as_ref());
            }
            let _ = fs::remove_dir_all(&sandbox_dir);
        }
    }

    impl NamespaceHarness {
        async fn new() -> Self {
            let runtime_root = PathBuf::from("/space/cache/test-runtime");
            let runtime_paths = runtime_paths_in(&runtime_root, true);
            let sandbox_id = SandboxId::new();
            let id = sandbox_id.to_string();
            let disk = AttemptDisk::parse(&id, ATTEMPT).unwrap();
            let sandbox_dir = PathBuf::from(disk.sandbox_dir());
            fs::create_dir_all(&sandbox_dir).unwrap();
            let sb = trusted_paths::open_directory(&sandbox_dir).unwrap();
            btrfs::create(&sb, "instance".as_ref()).unwrap();
            fs::write(sandbox_dir.join("instance").join(ROOTFS), b"E0").unwrap();
            fs::create_dir(sandbox_dir.join("snapshots")).unwrap();
            Self {
                ctx: TestCtx::new(id, runtime_paths, true, false).await,
                sandbox_id,
                disk,
                runtime_root,
            }
        }

        /// Builds a fresh `NodeManagerService` over the retained on-disk
        /// btrfs and jail state (in-memory service rebind, not a full process
        /// restart).
        async fn fresh_service(&self) -> TestCtx {
            let paths = runtime_paths_in(&self.runtime_root, false);
            TestCtx::new(self.ctx.id.clone(), paths, true, false).await
        }

        fn instance_dir(&self) -> PathBuf {
            PathBuf::from(self.disk.sandbox_dir()).join("instance")
        }

        fn instance_rootfs(&self) -> PathBuf {
            self.instance_dir().join(ROOTFS)
        }

        fn instance_state(&self) -> InstanceState {
            let meta = |p: &Path| {
                let m = fs::symlink_metadata(p).unwrap();
                (m.uid(), m.gid(), m.mode())
            };
            let dir_path = self.instance_dir();
            let dir = trusted_paths::open_directory(&dir_path).unwrap();
            InstanceState {
                identity: file_identity(&dir, ROOTFS).unwrap().unwrap(),
                dir_owner_mode: meta(&dir_path),
                rootfs_owner_mode: meta(&self.instance_rootfs()),
            }
        }

        fn clone_rootfs(&self) -> PathBuf {
            PathBuf::from(self.disk.clone_dir()).join(ROOTFS)
        }

        fn jail_root(&self) -> PathBuf {
            paths::jail_root(&self.ctx.id)
        }

        fn jail_rootfs_identity(&self) -> Option<FileIdentity> {
            match trusted_paths::open_directory(&self.jail_root()) {
                Ok(dir) => file_identity(&dir, ROOTFS).unwrap(),
                Err(err) if err.code() == Code::NotFound => None,
                Err(err) => panic!("open jail root: {err:?}"),
            }
        }

        /// Clones `instance/` to the attempt disk, writes `E1`, and stages
        /// `vm-config.json` directly until `PrepareSandbox` accepts attempt
        /// clone directories.
        async fn clone_and_stage_config(&self) {
            within_timeout("CreateBtrfsSnapshot", self.ctx.clone_attempt())
                .await
                .unwrap();
            fs::write(self.clone_rootfs(), b"E1").unwrap();
            let run_dir = PathBuf::from(RUN_DIR).join(&self.ctx.id);
            fs::create_dir_all(&run_dir).unwrap();
            fs::write(run_dir.join("vm-config.json"), b"{}").unwrap();
        }

        /// Runs `LaunchSandbox` through real jail bind-mounting
        /// (`launch_prepare.rs:569-578`); the fake supervisor fails so no VM
        /// runs while the jail stays bound.
        async fn clone_and_bind_jail(&self) {
            self.clone_and_stage_config().await;
            finish_err_exact(
                Box::pin(self.ctx.launch()),
                Code::Internal,
                &expected_supervisor_failure_message(),
            )
            .await;
            assert_eq!(self.ctx.calls.load(Ordering::SeqCst), 1);
            assert!(booted_files_at(&self.jail_root()).unwrap().is_some());
        }

        fn teardown_jail(&self) {
            umount2(&self.jail_root().join(ROOTFS), MntFlags::MNT_DETACH).unwrap();
            fs::remove_dir_all(self.jail_root().parent().unwrap()).unwrap();
            assert!(booted_files_at(&self.jail_root()).unwrap().is_none());
        }
    }

    /// Pins mid-launch lock lifetime AND post-launch bound-jail discard refusal
    /// on both the original service and a fresh `NodeManagerService` over
    /// retained filesystem state (in-memory rebind, not a process restart):
    /// 1. While `LaunchSandbox` is parked inside the supervisor after real
    ///    attempt-clone bind-mounting, it holds both its outer work claim and
    ///    inner cgroup read lock, refusing `DiscardAttemptDisk`,
    ///    `CommitAttemptDisk`, and `CreateBtrfsSnapshot` with `Unavailable`.
    /// 2. Once `LaunchSandbox` exits (no live VM, jail still bound),
    ///    `DiscardAttemptDisk` refuses (`FailedPrecondition` / `PENDING_BOOTED`)
    ///    on both the original and fresh `NodeManagerService` instances,
    ///    preserving the clone and `instance/`. After jail teardown, discard
    ///    succeeds.
    #[test]
    fn bound_jail_refuses_discard_across_restart_then_teardown_allows_discard() {
        run_in_btrfs_namespace(|mut h| async move {
            let seeded_identity = h.instance_state().identity;
            h.clone_and_stage_config().await;
            let instance_before = h.instance_state();
            assert_eq!(instance_before.identity, seeded_identity);

            // Park real `LaunchSandbox` inside the fake supervisor AFTER jail
            // bind-mount + chown + kernel link to prove lock lifetime in flight.
            let (entered, release) = h.ctx.pause_next_launch();
            let svc = h.ctx.svc.clone();
            let req = h.ctx.launch_request();
            let launch_task = tokio::spawn(async move { svc.launch_sandbox(req).await });
            entered
                .recv_timeout(Duration::from_secs(10))
                .expect("LaunchSandbox never reached supervisor");

            let gate = within_timeout(
                "sandbox_cgroup_gate_lock lookup",
                h.ctx.svc.sandbox_cgroup_gate_lock(&h.ctx.id),
            )
            .await;
            gate.try_write()
                .expect_err("cgroup read lock dropped early");
            h.ctx.assert_mutation_busy();
            h.ctx.assert_artifact_rpcs_unavailable().await;
            assert_eq!(fs::read(h.clone_rootfs()).unwrap(), b"E1");
            assert_eq!(h.instance_state(), instance_before);

            drop(release);
            let err = within_timeout("LaunchSandbox", launch_task)
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(err.code(), Code::Internal, "{err:?}");
            assert_eq!(
                err.message(),
                expected_supervisor_failure_message(),
                "{err:?}"
            );
            assert_eq!(h.ctx.calls.load(Ordering::SeqCst), 1);
            assert!(booted_files_at(&h.jail_root()).unwrap().is_some());
            h.ctx.assert_guards_released(&h.sandbox_id).await;

            let expected_pending_booted = format!(
                "PENDING_BOOTED: attempt disk {} holds the jail's rootfs",
                h.disk.snapshot_name()
            );
            let fresh = h.fresh_service().await;
            for ctx in [&h.ctx, &fresh] {
                finish_err_exact(
                    ctx.artifact_op(false),
                    Code::FailedPrecondition,
                    &expected_pending_booted,
                )
                .await;
                ctx.assert_guards_released(&h.sandbox_id).await;
                assert_eq!(fs::read(h.clone_rootfs()).unwrap(), b"E1");
                assert_eq!(h.instance_state(), instance_before);
            }

            h.teardown_jail();
            assert!(
                within_timeout("DiscardAttemptDisk after teardown", fresh.discard())
                    .await
                    .unwrap()
            );
            fresh.assert_guards_released(&h.sandbox_id).await;
            assert!(!Path::new(&h.disk.clone_dir()).exists());
            assert_eq!(fs::read(h.instance_rootfs()).unwrap(), b"E0");
            assert_eq!(h.instance_state(), instance_before);
        });
    }

    /// Pins the create-to-prepare window (`launch_prepare.rs:936`,
    /// `launch_source.rs:282-297`) plus coordinator requirements (a) no
    /// fallback to `instance/` and (b) no stale owner (`launch_prepare.rs:572`,
    /// `launch_source.rs:256-278`): discarding an attempt after
    /// `CreateBtrfsSnapshot` and before `PrepareSandbox` makes delayed or
    /// replayed `PrepareSandbox` and `LaunchSandbox` fail closed (`NotFound`
    /// with the exact absent-disk message) without binding `instance/rootfs.ext4`,
    /// mutating `instance/` (identity, uid, gid, mode), or spawning a VM.
    #[test]
    fn discard_before_prepare_fails_closed_for_prepare_and_launch_without_instance_fallback() {
        run_in_btrfs_namespace(|h| async move {
            let seeded_identity = h.instance_state().identity;
            let absent_msg = format!("attempt disk {} is absent", h.disk.snapshot_name());
            within_timeout("CreateBtrfsSnapshot", h.ctx.clone_attempt())
                .await
                .unwrap();
            let instance_before = h.instance_state();
            assert_eq!(instance_before.identity, seeded_identity);
            assert!(
                within_timeout("DiscardAttemptDisk", h.ctx.discard())
                    .await
                    .unwrap()
            );
            h.ctx.assert_guards_released(&h.sandbox_id).await;
            assert!(!Path::new(&h.disk.clone_dir()).exists());
            assert_eq!(h.instance_state(), instance_before);

            finish_err_exact(
                Box::pin(h.ctx.prepare(Some("{}".into()))),
                Code::NotFound,
                &absent_msg,
            )
            .await;
            h.ctx.assert_guards_released(&h.sandbox_id).await;
            assert!(!h.jail_root().exists());
            assert!(!PathBuf::from(RUN_DIR).join(&h.ctx.id).exists());
            assert_eq!(fs::read(h.instance_rootfs()).unwrap(), b"E0");
            assert_eq!(h.instance_state(), instance_before);

            // Production creates an empty `jail_root` dir at `launch_prepare.rs:541`
            // before `open_clone_rootfs` fails at line 572; pin it as harmless
            // empty residue with nothing created or bound inside.
            finish_err_exact(Box::pin(h.ctx.launch()), Code::NotFound, &absent_msg).await;
            h.ctx.assert_guards_released(&h.sandbox_id).await;
            assert!(h.jail_root().is_dir());
            assert_eq!(fs::read_dir(h.jail_root()).unwrap().count(), 0);
            assert!(booted_files_at(&h.jail_root()).unwrap().is_none());
            assert_eq!(h.ctx.calls.load(Ordering::SeqCst), 0);
            assert_eq!(fs::read(h.instance_rootfs()).unwrap(), b"E0");
            assert_eq!(h.instance_state(), instance_before);
        });
    }

    /// Pins the inspect-to-discard race across a fresh `NodeManagerService`
    /// over retained filesystem state (`attempt_discard.rs:64-74`): if a commit
    /// exchange (`commit_exchange.rs:71-95`) lands after `InspectAttemptDisk`
    /// reported `Pending` and before a fresh `NodeManagerService` (in-memory
    /// rebind, not a process restart) handles `DiscardAttemptDisk`, discard
    /// refuses (`FailedPrecondition` with `COMMITTED`) and deletes neither the
    /// committed `instance/` nor the displaced origin snapshot.
    #[test]
    fn inspect_to_discard_race_with_intervening_commit_refuses_discard_and_preserves_disk() {
        run_in_btrfs_namespace(|h| async move {
            h.clone_and_bind_jail().await;

            let inspect = |ctx: &TestCtx| {
                let svc = ctx.svc.clone();
                let id = ctx.id.clone();
                async move {
                    within_timeout(
                        "InspectAttemptDisk",
                        svc.inspect_attempt_disk(root_request(InspectAttemptDiskRequest {
                            sandbox_id: id,
                            attempt_id: ATTEMPT.into(),
                        })),
                    )
                    .await
                    .unwrap()
                    .into_inner()
                    .state()
                }
            };
            assert_eq!(inspect(&h.ctx).await, AttemptDiskState::Pending);

            // Execute the real btrfs commit exchange (`commit_exchange.rs:71-95`)
            // using the bound jail rootfs; `CommitAttemptDisk` additionally
            // requires a live Firecracker PID in the VM cgroup (`commit_exchange.rs:1011`).
            let sandbox = trusted_paths::open_directory(Path::new(&h.disk.sandbox_dir())).unwrap();
            let booted = h.jail_rootfs_identity();
            assert!(!commit_in(&sandbox, &h.disk, booted).unwrap());
            let committed_state = h.instance_state();
            assert_eq!(fs::read(h.instance_rootfs()).unwrap(), b"E1");

            // Bind a fresh `NodeManagerService` over retained on-disk state
            // between inspect and discard; even after jail teardown and with
            // no prior inspect on `fresh`, Discard runs cold, refuses with
            // COMMITTED, and preserves both committed `instance/` and
            // displaced origin `E0`.
            h.teardown_jail();
            let fresh = h.fresh_service().await;
            let expected_committed = format!(
                "COMMITTED: attempt disk {} is committed, so its name holds the displaced original",
                h.disk.snapshot_name()
            );
            finish_err_exact(
                fresh.artifact_op(false),
                Code::FailedPrecondition,
                &expected_committed,
            )
            .await;
            fresh.assert_guards_released(&h.sandbox_id).await;
            assert_eq!(fs::read(h.instance_rootfs()).unwrap(), b"E1");
            assert_eq!(h.instance_state(), committed_state);
            assert_eq!(fs::read(h.clone_rootfs()).unwrap(), b"E0");
            assert_eq!(inspect(&fresh).await, AttemptDiskState::Committed);
        });
    }
}
