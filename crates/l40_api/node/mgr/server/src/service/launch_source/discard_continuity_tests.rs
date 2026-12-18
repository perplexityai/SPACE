use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use pplx_space_execution_common::proto::ExecutionSelectionMode as Mode;
use pplx_space_execution_spec::RuntimeKind;
use pplx_space_node_runtime_core::runtime_inventory::{RuntimeInstallationRoot, RuntimeInventory};
use pplx_space_sandbox_model::SandboxId;
use tonic::Code;

use super::AttemptDisk;
use crate::lifecycle_limiter::LifecycleMethod;
use crate::proto::{
    CreateBtrfsSnapshotRequest, DiscardAttemptDiskRequest, ExecutionFence, LaunchDiskSource,
    LaunchSandboxRequest, PrepareSandboxRequest,
};
use crate::runtime_supervisor_client::tests::{SupervisorScript, scripted_in_process_client};
use crate::service::NodeManagerService;
use crate::service::tests::service_tests::{
    allocate_test_lease, bind_test_execution, installed_runtime, refuse_host_work, root_request,
    service_for_unit_tests,
};

const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";
const ATTEMPT_DISK_DISABLED: &str = "attempt-disk launch is disabled on this node";
const HOLD_WINDOW: Duration = Duration::from_millis(50);

type BoxRpc<'a> = Pin<Box<dyn Future<Output = Result<(), tonic::Status>> + 'a>>;

struct TestCtx {
    svc: NodeManagerService,
    id: String,
    uid: u32,
    fence: ExecutionFence,
    calls: Arc<AtomicUsize>,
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
        let counter = calls.clone();
        svc.runtime_supervisor = scripted_in_process_client(SupervisorScript {
            launch: Some(Arc::new(move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
                Err(tonic::Status::unavailable("simulated supervisor failure"))
            })),
            ..Default::default()
        });
        if block_host_work {
            refuse_host_work(&mut svc).await;
        }
        let fence = bind_test_execution(&svc, &id);
        let uid = allocate_test_lease(&svc, &id).sandbox_uid;
        Self {
            svc,
            id,
            uid,
            fence,
            calls,
        }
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

    async fn launch(&self) -> Result<(), tonic::Status> {
        let req = root_request(LaunchSandboxRequest {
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
        });
        Box::pin(self.svc.launch_sandbox(req)).await.map(drop)
    }
}

/// Polls `request` until `parked()` reports it reached the contended guard,
/// checks it stays blocked for `HOLD_WINDOW`, runs `before_release`, then drops
/// `held` and returns the completed result.
async fn prove_blocked_until_released<T>(
    held: impl Sized,
    mut request: Pin<Box<impl Future<Output = T> + ?Sized>>,
    parked: impl Fn() -> bool,
    before_release: impl FnOnce(),
) -> T {
    let reach = std::future::poll_fn(|cx| {
        assert!(
            Future::poll(request.as_mut(), cx).is_pending(),
            "request completed before reaching the held guard"
        );
        if parked() {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    });
    tokio::time::timeout(Duration::from_secs(10), reach)
        .await
        .expect("never reached held guard");
    assert!(
        tokio::time::timeout(HOLD_WINDOW, request.as_mut())
            .await
            .is_err(),
        "request proceeded while the conflicting guard was still held"
    );
    before_release();
    drop(held);
    tokio::time::timeout(Duration::from_secs(10), request)
        .await
        .expect("request stayed stuck after guard dropped")
}

/// Pins mutual exclusion between `DiscardAttemptDisk` and `CreateBtrfsSnapshot`
/// (attempt clone): both take `run_artifact_mutation` (`attempt_discard.rs:148`,
/// `snapshots.rs:1059`, `filesystem_work.rs:75-85`, `service.rs:652-664`) and
/// the `lock_sandbox_cgroups` write lock (`attempt_discard.rs:150`,
/// `snapshots.rs:1074`, `service.rs:594-599`).
#[tokio::test]
async fn exclusivity_discard_and_create_btrfs_snapshot() {
    let (_rt, paths) = installed_runtime();
    let id = SandboxId::new().to_string();
    let ctx = TestCtx::new(id.clone(), paths.clone(), true, true).await;

    // Outer layer: holding either the artifact lock or exclusive mutation claim
    // rejects both handlers fast with `Unavailable`.
    let artifacts =
        NodeManagerService::sandbox_cgroup_family_lock(&ctx.svc.sandbox_artifact_locks, &id).await;
    let assert_both_unavailable = || async {
        assert_eq!(ctx.discard().await.unwrap_err().code(), Code::Unavailable);
        assert_eq!(
            ctx.clone_attempt().await.unwrap_err().code(),
            Code::Unavailable
        );
    };
    {
        let _guard = artifacts.lock_owned().await;
        assert_both_unavailable().await;
    }
    {
        let _mutation = ctx.svc.claim_sandbox_mutation(&id).unwrap();
        assert_both_unavailable().await;
    }

    // Inner layer: holding `lock_sandbox_cgroups` (write lock) parks both
    // handlers inside `run_artifact_mutation` until the guard drops.
    for is_clone in [false, true] {
        let ctx = TestCtx::new(id.clone(), paths.clone(), true, true).await;
        let lock =
            NodeManagerService::sandbox_cgroup_family_lock(&ctx.svc.sandbox_artifact_locks, &id)
                .await;
        let gate = ctx.svc.lock_sandbox_cgroups(&id).await;
        let cancel = ctx.svc.artifact_work_cancel.clone();
        let req: BoxRpc<'_> = if is_clone {
            Box::pin(ctx.clone_attempt())
        } else {
            Box::pin(async { ctx.discard().await.map(drop) })
        };
        let err = prove_blocked_until_released(
            gate,
            req,
            move || lock.try_lock().is_err(),
            move || cancel.cancel(),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
    }
}

/// Pins mutual exclusion between `DiscardAttemptDisk` and both `PrepareSandbox`
/// and `LaunchSandbox` at both locking layers:
/// - outer claims: `claim_sandbox_mutation` (`attempt_discard.rs:148`,
///   `filesystem_work.rs:85`, `service.rs:652-664`) vs `wait_for_sandbox_work`
///   (`launch_prepare.rs:311, 885`, `service.rs:700-713`);
/// - inner cgroup gate: `lock_sandbox_cgroups` write lock
///   (`attempt_discard.rs:150`, `service.rs:594-599`) vs
///   `lock_sandbox_vm_cgroup_launch` read lock (`launch_prepare.rs:67, 379`,
///   `service.rs:601-615`).
#[tokio::test]
async fn exclusivity_discard_and_prepare_or_launch() {
    let (_rt, paths) = installed_runtime();
    let id = SandboxId::new().to_string();
    let ctx = TestCtx::new(id.clone(), paths, true, true).await;

    // Outer layer (work -> discard): active work claim rejects discard fast.
    {
        let _work = ctx.svc.wait_for_sandbox_work(&id).await.unwrap();
        assert_eq!(ctx.discard().await.unwrap_err().code(), Code::Unavailable);
    }

    // Outer layer (discard -> prepare & launch): exclusive mutation claim
    // blocks both handlers before they acquire lifecycle permits.
    let ops = || -> [(LifecycleMethod, BoxRpc<'_>, bool); 2] {
        [
            (
                LifecycleMethod::PrepareSandbox,
                Box::pin(ctx.prepare(None)),
                false,
            ),
            (LifecycleMethod::LaunchSandbox, Box::pin(ctx.launch()), true),
        ]
    };
    for (method, mut fut, _) in ops() {
        let mutation = ctx.svc.claim_sandbox_mutation(&id).unwrap();
        tokio::time::timeout(HOLD_WINDOW, fut.as_mut())
            .await
            .unwrap_err();
        assert_eq!(ctx.svc.lifecycle_limiter.snapshot(method), (0, 0));
        drop(mutation);
        let err = tokio::time::timeout(Duration::from_secs(10), fut)
            .await
            .unwrap()
            .unwrap_err();
        assert_ne!(err.code(), Code::Unavailable, "{err:?}");
    }

    // Inner layer (prepare/launch -> discard): read lock parks DiscardAttemptDisk.
    let artifacts =
        NodeManagerService::sandbox_cgroup_family_lock(&ctx.svc.sandbox_artifact_locks, &id).await;
    let vm_guard = ctx.svc.lock_sandbox_vm_cgroup_launch(&id).await;
    let cancel = ctx.svc.artifact_work_cancel.clone();
    let err = prove_blocked_until_released(
        vm_guard,
        Box::pin(ctx.discard()),
        move || artifacts.try_lock().is_err(),
        move || cancel.cancel(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::Cancelled, "{err:?}");

    // Inner layer (discard -> prepare & launch): write lock parks each handler
    // right after its lifecycle permit.
    for (method, req, expect_cancelled) in ops() {
        let gate = ctx.svc.lock_sandbox_cgroups(&id).await;
        let limiter = ctx.svc.lifecycle_limiter.clone();
        let err =
            prove_blocked_until_released(gate, req, move || limiter.snapshot(method).0 == 1, || {})
                .await
                .unwrap_err();
        if expect_cancelled {
            assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        } else {
            assert_ne!(err.code(), Code::Unavailable, "{err:?}");
        }
    }
    assert_eq!(ctx.calls.load(Ordering::SeqCst), 0);
}

/// Pins coordinator requirement (a) for the attempt-disk gate: when
/// `attempt_disk_gate` is closed, both `PrepareSandbox`
/// (`launch_prepare.rs:898-899, 929-930`) and `LaunchSandbox`
/// (`launch_prepare.rs:331-332, 386-387`) carrying `launch_disk_source` are
/// refused (`FailedPrecondition`), never silently treated as plain `instance/`
/// launches.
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
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::Ordering;

    use nix::mount::{MntFlags, MsFlags, mount, umount2};
    use nix::sched::{CloneFlags, unshare};
    use pplx_space_execution_spec::RuntimeKind;
    use pplx_space_host_layout::paths;
    use pplx_space_sandbox_model::SandboxId;
    use tonic::Code;

    use super::{ATTEMPT, TestCtx};
    use crate::proto::{AttemptDiskState, InspectAttemptDiskRequest};
    use crate::service::artifact_fs::{self, btrfs};
    use crate::service::commit_exchange::{FileIdentity, commit_in, file_identity, jail_rootfs_at};
    use crate::service::launch_source::AttemptDisk;
    use crate::service::tests::service_tests::root_request;
    use crate::service::{CACHE_DIR, RUN_DIR, trusted_paths};

    const ROOTFS: &str = "rootfs.ext4";

    /// Runs `body` inside a private mount namespace where `/space/cache` is
    /// bind-mounted from a disposable tempdir under `SPACE_NODEMGR_TEST_BTRFS_DIR`
    /// and `/space/run` lives on a private tmpfs. Skips when unset, mirroring
    /// `service::attempt_discard::tests`.
    fn run_in_btrfs_namespace<F, Fut>(body: F)
    where
        F: FnOnce(NamespaceHarness) -> Fut + Send,
        Fut: std::future::Future<Output = ()>,
    {
        let Some(btrfs_root) = std::env::var_os("SPACE_NODEMGR_TEST_BTRFS_DIR") else {
            eprintln!("not opted in: set SPACE_NODEMGR_TEST_BTRFS_DIR to a disposable btrfs dir");
            return;
        };
        assert!(
            nix::unistd::geteuid().is_root(),
            "privileged tests require root"
        );
        let cache_temp = tempfile::tempdir_in(btrfs_root).unwrap();
        let cache_backing = cache_temp.path().canonicalize().unwrap();

        let result = std::thread::scope(|s| {
            s.spawn(move || {
                enter_private_space_namespace(&cache_backing);
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let harness = NamespaceHarness::new().await;
                        body(harness).await;
                    });
            })
            .join()
        });
        drop(cache_temp);
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    }

    fn enter_private_space_namespace(cache_backing: &Path) {
        let bind = |s: &Path, d: &Path| {
            mount(Some(s), d, None::<&str>, MsFlags::MS_BIND, None::<&str>).unwrap();
        };
        unshare(CloneFlags::CLONE_NEWNS).unwrap();
        let none: Option<&str> = None;
        mount(none, "/", none, MsFlags::MS_REC | MsFlags::MS_PRIVATE, none).unwrap();
        // Stage outside `/space` before overmounting `/space` so `SPACE_NODEMGR_TEST_BTRFS_DIR`
        // works even when it lives under `/space/cache` (as in `with-nocow-test-filesystem.sh`).
        let stage = tempfile::tempdir().unwrap();
        bind(cache_backing, stage.path());
        let _ = fs::create_dir("/space");
        let tmpfs_flags = MsFlags::MS_NOSUID | MsFlags::MS_NODEV;
        mount(
            Some("tmpfs"),
            "/space",
            Some("tmpfs"),
            tmpfs_flags,
            Some("mode=0755"),
        )
        .unwrap();
        fs::create_dir("/space/cache").unwrap();
        fs::create_dir("/space/run").unwrap();
        bind(stage.path(), Path::new("/space/cache"));
        umount2(stage.path(), MntFlags::MNT_DETACH).unwrap();
        drop(stage);
        for dir in [
            CACHE_DIR,
            "/space/cache/firecracker/jails/firecracker",
            RUN_DIR,
        ] {
            fs::create_dir_all(dir).unwrap();
        }
    }

    /// Builds `RuntimePaths` under `/space/cache`; when `populate` is true,
    /// installs fake Firecracker/jailer/kernel files so `launch_sandbox`'s
    /// kernel `hard_link` stays on the btrfs mount.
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

    struct NamespaceHarness {
        ctx: TestCtx,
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
            let id = SandboxId::new().to_string();
            let disk = AttemptDisk::parse(&id, ATTEMPT).unwrap();

            let sandbox_dir = PathBuf::from(disk.sandbox_dir());
            fs::create_dir_all(&sandbox_dir).unwrap();
            let sb = trusted_paths::open_directory(&sandbox_dir).unwrap();
            btrfs::create(&sb, "instance".as_ref()).unwrap();
            fs::write(sandbox_dir.join("instance").join(ROOTFS), b"E0").unwrap();
            fs::create_dir(sandbox_dir.join("snapshots")).unwrap();

            let ctx = TestCtx::new(id, runtime_paths, true, false).await;
            Self {
                ctx,
                disk,
                runtime_root,
            }
        }

        async fn restarted(&self) -> TestCtx {
            let paths = runtime_paths_in(&self.runtime_root, false);
            TestCtx::new(self.ctx.id.clone(), paths, true, false).await
        }

        fn instance_rootfs(&self) -> PathBuf {
            PathBuf::from(self.disk.sandbox_dir())
                .join("instance")
                .join(ROOTFS)
        }

        fn instance_identity(&self) -> FileIdentity {
            let dir =
                trusted_paths::open_directory(self.instance_rootfs().parent().unwrap()).unwrap();
            file_identity(&dir, ROOTFS).unwrap().unwrap()
        }

        fn clone_rootfs(&self) -> PathBuf {
            PathBuf::from(self.disk.clone_dir()).join(ROOTFS)
        }

        fn jail_root(&self) -> PathBuf {
            paths::jail_root(&self.ctx.id)
        }

        /// Clones `instance/` to the attempt disk, writes `E1`, stages
        /// `vm-config.json`, and runs `LaunchSandbox` through real jail
        /// bind-mounting (`launch_prepare.rs:569-578`). The fake supervisor
        /// fails so no VM runs while the jail stays bound. `vm-config.json` is
        /// staged directly because `PrepareSandbox` with `launch_disk_source`
        /// currently fails at `launch_prepare.rs:965`
        /// (`prepared_rootfs/files.rs:28` rejects non-`instance` dir names).
        async fn clone_and_bind_jail(&self) {
            self.ctx.clone_attempt().await.unwrap();
            fs::write(self.clone_rootfs(), b"E1").unwrap();
            let run_dir = PathBuf::from(RUN_DIR).join(&self.ctx.id);
            fs::create_dir_all(&run_dir).unwrap();
            fs::write(run_dir.join("vm-config.json"), b"{}").unwrap();
            let err = self.ctx.launch().await.unwrap_err();
            assert_eq!(err.code(), Code::Internal, "{err:?}");
            assert!(
                err.message().contains("simulated supervisor failure"),
                "{err:?}"
            );
            assert_eq!(self.ctx.calls.load(Ordering::SeqCst), 1);
            assert!(jail_rootfs_at(&self.jail_root()).unwrap().is_some());
        }

        fn teardown_jail(&self) {
            umount2(&self.jail_root().join(ROOTFS), MntFlags::MNT_DETACH).unwrap();
            fs::remove_dir_all(self.jail_root().parent().unwrap()).unwrap();
            assert!(jail_rootfs_at(&self.jail_root()).unwrap().is_none());
        }
    }

    /// Pins bound-jail discard refusal (`attempt_discard.rs:71-72, 124-126`)
    /// and survival across node-manager restart: once `LaunchSandbox` binds the
    /// attempt clone into the jail (`launch_prepare.rs:569-578`), even with no
    /// live VM, `DiscardAttemptDisk` refuses (`FailedPrecondition` /
    /// `PENDING_BOOTED`) on both the original and a fresh `NodeManagerService`
    /// instance, keeping the clone intact. After jail teardown with no VM,
    /// discard succeeds.
    #[test]
    fn bound_jail_refuses_discard_across_restart_then_teardown_allows_discard() {
        run_in_btrfs_namespace(|h| async move {
            h.clone_and_bind_jail().await;
            let restarted = h.restarted().await;

            for ctx in [&h.ctx, &restarted] {
                let err = ctx.discard().await.unwrap_err();
                assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
                assert!(err.message().contains("PENDING_BOOTED"), "{err:?}");
                assert_eq!(fs::read(h.clone_rootfs()).unwrap(), b"E1");
            }

            h.teardown_jail();
            assert!(restarted.discard().await.unwrap());
            assert!(!Path::new(&h.disk.clone_dir()).exists());
            assert_eq!(fs::read(h.instance_rootfs()).unwrap(), b"E0");
        });
    }

    /// Pins the create-to-prepare window (`launch_prepare.rs:936`,
    /// `launch_source.rs:282-297`) plus coordinator requirements (a) no
    /// fallback to `instance/` and (b) no stale owner (`launch_prepare.rs:572`,
    /// `launch_source.rs:256-278`): discarding an attempt after
    /// `CreateBtrfsSnapshot` and before `PrepareSandbox` makes delayed or
    /// replayed `PrepareSandbox` and `LaunchSandbox` fail closed (`NotFound`)
    /// without binding `instance/rootfs.ext4`, mutating `instance/`, or
    /// spawning a VM.
    #[test]
    fn discard_before_prepare_fails_closed_for_prepare_and_launch_without_instance_fallback() {
        run_in_btrfs_namespace(|h| async move {
            let instance_before = h.instance_identity();
            h.ctx.clone_attempt().await.unwrap();
            assert!(h.ctx.discard().await.unwrap());
            assert!(!Path::new(&h.disk.clone_dir()).exists());

            // Delayed/replayed PrepareSandbox fails closed at `resolve_clone_dir`
            // (`launch_prepare.rs:936`) with no jail or run dir created.
            let p_err = h.ctx.prepare(Some("{}".into())).await.unwrap_err();
            assert_eq!(p_err.code(), Code::NotFound, "{p_err:?}");
            assert!(!h.jail_root().exists());
            assert!(!PathBuf::from(RUN_DIR).join(&h.ctx.id).exists());
            assert_eq!(fs::read(h.instance_rootfs()).unwrap(), b"E0");
            assert_eq!(h.instance_identity(), instance_before);

            // Delayed/replayed LaunchSandbox fails closed at `open_clone_rootfs`
            // (`launch_prepare.rs:572`) without falling back to `instance/` or
            // spawning a VM. Production creates an empty `jail_root` directory
            // at `launch_prepare.rs:541` before line 572 fails; pin it here as
            // known harmless residue with nothing created or bound inside.
            let l_err = h.ctx.launch().await.unwrap_err();
            assert_eq!(l_err.code(), Code::NotFound, "{l_err:?}");
            assert!(h.jail_root().is_dir());
            assert_eq!(fs::read_dir(h.jail_root()).unwrap().count(), 0);
            assert!(jail_rootfs_at(&h.jail_root()).unwrap().is_none());
            assert_eq!(h.ctx.calls.load(Ordering::SeqCst), 0);
            assert_eq!(fs::read(h.instance_rootfs()).unwrap(), b"E0");
            assert_eq!(h.instance_identity(), instance_before);
        });
    }

    /// Pins the inspect-to-discard race (`attempt_discard.rs:37-60`): if a
    /// commit exchange (`commit_exchange.rs:66-92, 425`) lands after
    /// `InspectAttemptDisk` reported `Pending` and before `DiscardAttemptDisk`,
    /// discard refuses (`FailedPrecondition` with `COMMITTED`) and deletes
    /// neither the committed `instance/` nor the displaced origin snapshot.
    #[test]
    fn inspect_to_discard_race_with_intervening_commit_refuses_discard_and_preserves_disk() {
        run_in_btrfs_namespace(|h| async move {
            h.clone_and_bind_jail().await;

            let inspect = || async {
                h.ctx
                    .svc
                    .inspect_attempt_disk(root_request(InspectAttemptDiskRequest {
                        sandbox_id: h.ctx.id.clone(),
                        attempt_id: ATTEMPT.into(),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .state()
            };
            assert_eq!(inspect().await, AttemptDiskState::Pending);

            // Execute the real btrfs commit exchange (`commit_exchange.rs:425`)
            // using the jail rootfs bound above; `CommitAttemptDisk` additionally
            // requires a live Firecracker PID in the VM cgroup (`commit_exchange.rs:420`).
            let sandbox = trusted_paths::open_directory(Path::new(&h.disk.sandbox_dir())).unwrap();
            let booted = jail_rootfs_at(&h.jail_root()).unwrap();
            assert!(!commit_in(&sandbox, &h.disk, booted).unwrap());
            assert_eq!(inspect().await, AttemptDiskState::Committed);
            let committed_identity = h.instance_identity();
            assert_eq!(fs::read(h.instance_rootfs()).unwrap(), b"E1");

            // Even after jail teardown, Discard refuses with COMMITTED and
            // preserves both committed `instance/` and displaced origin `E0`.
            h.teardown_jail();
            let err = h.ctx.discard().await.unwrap_err();
            assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
            assert!(
                err.message().contains("COMMITTED"),
                "expected COMMITTED: {err:?}"
            );
            assert_eq!(fs::read(h.instance_rootfs()).unwrap(), b"E1");
            assert_eq!(h.instance_identity(), committed_identity);
            assert_eq!(fs::read(h.clone_rootfs()).unwrap(), b"E0");
        });
    }
}
