use super::{
    DrainWriters, ReconcilerRuntimeError, Supervision, TerminatorBackend, TerminatorKind,
    build_if_enabled, ensure_drain_v2_has_its_loop, orphaned_nodes_drains_gone_workers,
    supervise_reconcilers,
};
use std::future::Future;
use tokio::task::JoinError;
use tokio_util::sync::CancellationToken;

type SupervisedSet = tokio::task::JoinSet<Result<(), JoinError>>;

#[test]
fn disabled_reconciler_does_not_initialize_optional_dependencies() {
    let result: Result<Option<()>, &'static str> =
        build_if_enabled(false, || Err("optional dependency was initialized"));

    assert_eq!(result, Ok(None));
}

/// Spawn `fut` as its own task and wrap it into `set` the same way
/// `run_reconcilers` does — preserving the task's join result so a panic is
/// distinguishable from a clean return.
fn spawn_wrapped<F>(set: &mut SupervisedSet, fut: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    set.spawn(tokio::spawn(fut));
}

/// The shutdown token firing is a normal stop even while tasks run.
#[tokio::test]
async fn supervise_returns_shutdown_when_token_cancelled() {
    let mut set = SupervisedSet::new();
    spawn_wrapped(&mut set, std::future::pending::<()>());
    let token = CancellationToken::new();
    token.cancel();
    assert_eq!(
        supervise_reconcilers(&mut set, &token).await,
        Supervision::Shutdown
    );
}

/// A clean return (how a disabled reconciler exits) is NOT fatal: it's
/// drained and supervision keeps watching, so it stays pending (not
/// `TaskExited`) until shutdown. Deterministic: the clean task is driven to
/// completion first, then a single poll must be `Pending` — if the clean
/// return regressed to fatal, that poll would resolve to `TaskExited`.
#[tokio::test]
async fn supervise_ignores_clean_task_return() {
    let mut set = SupervisedSet::new();
    // Disabled reconciler: signals on `done_tx` as its final statement, then
    // returns. `yield_now()` is not a completion guarantee (the scheduler may
    // repoll the yielding task without running the spawned one to the end), so
    // gate on the signal instead: the receiver below cannot wake until the
    // task has executed the send and returned, so by the time `done_rx`
    // resolves on the current-thread test runtime the task is complete and
    // `join_next` observes it on the first poll.
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    spawn_wrapped(&mut set, async move {
        let _ = done_tx.send(());
    });
    done_rx
        .await
        .expect("clean task must signal completion before returning");

    let token = CancellationToken::new(); // NOT cancelled yet
    let fut = supervise_reconcilers(&mut set, &token);
    tokio::pin!(fut);
    // The clean return is drained (`continue`) and the (now empty) set leaves
    // supervision awaiting shutdown — pending, not a fatal `TaskExited`.
    assert!(futures_util::poll!(fut.as_mut()).is_pending());
    // Once shutdown fires it resolves to a normal stop.
    token.cancel();
    assert_eq!(fut.await, Supervision::Shutdown);
}

/// A panicking task is fatal.
#[tokio::test]
async fn supervise_returns_task_exited_when_a_task_panics() {
    let mut set = SupervisedSet::new();
    spawn_wrapped(&mut set, async { panic!("reconciler blew up") });
    let token = CancellationToken::new();
    assert_eq!(
        supervise_reconcilers(&mut set, &token).await,
        Supervision::TaskExited
    );
}

/// An empty set has nothing to supervise — a normal stop once shutdown fires.
#[tokio::test]
async fn supervise_returns_shutdown_when_set_empty() {
    let mut set = SupervisedSet::new();
    let token = CancellationToken::new();
    token.cancel();
    assert_eq!(
        supervise_reconcilers(&mut set, &token).await,
        Supervision::Shutdown
    );
}

#[test]
fn terminator_kind_accepts_canonical_names_and_defaults_to_aws() {
    assert_eq!(TerminatorKind::parse(None).unwrap(), TerminatorKind::Aws);
    assert_eq!(
        TerminatorKind::parse(Some("")).unwrap(),
        TerminatorKind::Aws
    );
    assert_eq!(
        TerminatorKind::parse(Some(" aws ")).unwrap(),
        TerminatorKind::Aws
    );
    assert_eq!(
        TerminatorKind::parse(Some("kube-delete")).unwrap(),
        TerminatorKind::KubeDelete
    );
    assert_eq!(
        TerminatorKind::parse(Some("noop")).unwrap(),
        TerminatorKind::Noop
    );
}

/// A typo must not silently select real instance termination.
#[test]
fn terminator_kind_rejects_unrecognized_value() {
    let err = TerminatorKind::parse(Some("kube_delete")).unwrap_err();
    assert!(matches!(
        err,
        ReconcilerRuntimeError::InvalidTerminatorKind(ref value) if value == "kube_delete"
    ));
}

/// New v2 drains are admitted only with the node drain running; off,
/// nothing is refused.
#[test]
fn the_drain_v2_runs_only_with_the_node_drain() {
    let mut env = pplx_space_test_env::TestEnv::default();
    for (flag, node_drain, runs) in [
        (None, false, true),
        (Some("false"), false, true),
        (Some("true"), false, false),
        (Some("true"), true, true),
    ] {
        match flag {
            Some(flag) => env.set(
                pplx_space_control_plane::controllers::DrainV2Switch::ENV,
                flag,
            ),
            None => env.remove(pplx_space_control_plane::controllers::DrainV2Switch::ENV),
        }
        let got = ensure_drain_v2_has_its_loop(&env, node_drain);
        let case = format!("{flag:?} node_drain={node_drain}");
        if runs {
            assert!(got.is_ok(), "{case}");
        } else {
            assert!(
                matches!(got, Err(ReconcilerRuntimeError::DrainV2NeedsNodeDrain)),
                "{case}"
            );
        }
    }
}

/// The drain v2 switch picks the drain writers: v1's, its node-drain loop
/// and the drained-node terminator, only with it off; on, the v2 loop alone.
#[test]
fn drain_writers_follow_the_drain_v2_switch() {
    let mut env = pplx_space_test_env::TestEnv::default();
    for (flag, runs_v1) in [
        (None, true),
        (Some("false"), true),
        (Some("0"), true),
        (Some("true"), false),
        (Some("1"), false),
    ] {
        match flag {
            Some(flag) => env.set(
                pplx_space_control_plane::controllers::DrainV2Switch::ENV,
                flag,
            ),
            None => env.remove(pplx_space_control_plane::controllers::DrainV2Switch::ENV),
        }
        assert_eq!(
            DrainWriters::from_environment(&env).runs_v1(),
            runs_v1,
            "{flag:?}"
        );
    }
}

/// Each terminator kind loads its own backend, and only `aws` loads the
/// AWS config, so a cluster that runs another terminator never initializes
/// the AWS SDK for it.
#[tokio::test]
async fn each_terminator_kind_loads_its_backend() {
    for name in ["aws", "kube-delete", "noop"] {
        let kind = TerminatorKind::parse(Some(name)).unwrap();
        let loaded = std::cell::Cell::new(false);
        let backend = TerminatorBackend::load_with(kind, || async {
            loaded.set(true);
            aws_config::SdkConfig::builder().build()
        })
        .await;
        let backend = match backend {
            TerminatorBackend::Aws(_) => "aws",
            TerminatorBackend::KubeDelete => "kube-delete",
            TerminatorBackend::Noop => "noop",
        };
        assert_eq!(backend, name);
        assert_eq!(loaded.get(), name == "aws", "{name}");
    }
}

/// The v2 loop terminates a node only through EC2: the `aws` backend's
/// authority is EC2 and Auto Scaling, every other backend's refuses.
#[test]
fn the_v2_loop_terminates_only_through_ec2() {
    use crate::node_drain::v2::V2Terminator;
    for (case, backend, terminates) in [
        (
            "aws",
            TerminatorBackend::Aws(Box::new(aws_config::SdkConfig::builder().build())),
            true,
        ),
        ("kube-delete", TerminatorBackend::KubeDelete, false),
        ("noop", TerminatorBackend::Noop, false),
    ] {
        let terminator = backend.v2_terminator();
        assert_eq!(
            matches!(terminator, V2Terminator::Ec2 { .. }),
            terminates,
            "{case}"
        );
    }
}

/// `orphaned_nodes` hands non-empty gone workers into a `drain_engine IS NULL`
/// forced drain only when v1 drain writers run (`SPACE_DRAIN_V2_ENABLED` off),
/// `SPACE_ORPHANED_NODES_FORCED_DRAIN_ENABLED` is explicitly enabled, and
/// `drained_node_terminator` is enabled on the `aws` backend.
#[test]
fn orphaned_nodes_drain_handoff_requires_v1_writers_flag_and_aws_drained_terminator() {
    use DrainWriters::{V1AndV2, V2Only};
    use TerminatorKind::{Aws, KubeDelete, Noop};
    for (writers, forced_flag, terminator_enabled, kind, expected) in [
        (V1AndV2, false, true, Aws, false),
        (V1AndV2, true, true, Aws, true),
        (V2Only, true, true, Aws, false),
        (V1AndV2, true, false, Aws, false),
        (V1AndV2, true, true, KubeDelete, false),
        (V1AndV2, true, true, Noop, false),
    ] {
        assert_eq!(
            orphaned_nodes_drains_gone_workers(writers, forced_flag, terminator_enabled, kind),
            expected,
            "writers={writers:?} forced={forced_flag} terminator_enabled={terminator_enabled} kind={kind:?}"
        );
    }
}
