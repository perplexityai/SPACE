use super::*;
use crate::node_state_sync::tests::RecordingNodeStatusDirtySink;
use crate::service::tests::service_tests::{root_request, service_for_unit_tests};
use pplx_space_cpu_arch::Arch;
use pplx_space_host_layout::identities::users;
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_node_runtime_core::runtime_inventory::ExecutionSelectionMode;
use pplx_space_uds_peer_auth::PeerIdentity;

const BOTH: &str = "e0,fc-1.17.0-linux-6.1.155,legacy";
/// Each test holding the inventory refresh lock waits out this bound. It
/// stays above the 100 ms an earlier application gets to start before a
/// later one, so the earlier one is still checking when the later enforces.
const TEST_USABILITY_BUDGET: std::time::Duration = std::time::Duration::from_millis(250);

fn catalog() -> Vec<CompiledEnvironment> {
    CompiledEnvironment::for_architecture(Arch::X86_64).unwrap()
}

fn reference(name: &str) -> EnvironmentReference {
    catalog()
        .iter()
        .find(|entry| entry.name() == name)
        .unwrap()
        .definition()
        .reference()
}

fn e0() -> EnvironmentReference {
    reference("e0")
}

fn e1() -> EnvironmentReference {
    reference("fc-1.17.0-linux-6.1.155")
}

fn startup(allowed: &str) -> ExecutionPolicy {
    ExecutionPolicy::parse(Some(allowed), None, &catalog()).unwrap()
}

fn wire(
    generation: u64,
    default: Option<EnvironmentReference>,
    executing: &[EnvironmentReference],
    legacy_unbound_allowed: Option<bool>,
) -> crate::proto::ClusterExecutionPolicy {
    crate::proto::ClusterExecutionPolicy {
        generation,
        default_environment_reference: default.map(|reference| reference.to_string()),
        executing_environment_references: executing.iter().map(ToString::to_string).collect(),
        legacy_unbound_allowed,
        upgrade_on_restore_enabled: None,
    }
}

fn apply_request(
    policy: Option<crate::proto::ClusterExecutionPolicy>,
) -> Request<ApplyExecutionPolicyRequest> {
    root_request(ApplyExecutionPolicyRequest { policy })
}

/// A test service enforcing `allowed` at startup, with its policy record in a
/// directory the test owns, its default checks bounded by
/// `TEST_USABILITY_BUDGET` and its node-status marks counted.
async fn policy_service(
    allowed: &str,
) -> (
    tempfile::TempDir,
    NodeManagerService,
    Arc<RecordingNodeStatusDirtySink>,
) {
    let root = tempfile::tempdir().unwrap();
    let mut service = service_for_unit_tests().await;
    let marks = Arc::new(RecordingNodeStatusDirtySink::default());
    service.pool = crate::slot_pool::NetworkPool::open_in_memory_with_node_status_sink_for_test(
        crate::slot_pool::NetworkPoolConfig::new(1),
        marks.clone(),
    );
    service.execution_policy = Arc::new(
        ExecutionPolicyState::load(startup(allowed), root.path().join("execution-policy.json"))
            .with_usability_budget(TEST_USABILITY_BUDGET),
    );
    marks.take();
    (root, service, marks)
}

fn allowed(policy: &ExecutionPolicy) -> Vec<EnvironmentReference> {
    policy.allowed_references().collect()
}

#[tokio::test]
async fn only_root_and_node_ctl_apply_policy() {
    let (_root, service, _) = policy_service(BOTH).await;
    let request = |peer: Option<(u32, u32)>| {
        let mut request = Request::new(ApplyExecutionPolicyRequest { policy: None });
        if let Some((uid, gid)) = peer {
            request
                .extensions_mut()
                .insert(PeerIdentity::new(uid, gid, None));
        }
        request
    };
    assert_eq!(
        service
            .apply_execution_policy(request(None))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    for peer in [
        (
            users::SPACE_SBXMGR.uid,
            users::SPACE_SBXMGR.primary_group.gid,
        ),
        (
            users::SPACE_NODEAPI.uid,
            users::SPACE_NODEAPI.primary_group.gid,
        ),
    ] {
        assert_eq!(
            service
                .apply_execution_policy(request(Some(peer)))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
    }
    service
        .apply_execution_policy(request(Some((
            users::SPACE_NODECTL.uid,
            users::SPACE_NODECTL.primary_group.gid,
        ))))
        .await
        .unwrap();
    service
        .apply_execution_policy(apply_request(None))
        .await
        .unwrap();
}

#[tokio::test]
async fn uninstalled_cluster_default_is_refused_and_reported() {
    // No environment is installed under the test service's vacant roots.
    let (_root, service, marks) = policy_service(BOTH).await;
    let response = service
        .apply_execution_policy(apply_request(Some(wire(
            3,
            Some(e1()),
            &[e0(), e1()],
            None,
        ))))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.default_outcome(),
        crate::proto::ClusterDefaultOutcome::Unusable
    );
    let enforced =
        ExecutionPolicyObservation::try_from(response.enforced.as_ref().unwrap()).unwrap();
    assert_eq!(enforced.default_environment_reference(), Some(e0()));
    assert_eq!(enforced.applied_generation(), Some(3));
    let policy = service.execution_policy();
    assert_eq!(policy.default_reference(), Some(e0()));
    assert_eq!(allowed(&policy), vec![e0(), e1()]);
    assert_eq!(marks.take(), 1, "the applied generation is republished");

    // With E0 removed as well, the node has no default: unbound new work is
    // refused rather than run on E0 or on an unverified E1.
    let response = service
        .apply_execution_policy(apply_request(Some(wire(4, Some(e1()), &[e1()], None))))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.default_outcome(),
        crate::proto::ClusterDefaultOutcome::Unusable
    );
    assert_eq!(service.execution_policy().default_reference(), None);
    let error = service
        .allowed_definition(None, ExecutionSelectionMode::NewColdBoot)
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("cluster policy"), "{error}");
}

#[tokio::test]
async fn cluster_policy_narrows_admission_and_never_widens_it() {
    let (_root, service, _) = policy_service(BOTH).await;
    service
        .allowed_definition(Some(e1()), ExecutionSelectionMode::NewColdBoot)
        .unwrap();
    // Blocking E1: the cluster default is E0, which every executing set keeps.
    let response = service
        .apply_execution_policy(apply_request(Some(wire(
            5,
            Some(e0()),
            &[e0()],
            Some(false),
        ))))
        .await
        .unwrap()
        .into_inner();
    // E0 isn't installed here either, so it's refused, but it stays the
    // configured default and keeps executing.
    assert_eq!(service.execution_policy().default_reference(), Some(e0()));
    assert_eq!(
        response.default_outcome(),
        crate::proto::ClusterDefaultOutcome::Unusable
    );
    let error = service
        .allowed_definition(Some(e1()), ExecutionSelectionMode::NewColdBoot)
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(!service.execution_policy().legacy_unbound_allowed());

    // A node allowing only E0 can't be widened to E1.
    let (_root, narrow, _) = policy_service("e0").await;
    let response = narrow
        .apply_execution_policy(apply_request(Some(wire(
            6,
            Some(e1()),
            &[e0(), e1()],
            Some(true),
        ))))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.default_outcome(),
        crate::proto::ClusterDefaultOutcome::NotAllowed
    );
    let policy = narrow.execution_policy();
    assert_eq!(allowed(&policy), vec![e0()]);
    assert_eq!(policy.default_reference(), Some(e0()));
    assert!(!policy.legacy_unbound_allowed(), "legacy is never granted");
    narrow
        .allowed_definition(Some(e1()), ExecutionSelectionMode::NewColdBoot)
        .unwrap_err();
}

#[tokio::test]
async fn applied_policy_survives_restart_and_absence_restores_startup_settings() {
    let (root, service, marks) = policy_service(BOTH).await;
    let record = root.path().join("execution-policy.json");
    service
        .apply_execution_policy(apply_request(Some(wire(
            8,
            Some(e1()),
            &[e1()],
            Some(false),
        ))))
        .await
        .unwrap();
    assert!(record.exists());
    marks.take();
    // An unchanged policy is neither republished nor rewritten: remove the
    // record and it stays removed.
    std::fs::remove_file(&record).unwrap();
    service
        .apply_execution_policy(apply_request(Some(wire(
            8,
            Some(e1()),
            &[e1()],
            Some(false),
        ))))
        .await
        .unwrap();
    assert_eq!(marks.take(), 0);
    assert!(!record.exists(), "the unchanged record was rewritten");
    // A changed generation is persisted again.
    service
        .apply_execution_policy(apply_request(Some(wire(
            9,
            Some(e1()),
            &[e1()],
            Some(false),
        ))))
        .await
        .unwrap();
    assert_eq!(marks.take(), 1);

    let restarted = ExecutionPolicyState::load(startup(BOTH), record.clone());
    let policy = restarted.effective();
    assert_eq!(policy.applied_generation(), Some(9));
    assert_eq!(allowed(&policy), vec![e1()]);
    assert!(!policy.legacy_unbound_allowed());
    assert_eq!(
        policy.default_reference(),
        None,
        "a default refused before the restart stays refused"
    );
    // The record is re-narrowed against the new process's startup settings.
    let tightened = ExecutionPolicyState::load(startup("e0,legacy"), record.clone());
    assert_eq!(allowed(&tightened.effective()), Vec::new());
    assert_eq!(tightened.effective().default_reference(), None);

    // The cluster stopped serving a policy: back to the startup settings,
    // for this process and the next.
    let response = service
        .apply_execution_policy(apply_request(None))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.default_outcome(),
        crate::proto::ClusterDefaultOutcome::Unset
    );
    let enforced =
        ExecutionPolicyObservation::try_from(response.enforced.as_ref().unwrap()).unwrap();
    assert_eq!(enforced.schema_version(), EXECUTION_POLICY_SCHEMA_VERSION);
    assert_eq!(enforced.applied_generation(), None);
    assert_eq!(service.execution_policy().applied_generation(), None);
    assert_eq!(allowed(&service.execution_policy()), vec![e0(), e1()]);
    assert_eq!(marks.take(), 1);
    assert!(!record.exists());
    let restarted = ExecutionPolicyState::load(startup(BOTH), record);
    assert_eq!(restarted.effective().applied_generation(), None);
}

#[test]
fn verified_default_is_adopted_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("execution-policy.json");
    let record = PolicyRecord {
        schema_version: RECORD_SCHEMA_VERSION,
        cluster: ClusterExecutionPolicy {
            generation: 2,
            default: Some(ClusterDefault::Environment(e1())),
            executing: [e0(), e1()].into(),
            legacy_unbound_allowed: None,
        },
        default_verified: true,
    };
    write_record(&path, Some(&record)).unwrap();
    let state = ExecutionPolicyState::load(startup(BOTH), path);
    let policy = state.effective();
    assert_eq!(policy.default_reference(), Some(e1()));
    assert_eq!(allowed(&policy), vec![e0(), e1()]);
    assert!(policy.legacy_unbound_allowed());
    let observation = observation(&policy).unwrap();
    assert_eq!(
        observation.schema_version(),
        EXECUTION_POLICY_APPLIED_SCHEMA_VERSION
    );
    assert_eq!(observation.applied_generation(), Some(2));
}

fn assert_refuses_everything(policy: &ExecutionPolicy) {
    assert!(policy.cluster_policy_unreadable());
    assert_eq!(allowed(policy), Vec::new());
    assert_eq!(policy.default_reference(), None);
    assert!(!policy.legacy_unbound_allowed());
    assert_eq!(policy.applied_generation(), None);
    let published = observation(policy).unwrap();
    assert_eq!(
        published.schema_version(),
        EXECUTION_POLICY_APPLIED_SCHEMA_VERSION
    );
    assert!(published.cluster_policy_unreadable());
    assert_eq!(published.applied_generation(), None);
}

const RECORD_DAMAGE: [&[u8]; 3] = [
    b"{",
    br#"{"schema_version":2,"cluster":{"generation":1,"default":null,"executing":[],"legacy_unbound_allowed":null},"default_verified":false}"#,
    br#"{"schema_version":1,"cluster":{"generation":1,"default":null,"executing":[],"legacy_unbound_allowed":null},"default_verified":false,"extra":1}"#,
];

#[tokio::test]
async fn corrupt_record_admits_nothing_new_and_the_next_application_recovers() {
    let oversized = vec![b' '; MAX_RECORD_BYTES as usize + 1];
    for (index, contents) in RECORD_DAMAGE
        .iter()
        .copied()
        .chain([oversized.as_slice()])
        .enumerate()
    {
        for recovery in [None, Some(wire(4, Some(e0()), &[e0(), e1()], None))] {
            let (root, mut service, marks) = policy_service(BOTH).await;
            let path = root.path().join("execution-policy.json");
            std::fs::write(&path, contents).unwrap();
            service.execution_policy =
                Arc::new(ExecutionPolicyState::load(startup(BOTH), path.clone()));
            assert_refuses_everything(&service.execution_policy());
            for reference in [None, Some(e0()), Some(e1())] {
                let error = service
                    .allowed_definition(reference, ExecutionSelectionMode::NewColdBoot)
                    .unwrap_err();
                assert!(error.message().contains("admits no new work"), "{error}");
            }
            // node-ctl's publication says so, which old readers withhold as a
            // future schema and new ones read as no usable evidence.
            let (_fixture, paths) = crate::service::tests::service_tests::installed_runtime();
            let inventory = pplx_space_node_runtime_core::runtime_inventory::RuntimeInventory::discover(
                [pplx_space_node_runtime_core::runtime_inventory::RuntimeInstallationRoot::new(
                    pplx_space_execution_spec::RuntimeKind::Firecracker,
                    &paths.vendor,
                )],
                &paths.assets,
                &paths.kernels,
            )
            .unwrap();
            service.runtime_paths = paths;
            service.runtime_inventory.store(Some(Arc::new(inventory)));
            let report = service
                .get_execution_inventory(root_request(
                    crate::proto::GetExecutionInventoryRequest {},
                ))
                .await
                .unwrap()
                .into_inner();
            let published =
                ExecutionPolicyObservation::try_from(report.policy.as_ref().unwrap()).unwrap();
            assert!(published.cluster_policy_unreadable(), "case {index}");

            // The next application recovers, and replaces or removes the file
            // even when it carries no policy.
            let expected = recovery.is_some();
            service
                .apply_execution_policy(apply_request(recovery))
                .await
                .unwrap();
            assert_eq!(marks.take(), 1, "case {index}");
            let policy = service.execution_policy();
            assert!(!policy.cluster_policy_unreadable());
            assert_eq!(policy.applied_generation().is_some(), expected);
            assert_eq!(path.exists(), expected, "case {index}");
            let restarted = ExecutionPolicyState::load(startup(BOTH), path.clone());
            assert!(
                !restarted.effective().cluster_policy_unreadable(),
                "case {index}"
            );
            assert_eq!(
                restarted.effective().applied_generation().is_some(),
                expected
            );
        }
    }
}

#[tokio::test]
async fn a_slow_earlier_application_never_replaces_a_later_one() {
    let (_root, mut service, _) = policy_service(BOTH).await;
    let (_fixture, paths) = crate::service::tests::service_tests::installed_runtime();
    service.runtime_paths = paths;
    // The earlier application's default check stalls for its whole budget,
    // before it takes the record lock.
    let discovery = service
        .runtime_inventory_refresh_lock
        .clone()
        .lock_owned()
        .await;
    let earlier = {
        let service = service.clone();
        tokio::spawn(async move {
            service
                .apply_execution_policy(apply_request(Some(wire(
                    1,
                    Some(e1()),
                    &[e0(), e1()],
                    None,
                ))))
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    // The later one needs no check, so it enforces and persists first.
    service
        .apply_execution_policy(apply_request(Some(wire(2, None, &[], Some(false)))))
        .await
        .unwrap();
    assert_eq!(service.execution_policy().applied_generation(), Some(2));
    let earlier = earlier.await.unwrap().unwrap_err();
    assert_eq!(earlier.code(), tonic::Code::Aborted);
    drop(discovery);
    let policy = service.execution_policy();
    assert_eq!(
        policy.applied_generation(),
        Some(2),
        "the later policy stays"
    );
    assert!(!policy.legacy_unbound_allowed());
}

#[tokio::test]
async fn hung_record_write_still_lets_a_block_be_enforced() {
    let (root, service, marks) = policy_service(BOTH).await;
    // A previous application's write holds the record lock.
    let _writing = service
        .execution_policy
        .persisted
        .clone()
        .lock_owned()
        .await;
    let error = tokio::time::timeout(
        RECORD_LOCK_BUDGET + USABILITY_BUDGET + std::time::Duration::from_secs(1),
        service.apply_execution_policy(apply_request(Some(wire(5, Some(e0()), &[e0()], None)))),
    )
    .await
    .expect("the record lock wait is bounded")
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(
        allowed(&service.execution_policy()),
        vec![e0()],
        "the block holds"
    );
    assert_eq!(marks.take(), 1);
    assert!(!root.path().join("execution-policy.json").exists());
}

#[tokio::test]
async fn long_accepted_policy_survives_restart() {
    let (root, service, _) = policy_service(BOTH).await;
    let mut long = wire(3, Some(e0()), &[e0()], None);
    long.executing_environment_references
        .extend((0..2000).map(|index| format!("sha256:{index:064x}")));
    service
        .apply_execution_policy(apply_request(Some(long)))
        .await
        .unwrap();
    let path = root.path().join("execution-policy.json");
    assert!(std::fs::metadata(&path).unwrap().len() > 64 * 1024);
    let restarted = ExecutionPolicyState::load(startup(BOTH), path);
    assert!(!restarted.effective().cluster_policy_unreadable());
    assert_eq!(restarted.effective().applied_generation(), Some(3));
    assert_eq!(allowed(&restarted.effective()), vec![e0()]);
}

#[test]
fn record_a_restart_would_refuse_is_never_written() {
    // The guard compares against the limit it's given, so a small one stands
    // in for `MAX_RECORD_BYTES` without encoding an 8 MiB record.
    const MAX_BYTES: u64 = 4 * 1024;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("execution-policy.json");
    let executing = (0..MAX_BYTES / 64)
        .map(|index| format!("sha256:{index:064x}").parse().unwrap())
        .collect();
    let record = PolicyRecord {
        schema_version: RECORD_SCHEMA_VERSION,
        cluster: ClusterExecutionPolicy {
            generation: 1,
            default: None,
            executing,
            legacy_unbound_allowed: None,
        },
        default_verified: false,
    };
    let error = write_record_within(&path, Some(&record), MAX_BYTES).unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(!path.exists());
}

#[test]
fn linked_record_is_not_followed() {
    let root = tempfile::tempdir().unwrap();
    let elsewhere = root.path().join("elsewhere.json");
    let record = PolicyRecord {
        schema_version: RECORD_SCHEMA_VERSION,
        cluster: ClusterExecutionPolicy {
            generation: 6,
            default: Some(ClusterDefault::Environment(e0())),
            executing: [e0()].into(),
            legacy_unbound_allowed: Some(false),
        },
        default_verified: true,
    };
    write_record(&elsewhere, Some(&record)).unwrap();
    let path = root.path().join("execution-policy.json");
    std::os::unix::fs::symlink(&elsewhere, &path).unwrap();
    let state = ExecutionPolicyState::load(startup(BOTH), path.clone());
    assert_refuses_everything(&state.effective());
    // Removing the record removes the link, never its target.
    write_record(&path, None).unwrap();
    std::fs::symlink_metadata(&path).unwrap_err();
    assert!(elsewhere.exists());
}

#[tokio::test]
async fn no_policy_is_refused_for_what_it_names() {
    let (_root, service, _) = policy_service(BOTH).await;
    // An unparsable default narrows like any default, and is refused.
    let response = service
        .apply_execution_policy(apply_request(Some(crate::proto::ClusterExecutionPolicy {
            default_environment_reference: Some("not-a-digest".into()),
            ..wire(1, None, &[e0()], None)
        })))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.default_outcome(),
        crate::proto::ClusterDefaultOutcome::NotAllowed
    );
    assert_eq!(
        allowed(&service.execution_policy()),
        vec![e0()],
        "the block lands"
    );
    // An unparsable executing reference is ignored, so the block still lands.
    let mut unparsable = wire(1, Some(e0()), &[e0()], None);
    unparsable
        .executing_environment_references
        .push("e1".into());
    service
        .apply_execution_policy(apply_request(Some(unparsable)))
        .await
        .unwrap();
    assert_eq!(allowed(&service.execution_policy()), vec![e0()]);
    // The default always executes, listed or not.
    service
        .apply_execution_policy(apply_request(Some(wire(1, Some(e1()), &[e0()], None))))
        .await
        .unwrap();
    assert_eq!(allowed(&service.execution_policy()), vec![e0(), e1()]);
    // A repeated reference is ignored, not refused.
    let mut repeated = wire(1, Some(e0()), &[e0()], None);
    repeated
        .executing_environment_references
        .push(e0().to_string());
    service
        .apply_execution_policy(apply_request(Some(repeated)))
        .await
        .unwrap();
    assert_eq!(allowed(&service.execution_policy()), vec![e0()]);
    // References this node doesn't compile are ignored, not refused.
    let foreign: EnvironmentReference = format!("sha256:{}", "ef".repeat(32)).parse().unwrap();
    service
        .apply_execution_policy(apply_request(Some(wire(1, None, &[foreign], None))))
        .await
        .unwrap();
    assert_eq!(service.execution_policy().applied_generation(), Some(1));
    // The cluster's store caps nothing, so neither does the node: a long
    // executing set still applies, rather than leaving a block unenforced.
    let mut long = wire(2, Some(e0()), &[e0()], None);
    long.executing_environment_references
        .extend((0..100).map(|index| format!("sha256:{index:064x}")));
    service
        .apply_execution_policy(apply_request(Some(long)))
        .await
        .unwrap();
    assert_eq!(allowed(&service.execution_policy()), vec![e0()]);
}

#[tokio::test]
async fn failed_persistence_still_enforces_the_policy_and_retries() {
    let (root, mut service, _) = policy_service(BOTH).await;
    let missing = root.path().join("missing/execution-policy.json");
    service.execution_policy = Arc::new(ExecutionPolicyState::load(startup(BOTH), missing.clone()));
    let request = || apply_request(Some(wire(2, Some(e0()), &[e0()], None)));
    service.apply_execution_policy(request()).await.unwrap_err();
    assert_eq!(
        allowed(&service.execution_policy()),
        vec![e0()],
        "the block holds"
    );
    std::fs::create_dir(missing.parent().unwrap()).unwrap();
    service.apply_execution_policy(request()).await.unwrap();
    assert!(missing.exists(), "the next application persists it");
}

/// What the node holds about the cluster default when a check of it stalls.
#[derive(Clone, Copy, Debug)]
enum PriorVerdict {
    /// This process verified it.
    Adopted,
    /// Nothing verified it.
    Unverified,
    /// It matches the startup default, which was never verified.
    StartupDefault,
    /// The record a previous process wrote says it was verified.
    Restored,
}

#[rstest::rstest]
#[case::adopted(PriorVerdict::Adopted)]
#[case::unverified(PriorVerdict::Unverified)]
#[case::startup_default(PriorVerdict::StartupDefault)]
#[case::restored(PriorVerdict::Restored)]
#[tokio::test]
async fn a_slow_check_keeps_an_adopted_default_but_adopts_nothing_new(#[case] prior: PriorVerdict) {
    let cluster = ClusterExecutionPolicy {
        generation: 7,
        default: Some(ClusterDefault::Environment(e1())),
        executing: [e1()].into(),
        legacy_unbound_allowed: None,
    };
    let (root, mut service, _) = policy_service(BOTH).await;
    match prior {
        PriorVerdict::Adopted => service.narrow_execution_for_test(&cluster),
        PriorVerdict::Unverified | PriorVerdict::StartupDefault => {}
        // A verdict restored from the record does count, until a check this
        // process completes says otherwise, so a slow first discovery after
        // a restart can't flap the default.
        PriorVerdict::Restored => {
            let path = root.path().join("execution-policy.json");
            write_record(
                &path,
                Some(&PolicyRecord {
                    schema_version: RECORD_SCHEMA_VERSION,
                    cluster: cluster.clone(),
                    default_verified: true,
                }),
            )
            .unwrap();
            service.execution_policy = Arc::new(
                ExecutionPolicyState::load(startup(BOTH), path)
                    .with_usability_budget(TEST_USABILITY_BUDGET),
            );
            assert_eq!(service.execution_policy().default_reference(), Some(e1()));
        }
    }
    let (_fixture, paths) = crate::service::tests::service_tests::installed_runtime();
    service.runtime_paths = paths;
    let _discovery = service
        .runtime_inventory_refresh_lock
        .clone()
        .lock_owned()
        .await;
    // A startup default matching the cluster's was never verified, so a slow
    // check doesn't count as an adoption.
    let applied = match prior {
        PriorVerdict::StartupDefault => wire(8, Some(e0()), &[e0()], None),
        _ => wire(7, Some(e1()), &[e1()], None),
    };
    let response = service
        .apply_execution_policy(apply_request(Some(applied)))
        .await
        .unwrap()
        .into_inner();
    let kept = matches!(prior, PriorVerdict::Adopted | PriorVerdict::Restored);
    let expected = if kept {
        crate::proto::ClusterDefaultOutcome::Adopted
    } else {
        crate::proto::ClusterDefaultOutcome::Unusable
    };
    assert_eq!(response.default_outcome(), expected);
    if !matches!(prior, PriorVerdict::StartupDefault) {
        assert_eq!(
            service.execution_policy().default_reference(),
            kept.then(e1)
        );
    }
}

#[tokio::test]
async fn slow_default_verification_refuses_the_default_but_still_narrows() {
    let (_root, mut service, _) = policy_service(BOTH).await;
    let (_fixture, paths) = crate::service::tests::service_tests::installed_runtime();
    service.runtime_paths = paths;
    // Discovery can't start while another holds the refresh lock.
    let _discovery = service
        .runtime_inventory_refresh_lock
        .clone()
        .lock_owned()
        .await;
    let applied = tokio::time::timeout(
        TEST_USABILITY_BUDGET + std::time::Duration::from_secs(5),
        service.apply_execution_policy(apply_request(Some(wire(3, Some(e1()), &[e1()], None)))),
    )
    .await
    .expect("verification is bounded")
    .unwrap()
    .into_inner();
    assert_eq!(
        applied.default_outcome(),
        crate::proto::ClusterDefaultOutcome::Unusable
    );
    assert_eq!(
        allowed(&service.execution_policy()),
        vec![e1()],
        "the block holds"
    );
}

#[test]
fn a_superseded_application_changes_neither_policy_nor_verdict() {
    let root = tempfile::tempdir().unwrap();
    let state =
        ExecutionPolicyState::load(startup(BOTH), root.path().join("execution-policy.json"));
    let later = Arc::new(
        startup(BOTH)
            .narrow(
                &ClusterExecutionPolicy {
                    generation: 2,
                    default: Some(ClusterDefault::Environment(e1())),
                    executing: [e1()].into(),
                    legacy_unbound_allowed: None,
                },
                true,
            )
            .policy,
    );
    let gate = AttemptDiskGate::default();
    state
        .enforce(
            2,
            later.clone(),
            Some(Some(e1())),
            Some((2, Some(true))),
            &gate,
        )
        .unwrap();
    // The earlier arrival is from a higher generation that turns it off. Its
    // policy is superseded, but its disable already applied on arrival.
    state.refuse_if_off(1, Some((3, Some(false))), &gate);
    assert!(
        state
            .enforce(
                1,
                Arc::new(startup(BOTH)),
                Some(None),
                Some((3, Some(false))),
                &gate,
            )
            .is_none()
    );
    assert!(Arc::ptr_eq(&state.effective(), &later));
    assert_eq!(*state.verified_default.lock().unwrap(), Some(e1()));
    assert!(!gate.is_open());
    // A superseded enable never opens it, even from a higher generation.
    assert!(
        state
            .enforce(
                1,
                Arc::new(startup(BOTH)),
                None,
                Some((9, Some(true))),
                &gate
            )
            .is_none()
    );
    assert!(!gate.is_open());
    // Nor does arriving at all: only enforcement opens it.
    state.refuse_if_off(3, Some((9, Some(true))), &gate);
    assert!(!gate.is_open());
}

/// A same-generation disable that never reaches enforcement still keeps an
/// enable that arrived before it from opening the gate, and a later enable
/// at that generation still opens it.
#[test]
fn an_enable_from_before_an_unenforced_disable_stays_off() {
    let root = tempfile::tempdir().unwrap();
    let state =
        ExecutionPolicyState::load(startup(BOTH), root.path().join("execution-policy.json"));
    let gate = AttemptDiskGate::default();
    state.refuse_if_off(1, Some((9, Some(true))), &gate);
    // Arrival 2 serves the setting absent, then fails before enforcing.
    state.refuse_if_off(2, Some((9, None)), &gate);
    let enforce = |arrival| {
        state
            .enforce(
                arrival,
                Arc::new(startup(BOTH)),
                None,
                Some((9, Some(true))),
                &gate,
            )
            .map(|(_, _, permitted)| permitted.enabled())
    };
    assert_eq!(enforce(1), Some(false), "the earlier enable is stale");
    assert!(!gate.is_open());
    assert_eq!(enforce(3), Some(true), "a later enable recovers");
    assert!(gate.is_open());
}

/// A suppressed enable still raises the generation, so a delayed true from
/// below it stays ignored.
#[test]
fn a_suppressed_enable_keeps_its_generation() {
    let root = tempfile::tempdir().unwrap();
    let state =
        ExecutionPolicyState::load(startup(BOTH), root.path().join("execution-policy.json"));
    let gate = AttemptDiskGate::default();
    let enforce = |arrival, generation, setting| {
        state
            .enforce(
                arrival,
                Arc::new(startup(BOTH)),
                None,
                Some((generation, setting)),
                &gate,
            )
            .map(|(_, _, permitted)| permitted.enabled())
    };
    // Arrival 1 enables at generation 10; arrival 2 serves generation 9
    // with the setting absent. Both are checking their defaults.
    state.refuse_if_off(1, Some((10, Some(true))), &gate);
    state.refuse_if_off(2, Some((9, None)), &gate);
    assert_eq!(enforce(1, 10, Some(true)), Some(false));
    assert_eq!(enforce(2, 9, None), Some(false));
    assert_eq!(
        enforce(3, 9, Some(true)),
        Some(false),
        "below generation 10"
    );
    assert!(!gate.is_open());
}

/// A stale enable that never reaches enforcement isn't a disable: an enable
/// that arrived before it still opens the gate.
#[test]
fn an_unenforced_stale_enable_does_not_hold_back_a_newer_one() {
    let root = tempfile::tempdir().unwrap();
    let state =
        ExecutionPolicyState::load(startup(BOTH), root.path().join("execution-policy.json"));
    let gate = AttemptDiskGate::default();
    let enforce = |arrival, generation, enabled| {
        state
            .enforce(
                arrival,
                Arc::new(startup(BOTH)),
                None,
                Some((generation, Some(enabled))),
                &gate,
            )
            .map(|(_, _, permitted)| permitted.enabled())
    };
    assert_eq!(enforce(1, 5, false), Some(false));
    // Arrival 2 enables at generation 6 and is still checking its default
    // when arrival 3, a stale enable from generation 4, fails before
    // enforcing.
    state.refuse_if_off(2, Some((6, Some(true))), &gate);
    state.refuse_if_off(3, Some((4, Some(true))), &gate);
    assert_eq!(enforce(2, 6, true), Some(true));
    assert!(gate.is_open());
}

/// What the cluster served between verifying E1 and checking it again.
#[derive(Clone, Copy, Debug)]
enum Interlude {
    /// A policy with no default: the default moved away and back.
    AnotherDefault,
    /// No policy at all.
    NoPolicy,
}

#[rstest::rstest]
#[case::another_default(Interlude::AnotherDefault)]
#[case::no_policy(Interlude::NoPolicy)]
#[tokio::test]
async fn a_verdict_on_another_default_is_stale(#[case] interlude: Interlude) {
    let (_root, mut service, _) = policy_service(BOTH).await;
    service.narrow_execution_for_test(&ClusterExecutionPolicy {
        generation: 1,
        default: Some(ClusterDefault::Environment(e1())),
        executing: [e1()].into(),
        legacy_unbound_allowed: None,
    });
    let served = match interlude {
        Interlude::AnotherDefault => Some(wire(2, None, &[], None)),
        Interlude::NoPolicy => None,
    };
    service
        .apply_execution_policy(apply_request(served))
        .await
        .unwrap();
    let (_fixture, paths) = crate::service::tests::service_tests::installed_runtime();
    service.runtime_paths = paths;
    let _discovery = service
        .runtime_inventory_refresh_lock
        .clone()
        .lock_owned()
        .await;
    let response = service
        .apply_execution_policy(apply_request(Some(wire(3, Some(e1()), &[e1()], None))))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.default_outcome(),
        crate::proto::ClusterDefaultOutcome::Unusable
    );
}

fn permitting(
    generation: u64,
    upgrade_on_restore_enabled: Option<bool>,
) -> crate::proto::ClusterExecutionPolicy {
    crate::proto::ClusterExecutionPolicy {
        upgrade_on_restore_enabled,
        ..wire(generation, None, &[e0(), e1()], None)
    }
}

/// Applies `policy` and returns the effective permission it reports.
async fn apply_permission(
    service: &NodeManagerService,
    policy: Option<crate::proto::ClusterExecutionPolicy>,
) -> Option<bool> {
    service
        .apply_execution_policy(apply_request(policy))
        .await
        .unwrap()
        .into_inner()
        .upgrade_on_restore_enabled
}

async fn advertised(service: &NodeManagerService) -> bool {
    crate::proto::node_manager_server::NodeManager::get_clone_capabilities(
        service,
        root_request(crate::proto::CloneCapabilitiesRequest {}),
    )
    .await
    .unwrap()
    .into_inner()
    .attempt_disk_launch_enabled
}

#[test]
fn upgrade_on_restore_follows_generations_and_fails_closed() {
    let off = UpgradeOnRestore::default();
    assert!(!off.enabled(), "a start is off");
    // What the cluster served, and whether it's then on.
    type Step = (Option<(u64, Option<bool>)>, bool);
    let steps: &[Step] = &[
        // Absent, from an older cluster or node-ctl, is off.
        (Some((5, None)), false),
        // The same generation applies its value: a setting served absent
        // because a read failed is enabled once it reads again.
        (Some((5, Some(true))), true),
        // The same generation and value again is a no-op.
        (Some((5, Some(true))), true),
        (Some((6, Some(false))), false),
        // A delayed true from before the disable is ignored.
        (Some((5, Some(true))), false),
        (Some((7, Some(true))), true),
        // A lower generation still turns it off: off is always safe.
        (Some((4, Some(false))), false),
        (Some((7, Some(true))), true),
        // No cluster policy at all is off.
        (None, false),
        (Some((6, Some(true))), false),
    ];
    let mut permission = off;
    for (step, (cluster, enabled)) in steps.iter().enumerate() {
        permission = permission.apply(*cluster);
        assert_eq!(permission.enabled(), *enabled, "step {step}: {cluster:?}");
    }
}

#[tokio::test]
async fn upgrade_on_restore_is_off_by_default_and_follows_the_applied_policy() {
    let (_root, service, _) = policy_service(BOTH).await;
    assert!(!service.upgrade_on_restore_enabled());
    assert!(!advertised(&service).await);
    // A cluster that doesn't serve the setting leaves it off.
    assert_eq!(
        apply_permission(&service, Some(permitting(3, None))).await,
        Some(false)
    );
    assert!(!advertised(&service).await);
    assert_eq!(
        apply_permission(&service, Some(permitting(4, Some(true)))).await,
        Some(true)
    );
    assert!(service.upgrade_on_restore_enabled());
    assert!(advertised(&service).await);
    assert_eq!(
        apply_permission(&service, Some(permitting(5, Some(false)))).await,
        Some(false)
    );
    // A stale lower generation's true doesn't re-enable it.
    assert_eq!(
        apply_permission(&service, Some(permitting(4, Some(true)))).await,
        Some(false)
    );
    assert!(!advertised(&service).await);
    assert_eq!(
        apply_permission(&service, Some(permitting(6, Some(true)))).await,
        Some(true)
    );
    // The cluster stopped serving a policy.
    assert_eq!(apply_permission(&service, None).await, Some(false));
    assert!(!service.upgrade_on_restore_enabled());
}

#[tokio::test]
async fn a_restart_is_off_until_the_same_generation_is_reapplied() {
    let (_root, mut service, _) = policy_service(BOTH).await;
    assert_eq!(
        apply_permission(&service, Some(permitting(9, Some(true)))).await,
        Some(true)
    );
    service.restart_execution_policy_for_test();
    // The rest of the policy survives the restart; the permission doesn't.
    assert_eq!(service.execution_policy().applied_generation(), Some(9));
    assert!(!service.upgrade_on_restore_enabled());
    assert!(!advertised(&service).await);
    // node-ctl redelivers the unchanged generation, and that's enough.
    assert_eq!(
        apply_permission(&service, Some(permitting(9, Some(true)))).await,
        Some(true)
    );
    assert!(advertised(&service).await);
}

/// Copies of the record types on the main branch, before this permission
/// existed, which a rolled-back node-manager reads with.
mod main_branch_record {
    use std::collections::BTreeSet;

    use pplx_space_execution_spec::EnvironmentReference;

    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct PolicyRecord {
        pub(super) schema_version: u32,
        pub(super) cluster: ClusterExecutionPolicy,
        #[allow(dead_code, reason = "parsed only to prove it decodes")]
        pub(super) default_verified: bool,
    }

    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct ClusterExecutionPolicy {
        pub(super) generation: u64,
        #[allow(dead_code, reason = "parsed only to prove it decodes")]
        pub(super) default: Option<ClusterDefault>,
        pub(super) executing: BTreeSet<EnvironmentReference>,
        #[allow(dead_code, reason = "parsed only to prove it decodes")]
        pub(super) legacy_unbound_allowed: Option<bool>,
    }

    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) enum ClusterDefault {
        #[allow(dead_code, reason = "parsed only to prove it decodes")]
        Environment(EnvironmentReference),
        Unrecognized,
    }
}

#[tokio::test]
async fn a_rolled_back_node_manager_still_reads_a_record_applied_while_permitted() {
    let (root, service, _) = policy_service(BOTH).await;
    let record = root.path().join("execution-policy.json");
    let policy = crate::proto::ClusterExecutionPolicy {
        upgrade_on_restore_enabled: Some(true),
        ..wire(7, Some(e1()), &[e0(), e1()], Some(false))
    };
    assert_eq!(apply_permission(&service, Some(policy)).await, Some(true));
    let bytes = std::fs::read(&record).unwrap();
    assert!(
        !String::from_utf8_lossy(&bytes).contains("upgrade_on_restore"),
        "the permission is never persisted"
    );
    // The old schema parses it whole, so ordinary launches keep the policy.
    let old: main_branch_record::PolicyRecord = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(old.schema_version, RECORD_SCHEMA_VERSION);
    assert_eq!(old.cluster.generation, 7);
    assert_eq!(old.cluster.executing, [e0(), e1()].into());
    // This build reads the same record as a usable policy with new attempt
    // disks refused.
    let restarted = ExecutionPolicyState::load(startup(BOTH), record);
    assert_eq!(restarted.effective().applied_generation(), Some(7));
    assert_eq!(allowed(&restarted.effective()), vec![e0(), e1()]);
    assert!(!restarted.upgrade_on_restore.lock().unwrap().enabled());
}

/// A fake node-ctl refresh: its replies, in order, then success.
fn scripted_refresh(
    replies: Vec<Result<(), Status>>,
) -> (
    Arc<std::sync::Mutex<usize>>,
    impl Fn() -> std::future::Ready<Result<(), Status>>,
) {
    let calls = Arc::new(std::sync::Mutex::new(0));
    let replies = Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from(
        replies,
    )));
    let counted = calls.clone();
    let request = move || {
        *counted.lock().unwrap() += 1;
        std::future::ready(replies.lock().unwrap().pop_front().unwrap_or(Ok(())))
    };
    (calls, request)
}

#[tokio::test(start_paused = true)]
async fn redelivery_is_retried_until_node_ctl_accepts_it() {
    let (calls, request) = scripted_refresh(vec![
        Err(Status::unavailable("node-ctl starting")),
        Err(Status::deadline_exceeded("slow")),
    ]);
    let started = tokio::time::Instant::now();
    let accepted = request_redelivery(
        request,
        tokio_util::sync::CancellationToken::new(),
        REDELIVERY_INITIAL_RETRY,
    )
    .await;
    assert!(accepted);
    assert_eq!(*calls.lock().unwrap(), 3);
    assert_eq!(started.elapsed(), REDELIVERY_INITIAL_RETRY * 3);
}

#[tokio::test(start_paused = true)]
async fn redelivery_stops_when_refused_cancelled_or_out_of_budget() {
    let (calls, request) = scripted_refresh(vec![Err(Status::permission_denied("no"))]);
    let shutdown = tokio_util::sync::CancellationToken::new();
    assert!(!request_redelivery(request, shutdown.clone(), REDELIVERY_INITIAL_RETRY).await);
    assert_eq!(*calls.lock().unwrap(), 1);

    let (calls, request) = scripted_refresh(vec![Err(Status::unavailable("down")); 1000]);
    let started = tokio::time::Instant::now();
    assert!(!request_redelivery(request, shutdown.clone(), REDELIVERY_INITIAL_RETRY).await);
    assert!(started.elapsed() <= REDELIVERY_BUDGET);
    assert!(*calls.lock().unwrap() > 1);

    let (calls, request) = scripted_refresh(vec![Err(Status::unavailable("down")); 1000]);
    shutdown.cancel();
    assert!(!request_redelivery(request, shutdown, REDELIVERY_INITIAL_RETRY).await);
    assert!(*calls.lock().unwrap() <= 1);
}

/// A call that never answers still ends the redelivery at its budget.
#[tokio::test(start_paused = true)]
async fn a_hung_redelivery_call_ends_at_the_budget() {
    let started = tokio::time::Instant::now();
    let accepted = request_redelivery(
        std::future::pending::<Result<(), Status>>,
        tokio_util::sync::CancellationToken::new(),
        REDELIVERY_INITIAL_RETRY,
    )
    .await;
    assert!(!accepted);
    assert_eq!(started.elapsed(), REDELIVERY_BUDGET);
}

/// An answer that lands just as the budget runs out is too late.
#[tokio::test(start_paused = true)]
async fn a_redelivery_answer_at_the_deadline_is_late() {
    let accepted = request_redelivery(
        || async {
            tokio::time::sleep(REDELIVERY_BUDGET).await;
            Ok(())
        },
        tokio_util::sync::CancellationToken::new(),
        REDELIVERY_INITIAL_RETRY,
    )
    .await;
    assert!(!accepted);
}

/// The response reports the gate as it stands once the record is written, so
/// a disable that lands during the write isn't reported as a permission.
#[test]
fn a_disable_during_the_record_write_is_reported() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (_root, service, _) = policy_service(BOTH).await;
        // Hold the only blocking thread, so the enable's record write waits.
        let (release, held) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || held.recv());
        let enable = |generation, setting| {
            service.apply_execution_policy(apply_request(Some(permitting(generation, setting))))
        };
        let mut enabling = Box::pin(enable(1, Some(true)));
        // Bounded, so a gate that opens only after the write fails, not hangs.
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(enabling.as_mut(), cx).is_pending());
                if service.upgrade_on_restore_enabled() {
                    return std::task::Poll::Ready(());
                }
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }),
        )
        .await
        .expect("the enable opens the gate before its record write");
        let mut disabling = Box::pin(enable(2, Some(false)));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(disabling.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert!(!service.upgrade_on_restore_enabled());
        release.send(()).unwrap();
        blocker.await.unwrap().unwrap();
        let reported = enabling.await.unwrap().into_inner();
        assert_eq!(reported.upgrade_on_restore_enabled, Some(false));
        assert_eq!(
            disabling
                .await
                .unwrap()
                .into_inner()
                .upgrade_on_restore_enabled,
            Some(false)
        );
    });
}

const SANDBOX: &str = "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f";
const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";
const DISABLED: &str = "attempt-disk launch is disabled on this node";

/// The message each new-attempt handler returns: preparing and launching
/// from an attempt disk, and cloning one.
async fn new_attempt_messages(service: &NodeManagerService) -> [String; 3] {
    use crate::proto::node_manager_server::NodeManager;
    let source = Some(crate::proto::LaunchDiskSource {
        attempt_id: ATTEMPT.into(),
    });
    let prepare = Box::pin(service.prepare_sandbox(root_request(
        crate::proto::PrepareSandboxRequest {
            sandbox_id: SANDBOX.into(),
            launch_disk_source: source.clone(),
            ..Default::default()
        },
    )))
    .await;
    let launch = Box::pin(service.launch_sandbox(root_request(
        crate::proto::LaunchSandboxRequest {
            sandbox_id: SANDBOX.into(),
            launch_disk_source: source,
            ..Default::default()
        },
    )))
    .await;
    let snapshot = Box::pin(NodeManager::create_btrfs_snapshot(
        service,
        root_request(crate::proto::CreateBtrfsSnapshotRequest {
            sandbox_id: SANDBOX.into(),
            snapshot_name: attempt_name(),
            writable: true,
            execution_fence: None,
        }),
    ))
    .await;
    [
        prepare.unwrap_err(),
        launch.unwrap_err(),
        snapshot.unwrap_err(),
    ]
    .map(|error| error.message().to_owned())
}

fn attempt_name() -> String {
    super::super::launch_source::AttemptDisk::parse(SANDBOX, ATTEMPT)
        .unwrap()
        .snapshot_name()
}

#[tokio::test]
async fn the_applied_policy_opens_and_closes_the_attempt_disk_gate() {
    let (_root, mut service, _) = policy_service(BOTH).await;
    assert_eq!(new_attempt_messages(&service).await, [DISABLED; 3]);
    apply_permission(&service, Some(permitting(2, Some(true)))).await;
    for message in new_attempt_messages(&service).await {
        assert_ne!(message, DISABLED, "the open gate reaches ordinary checks");
    }
    apply_permission(&service, Some(permitting(3, Some(false)))).await;
    assert_eq!(new_attempt_messages(&service).await, [DISABLED; 3]);
    // A stale true doesn't reopen it.
    apply_permission(&service, Some(permitting(2, Some(true)))).await;
    assert_eq!(new_attempt_messages(&service).await, [DISABLED; 3]);
    apply_permission(&service, Some(permitting(4, Some(true)))).await;
    service.restart_execution_policy_for_test();
    assert_eq!(new_attempt_messages(&service).await, [DISABLED; 3]);
    apply_permission(&service, Some(permitting(4, Some(true)))).await;
    for message in new_attempt_messages(&service).await {
        assert_ne!(message, DISABLED);
    }
}

/// A disable that arrives first and is still checking its default when a
/// later, stale enable enforces stays applied.
#[tokio::test]
async fn a_disable_overtaken_by_a_stale_enable_still_closes_the_gate() {
    let (_root, mut service, _) = policy_service(BOTH).await;
    let (_fixture, paths) = crate::service::tests::service_tests::installed_runtime();
    service.runtime_paths = paths;
    // A budget the test never waits out: the disable's check finishes only
    // once the lock below is released.
    let path = service.execution_policy.record_path.clone();
    service.execution_policy = Arc::new(
        ExecutionPolicyState::load(startup(BOTH), path)
            .with_usability_budget(std::time::Duration::from_secs(600)),
    );
    assert_eq!(
        apply_permission(&service, Some(permitting(2, Some(true)))).await,
        Some(true)
    );
    // The disable's default check stalls until the lock is released.
    let discovery = service
        .runtime_inventory_refresh_lock
        .clone()
        .lock_owned()
        .await;
    let disable = {
        let service = service.clone();
        tokio::spawn(async move {
            service
                .apply_execution_policy(apply_request(Some(crate::proto::ClusterExecutionPolicy {
                    upgrade_on_restore_enabled: Some(false),
                    ..wire(3, Some(e1()), &[e0(), e1()], None)
                })))
                .await
        })
    };
    // Closed on arrival, before its check finishes.
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while service.upgrade_on_restore_enabled() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the disable arrives");
    // A delayed enable from before the disable enforces first.
    assert_eq!(
        apply_permission(&service, Some(permitting(2, Some(true)))).await,
        Some(false)
    );
    drop(discovery);
    let disable = disable.await.unwrap().unwrap_err();
    assert_eq!(
        disable.code(),
        tonic::Code::Aborted,
        "its policy is superseded"
    );
    assert!(!service.upgrade_on_restore_enabled());
    assert!(!advertised(&service).await);
}
