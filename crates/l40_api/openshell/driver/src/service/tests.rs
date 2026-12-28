use std::time::Duration;

use futures_util::FutureExt;
use pplx_space_openshell_protocol::COMPUTE_CONTRACT_CAPABILITY;
use pplx_space_openshell_protocol::openshell::compute::v1::{
    DriverSandboxSpec, DriverSandboxTemplate,
};
use pplx_space_openshell_protocol::openshell::extension::v1::{PeerMetadata, ProtocolVersion};
use tokio::time::timeout;

use pplx_space_net_common::NetworkPolicyV1;

use super::*;
use crate::test_support::FakeSpace;

const TIMEOUT: Duration = Duration::from_secs(2);

fn config() -> DriverConfig {
    DriverConfig::new(
        "driver.sock".into(),
        "http://127.0.0.1:8080".parse().unwrap(),
    )
}

#[tokio::test]
async fn get_capabilities_advertises_gateway_lifecycle_only_when_enabled() {
    let mut enabled = config();
    enabled.gateway_manages_lifecycle = true;
    for (config, expected) in [(config(), false), (enabled, true)] {
        let driver =
            SpaceComputeDriver::new(config, FakeSpace::new().api(), CancellationToken::new());
        let request = Request::new(GetCapabilitiesRequest {
            gateway: Some(PeerMetadata {
                protocol_version: Some(ProtocolVersion { major: 1, minor: 0 }),
                implementation_name: "openshell/gateway".into(),
                implementation_version: "0.1.13".into(),
                supported_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.into()],
                required_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.into()],
            }),
        });
        let response = timeout(TIMEOUT, driver.get_capabilities(request))
            .await
            .expect("capability handshake timed out")
            .unwrap()
            .into_inner();
        assert_eq!(response.gateway_manages_lifecycle, expected);
    }
}

#[tokio::test]
async fn workspace_rpcs_report_unimplemented() {
    let driver =
        SpaceComputeDriver::new(config(), FakeSpace::new().api(), CancellationToken::new());
    let ensure = driver.ensure_workspace(Request::new(EnsureWorkspaceRequest {
        workspace: "test".into(),
    }));
    let delete = driver.delete_workspace(Request::new(DeleteWorkspaceRequest {
        workspace: "test".into(),
    }));
    let (ensure, delete) = timeout(TIMEOUT, futures_util::future::join(ensure, delete))
        .await
        .expect("workspace RPCs timed out");
    assert_eq!(ensure.unwrap_err().code(), tonic::Code::Unimplemented);
    assert_eq!(delete.unwrap_err().code(), tonic::Code::Unimplemented);
}

async fn watch(
    driver: &SpaceComputeDriver,
) -> <SpaceComputeDriver as ComputeDriver>::WatchSandboxesStream {
    timeout(
        TIMEOUT,
        driver.watch_sandboxes(Request::new(WatchSandboxesRequest {})),
    )
    .await
    .expect("watch did not open")
    .unwrap()
    .into_inner()
}

#[tokio::test]
async fn dropping_idle_watches_releases_subscriptions_immediately() {
    let driver =
        SpaceComputeDriver::new(config(), FakeSpace::new().api(), CancellationToken::new());
    let baseline = driver.events.receiver_count();
    for _ in 0..100 {
        drop(watch(&driver).await);
    }
    assert_eq!(driver.events.receiver_count(), baseline);
}

#[tokio::test]
async fn idle_watch_ends_on_shutdown() {
    let shutdown_token = CancellationToken::new();
    let driver = SpaceComputeDriver::new(config(), FakeSpace::new().api(), shutdown_token.clone());
    let mut stream = watch(&driver).await;
    assert!(stream.next().now_or_never().is_none());
    shutdown_token.cancel();
    assert!(
        timeout(TIMEOUT, stream.next())
            .await
            .expect("watch did not close")
            .is_none()
    );
}

#[tokio::test]
async fn watch_delivers_sandbox_events() {
    let driver =
        SpaceComputeDriver::new(config(), FakeSpace::new().api(), CancellationToken::new());
    let mut stream = watch(&driver).await;
    let event = WatchSandboxesEvent {
        payload: Some(Payload::Deleted(WatchSandboxesDeletedEvent {
            sandbox_id: "sandbox-1".into(),
        })),
    };
    driver.events.send(event.clone()).unwrap();
    let received = timeout(TIMEOUT, stream.next())
        .await
        .expect("event not delivered");
    assert_eq!(received.unwrap().unwrap(), event);
}

fn driver(space: &FakeSpace) -> SpaceComputeDriver {
    SpaceComputeDriver::new(config(), space.api(), CancellationToken::new())
}

/// The sandbox a Gateway sends for a create whose caller put `driver_config`
/// in the driver's block of the sandbox template.
fn gateway_sandbox(id: &str, driver_config: &[(&str, &str)]) -> DriverSandbox {
    let fields = driver_config
        .iter()
        .map(|(key, value)| {
            let value = prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue((*value).to_owned())),
            };
            ((*key).to_owned(), value)
        })
        .collect();
    DriverSandbox {
        id: id.to_owned(),
        name: "agent-box".to_owned(),
        workspace: "team-a".to_owned(),
        spec: Some(DriverSandboxSpec {
            template: Some(DriverSandboxTemplate {
                driver_config: Some(prost_types::Struct { fields }),
                ..DriverSandboxTemplate::default()
            }),
            ..DriverSandboxSpec::default()
        }),
        ..DriverSandbox::default()
    }
}

async fn create(
    driver: &SpaceComputeDriver,
    sandbox: DriverSandbox,
) -> Result<CreateSandboxResponse, Status> {
    driver
        .create_sandbox(Request::new(CreateSandboxRequest {
            sandbox: Some(sandbox),
        }))
        .await
        .map(Response::into_inner)
}

async fn delete(driver: &SpaceComputeDriver, sandbox_id: &str) -> bool {
    driver
        .delete_sandbox(Request::new(DeleteSandboxRequest {
            sandbox_id: sandbox_id.to_owned(),
            name: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .deleted
}

async fn get(driver: &SpaceComputeDriver, sandbox_id: &str) -> Result<DriverSandbox, Status> {
    driver
        .get_sandbox(Request::new(GetSandboxRequest {
            sandbox_id: sandbox_id.to_owned(),
            name: String::new(),
        }))
        .await
        .map(|response| response.into_inner().sandbox.unwrap())
}

async fn next_event(
    stream: &mut <SpaceComputeDriver as ComputeDriver>::WatchSandboxesStream,
) -> Payload {
    timeout(TIMEOUT, stream.next())
        .await
        .expect("event not delivered")
        .unwrap()
        .unwrap()
        .payload
        .unwrap()
}

#[tokio::test]
async fn without_sync_the_operator_policy_applies_but_running_is_not_ready() {
    let space = FakeSpace::new();
    let operator: NetworkPolicyV1 = serde_json::from_str(
        r#"{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"example.com"}],"deny":[]}}"#,
    )
    .unwrap();
    let mut config = config();
    config.network_policy = operator.clone();
    let driver = SpaceComputeDriver::new(config, space.api(), CancellationToken::new());
    let mut sandbox = gateway_sandbox("sb-1", &[]);
    sandbox.spec.as_mut().unwrap().policy = Some(Default::default());

    create(&driver, sandbox).await.unwrap();

    assert_eq!(space.create_requests()[0].network_policy, Some(operator));
    assert_eq!(
        get(&driver, "sb-1")
            .await
            .unwrap()
            .status
            .unwrap()
            .conditions[0]
            .status,
        "False"
    );
}

#[tokio::test]
async fn creates_deny_all_egress_unless_an_operator_policy_is_configured() {
    let space = FakeSpace::new();

    create(&driver(&space), gateway_sandbox("sb-1", &[]))
        .await
        .unwrap();

    assert_eq!(
        space.create_requests()[0].network_policy,
        Some(NetworkPolicyV1::deny_all())
    );
}

#[tokio::test]
async fn created_sandbox_is_visible_to_the_gateway_until_deleted() {
    let space = FakeSpace::new();
    let driver = driver(&space);
    let mut events = watch(&driver).await;

    let created = create(&driver, gateway_sandbox("sb-1", &[])).await.unwrap();

    let space_id = space.sandboxes()[0].id.to_string();
    assert_eq!(created.runtime_identity, space_id);
    // The Gateway requires the ID it asked for and matches on it.
    let fetched = get(&driver, "sb-1").await.unwrap();
    assert_eq!(fetched.id, "sb-1");
    assert_eq!(fetched.status.as_ref().unwrap().instance_id, space_id);
    let listed = driver
        .list_sandboxes(Request::new(ListSandboxesRequest {}))
        .await
        .unwrap()
        .into_inner()
        .sandboxes;
    assert_eq!(listed, std::slice::from_ref(&fetched));
    assert_eq!(
        next_event(&mut events).await,
        Payload::Sandbox(WatchSandboxesSandboxEvent {
            sandbox: Some(fetched)
        })
    );

    assert!(delete(&driver, "sb-1").await);
    assert_eq!(
        next_event(&mut events).await,
        Payload::Deleted(WatchSandboxesDeletedEvent {
            sandbox_id: "sb-1".to_owned()
        })
    );
    assert_eq!(
        get(&driver, "sb-1").await.unwrap_err().code(),
        tonic::Code::NotFound
    );
    // The Gateway reads `false` as "nothing was there".
    assert!(!delete(&driver, "sb-1").await);
    assert!(events.next().now_or_never().is_none());
}

#[tokio::test]
async fn validation_and_create_reject_driver_overrides_without_mutating_space() {
    let space = FakeSpace::new();
    let driver = driver(&space);

    let validate = |sandbox| {
        driver.validate_sandbox_create(Request::new(ValidateSandboxCreateRequest {
            sandbox: Some(sandbox),
        }))
    };
    let mut default = gateway_sandbox("sb-1", &[]);
    let spec = default.spec.as_mut().unwrap();
    spec.tty = true;
    let identity = spec.workload_identity.get_or_insert_default();
    identity.user = "sandbox".into();
    identity.group = "sandbox".into();
    validate(default.clone()).await.unwrap();
    let mut command = default.clone();
    command.spec.as_mut().unwrap().command.push("id".into());
    let mut labels = default.clone();
    labels
        .spec
        .as_mut()
        .unwrap()
        .template
        .as_mut()
        .unwrap()
        .labels
        .insert("key".into(), "value".into());
    default
        .spec
        .as_mut()
        .unwrap()
        .workload_identity
        .as_mut()
        .unwrap()
        .user = "root".into();
    let mut unnamed = gateway_sandbox("sb-1", &[]);
    unnamed.name.clear();
    let mut unscoped = gateway_sandbox("sb-1", &[]);
    unscoped.workspace.clear();
    let mut unsupported = gateway_sandbox("sb-1", &[]);
    unsupported
        .spec
        .as_mut()
        .unwrap()
        .policy
        .get_or_insert_default()
        .filesystem = Some(Default::default());
    for invalid in [
        unsupported,
        command,
        labels,
        default,
        unnamed,
        unscoped,
        gateway_sandbox("", &[]),
    ] {
        assert_eq!(
            validate(invalid.clone()).await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            create(&driver, invalid).await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
    for driver_config in [&[("owner", "someone")], &[("team", "a")]] {
        let error = validate(gateway_sandbox("sb-1", driver_config))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        let status = create(&driver, gateway_sandbox("sb-1", driver_config))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
    }
    assert!(space.mutations().is_empty());
}

fn with_image(id: &str, image: &str) -> DriverSandbox {
    let mut sandbox = gateway_sandbox(id, &[]);
    let spec = sandbox.spec.as_mut().unwrap();
    spec.template.as_mut().unwrap().image = image.to_owned();
    sandbox
}

#[tokio::test]
async fn create_runs_only_the_pin_and_records_substitutions() {
    const DIGEST: &str =
        "seed@sha256:1111111111111111111111111111111111111111111111111111111111111111";
    for enabled in [false, true] {
        let space = FakeSpace::new();
        let mut cfg = config();
        cfg.default_image = "seed:pinned".into();
        if enabled {
            cfg.admit_default_image_revisions = true;
        }
        let driver = SpaceComputeDriver::new(cfg, space.api(), CancellationToken::new());
        let mut missing = gateway_sandbox("missing", &[]);
        missing.spec.as_mut().unwrap().template = None;
        create(&driver, missing).await.unwrap();
        create(&driver, with_image("blank", "  ")).await.unwrap();
        create(&driver, with_image("exact", "seed:pinned"))
            .await
            .unwrap();

        for (id, image) in [("tag", "seed:other"), ("digest", DIGEST)] {
            let sandbox = with_image(id, image);
            let validation = driver
                .validate_sandbox_create(Request::new(ValidateSandboxCreateRequest {
                    sandbox: Some(sandbox.clone()),
                }))
                .await;
            let result = create(&driver, sandbox).await;
            if enabled {
                validation.unwrap();
                result.unwrap();
            } else {
                for error in [validation.unwrap_err(), result.unwrap_err()] {
                    assert_eq!(error.code(), tonic::Code::InvalidArgument);
                    assert_eq!(
                        error.message(),
                        "only the configured SPACE template is available"
                    );
                }
            }
        }

        let requests = space.create_requests();
        let mut expected = vec![None, None, None];
        if enabled {
            expected.extend([Some("seed:other"), Some(DIGEST)]);
        }
        assert_eq!(requests.len(), expected.len());
        for (request, original) in requests.iter().zip(expected) {
            assert_eq!(request.template.to_string(), "seed:pinned");
            let binding = Binding::from_metadata(&request.metadata).unwrap().unwrap();
            assert_eq!(binding.template, request.template);
            assert_eq!(
                binding
                    .requested_template
                    .as_ref()
                    .map(ToString::to_string)
                    .as_deref(),
                original
            );
        }
    }
}

#[tokio::test]
async fn revision_opt_in_still_rejects_other_names_and_malformed_images() {
    let space = FakeSpace::new();
    let mut cfg = config();
    cfg.admit_default_image_revisions = true;
    let driver = SpaceComputeDriver::new(cfg, space.api(), CancellationToken::new());
    for image in [
        "python:3",
        "seed-extra:latest",
        "ghcr.io/example/sandbox:latest",
        ":latest",
        "@sha256:111111111111",
        "seed:",
        "seed@invalid",
        "seed:other@sha256:111111111111",
    ] {
        let error = create(&driver, with_image("bad", image)).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{image}");
    }
    assert!(space.mutations().is_empty());
}

// The Gateway hands these three codes to its caller unchanged; any other
// create failure makes it delete the sandbox it just recorded.
#[tokio::test]
async fn create_failures_use_the_codes_the_gateway_passes_through() {
    let space = FakeSpace::new();
    let driver = driver(&space);
    create(&driver, gateway_sandbox("sb-1", &[])).await.unwrap();

    let mut changed = gateway_sandbox("sb-1", &[]);
    changed.name = "other".to_owned();
    let conflict = create(&driver, changed).await;
    assert_eq!(conflict.unwrap_err().code(), tonic::Code::AlreadyExists);

    space.remove(space.sandboxes()[0].id);
    let gone = create(&driver, gateway_sandbox("sb-1", &[])).await;
    assert_eq!(gone.unwrap_err().code(), tonic::Code::FailedPrecondition);

    space.exhaust_capacity();
    let no_capacity = create(&driver, gateway_sandbox("sb-2", &[])).await;
    assert_eq!(
        no_capacity.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
}

#[tokio::test]
async fn inventory_reads_are_unavailable_while_space_is() {
    let space = FakeSpace::new();
    let driver = driver(&space);
    create(&driver, gateway_sandbox("sb-1", &[])).await.unwrap();
    space.set_unavailable(true);

    let listed = driver
        .list_sandboxes(Request::new(ListSandboxesRequest {}))
        .await;
    assert_eq!(listed.unwrap_err().code(), tonic::Code::Unavailable);
    assert_eq!(
        get(&driver, "sb-1").await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
}

/// What the Gateway does on its own once a sandbox's delete has been
/// answered: it reads the inventory, and never sends the delete again.
async fn inventory_sweeps(driver: &SpaceComputeDriver, sandbox_id: &str) {
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_secs(60)).await;
        // What the reads return is not the point: nothing here deletes.
        let _listed = driver
            .list_sandboxes(Request::new(ListSandboxesRequest {}))
            .await;
        let _read = get(driver, sandbox_id).await;
    }
}

/// The Gateway's cleanup of a sandbox whose create it gave up on, whatever
/// the driver answers.
async fn cleanup(driver: &SpaceComputeDriver, sandbox_id: &str) -> Result<bool, Status> {
    driver
        .delete_sandbox(Request::new(DeleteSandboxRequest {
            sandbox_id: sandbox_id.to_owned(),
            name: String::new(),
        }))
        .await
        .map(|response| response.into_inner().deleted)
}

// The driver that sent a create is gone, and with it the request: only the
// sandbox ID is left to find the create SPACE accepted.
#[tokio::test(start_paused = true)]
#[ignore = "red-first test from b10ce3304; fixed by the binding-record rework (SPACE#3604-#3606, PLA-8985)"]
async fn delete_after_a_restart_reaches_a_create_space_accepted_and_has_not_listed() {
    let space = FakeSpace::new();
    space.hold_creates();
    let timed_out = create(&driver(&space), gateway_sandbox("sb-1", &[])).await;
    assert_eq!(timed_out.unwrap_err().code(), tonic::Code::DeadlineExceeded);

    let restarted = driver(&space);
    delete(&restarted, "sb-1").await;
    space.finish_creates();
    inventory_sweeps(&restarted, "sb-1").await;

    assert_eq!(space.sandboxes(), [], "the create outlived its delete");
}

// The create never reached SPACE before the Gateway cleaned up after it, so
// the cleanup found nothing. Nothing may be created once it has answered.
#[tokio::test(start_paused = true)]
#[ignore = "red-first test from b10ce3304; fixed by the binding-record rework (SPACE#3604-#3606, PLA-8985)"]
async fn a_create_that_reaches_space_after_its_cleanup_leaves_no_sandbox() {
    let space = FakeSpace::new();
    let driver = driver(&space);
    space.strand_creates();
    let unanswered = create(&driver, gateway_sandbox("sb-1", &[])).await;
    assert_eq!(
        unanswered.unwrap_err().code(),
        tonic::Code::DeadlineExceeded
    );

    delete(&driver, "sb-1").await;
    space.deliver_stranded_creates();
    inventory_sweeps(&driver, "sb-1").await;

    assert_eq!(space.sandboxes(), [], "the create outlived its delete");
}

// The Gateway keeps a sandbox whose delete failed in `Deleting` and answers
// a repeated delete itself, so the driver is not called for it again.
#[tokio::test(start_paused = true)]
#[ignore = "red-first test from b10ce3304; fixed by the binding-record rework (SPACE#3604-#3606, PLA-8985)"]
async fn cleanup_that_space_failed_is_finished_without_another_delete_call() {
    let space = FakeSpace::new();
    let driver = driver(&space);
    space.hold_creates();
    let timed_out = create(&driver, gateway_sandbox("sb-1", &[])).await;
    assert_eq!(timed_out.unwrap_err().code(), tonic::Code::DeadlineExceeded);

    space.set_unavailable(true);
    let failed = cleanup(&driver, "sb-1").await;
    assert!(failed.is_err(), "{failed:?}");
    space.set_unavailable(false);
    space.finish_creates();
    inventory_sweeps(&driver, "sb-1").await;

    assert_eq!(space.sandboxes(), [], "nothing finished the cleanup");
}

// Cleanup the Gateway asked one driver process for is owed by the next: the
// Gateway does not ask again after a restart either.
#[tokio::test(start_paused = true)]
#[ignore = "red-first test from b10ce3304; fixed by the binding-record rework (SPACE#3604-#3606, PLA-8985)"]
async fn cleanup_left_unfinished_is_finished_by_the_next_driver_process() {
    let space = FakeSpace::new();
    let stopping = CancellationToken::new();
    let first = SpaceComputeDriver::new(config(), space.api(), stopping.clone());
    create(&first, gateway_sandbox("sb-1", &[])).await.unwrap();
    space.fail_deletes(usize::MAX);
    let _answer = cleanup(&first, "sb-1").await;
    assert_eq!(space.sandboxes().len(), 1, "the delete was meant to fail");
    stopping.cancel();
    drop(first);

    space.fail_deletes(0);
    let restarted = driver(&space);
    inventory_sweeps(&restarted, "sb-1").await;

    assert_eq!(space.sandboxes(), [], "nothing finished the cleanup");
}

// A delete SPACE keeps failing is retried for as long as the sandbox exists,
// less and less often.
#[tokio::test(start_paused = true)]
#[ignore = "red-first test from b10ce3304; fixed by the binding-record rework (SPACE#3604-#3606, PLA-8985)"]
async fn cleanup_space_keeps_failing_is_retried_less_often_and_not_given_up() {
    const WINDOW: Duration = Duration::from_secs(600);
    let space = FakeSpace::new();
    let driver = driver(&space);
    create(&driver, gateway_sandbox("sb-1", &[])).await.unwrap();
    space.fail_deletes(usize::MAX);
    let _answer = cleanup(&driver, "sb-1").await;

    let answered = space.delete_keys().len();
    tokio::time::sleep(WINDOW).await;
    let first_window = space.delete_keys().len() - answered;
    tokio::time::sleep(WINDOW).await;
    let second_window = space.delete_keys().len() - answered - first_window;

    assert!(second_window > 0, "the delete was given up");
    assert!(
        first_window > second_window,
        "{first_window} deletes, then {second_window}: the retries did not back off"
    );
}
