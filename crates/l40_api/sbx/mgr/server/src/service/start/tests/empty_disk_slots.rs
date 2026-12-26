//! The empty disk slots of a cold start: the larger of the node's setting and
//! the count the sandbox's last boot recorded on this node.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_execution_spec::EmptyDiskSlots;
use pplx_space_node_mgr_client::proto::{
    AllocateRequest, AllocateResponse, CleanupSandboxRequest, CleanupSandboxResponse,
    ExecutionEnvironmentSelection, LaunchSandboxRequest, LaunchSandboxResponse,
    NetworkPoolStatusRequest, NetworkPoolStatusResponse, PrepareSandboxRequest,
    PrepareSandboxResponse, ResolveExecutionEnvironmentRequest,
    ResolveExecutionEnvironmentResponse,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::Status;

use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::SandboxState;

const DIGEST: &str = "sha256:5e0f1d2c3b4a59687766554433221100ffeeddccbbaa99887766554433221100";

/// What a cold start asked the node manager for.
#[derive(Default)]
struct Asks {
    /// Each `PrepareSandbox`: the boot configuration and the `metadata.json`.
    prepared: Mutex<Vec<(String, String)>>,
    /// The slot count of each `LaunchSandbox`.
    launched: Mutex<Vec<u32>>,
}

struct Fixture {
    service: SandboxManagerService,
    id: String,
    sandbox_dir: std::path::PathBuf,
    asks: Arc<Asks>,
    _node: crate::node_manager_transport::fake::ServedNodeManager,
    _dirs: (tempfile::TempDir, tempfile::TempDir),
}

/// A suspended Firecracker sandbox of a user on a node whose setting is
/// `setting`. The node manager prepares the sandbox and refuses the launch,
/// so a cold start stops after the two calls that carry the count.
fn fixture(setting: EmptyDiskSlots) -> Fixture {
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::RuntimeKind;
    use pplx_space_sandbox_model::SandboxRuntimeLabel;
    use pplx_space_template_mgr_client::proto::GetTemplateResponse;

    let compiled =
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(Arch::X86_64)
            .unwrap();
    let definition = compiled[0].definition().clone();
    let producer = definition.execution_requirements().unwrap();
    assert_eq!(producer.runtime().kind, RuntimeKind::Firecracker);
    let template = tempfile::tempdir().unwrap();
    std::fs::write(
        template.path().join("metadata.json"),
        serde_json::json!({
            "arch": std::env::consts::ARCH,
            "spaced_version": pplx_space_spaced_protocol::spaced_version(),
            "spaced_compatibility_family": pplx_space_spaced_guest_protocol::spaced_compatibility_family(),
        })
        .to_string(),
    )
    .unwrap();
    let template_dir = template.path().to_str().unwrap().to_owned();
    let templates = Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            Ok(tonic::Response::new(GetTemplateResponse {
                template_dir: template_dir.clone(),
                arch: std::env::consts::ARCH.into(),
                network_policy_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                auto_lifecycle_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                ..Default::default()
            }))
        },
    ));

    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    crate::db::insert_sandbox(
        &conn,
        crate::db::InsertSandboxParams {
            id: &id,
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(sandbox_id),
            state: SandboxState::Suspended.into(),
            template: "active-template",
            template_hash: Some(DIGEST),
            user: &pplx_space_accounts::SandboxOwner::parse("user").unwrap(),
            runtime: RuntimeKind::Firecracker.alias(),
            guest_image: Default::default(),
            snapshots_enabled: false,
            rootfs_size_mb: Some(2048),
            disk_io_limits: Default::default(),
            // A pool member skips the effective network policy lookup.
            pool_template: Some("pool-template"),
            volume_encryption: false,
            process_env: &Default::default(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    let pin = LocalArtifactId::new();
    let cache = tempfile::tempdir().unwrap();
    let sandbox_dir = cache.path().join(&id);
    assert!(
        crate::db::adopt_suspended_local_artifact(
            &conn,
            &id,
            pin,
            &sandbox_dir.join("snapshot").to_string_lossy(),
        )
        .unwrap()
    );
    std::fs::create_dir_all(sandbox_dir.join("instance")).unwrap();
    std::fs::create_dir_all(sandbox_dir.join("snapshot")).unwrap();
    std::fs::write(
        sandbox_dir.join("snapshot/snapshot.json"),
        serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "sandbox_id": id,
            "size_bytes": 1,
            "created_at": "2026-11-09T00:00:00Z",
            "source": {"runtime": "fc", "template_id": "seed", "content_hash": DIGEST},
            "encrypted": false,
            "local_artifact_id": pin.to_string(),
            "artifact_kind": "full",
            "artifact_origin": "suspend",
        }))
        .unwrap(),
    )
    .unwrap();

    let asks = Arc::new(Asks::default());
    let selected = producer.clone();
    let node = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary("GetNetworkPoolStatus", |_: NetworkPoolStatusRequest| {
            Ok(NetworkPoolStatusResponse {
                sandbox_cgroup_memory_mib: 4096,
                sandbox_guest_memory_max_mib: 3968,
                sandbox_memory_headroom_mib: 128,
                ..Default::default()
            })
        })
        .unary(
            "ResolveExecutionEnvironment",
            move |_: ResolveExecutionEnvironmentRequest| {
                Ok(ResolveExecutionEnvironmentResponse {
                    accepted_selection: ExecutionEnvironmentSelection::ColdBoot as i32,
                    definition: Some((&definition).into()),
                    execution: Some((&selected).into()),
                })
            },
        )
        .unary("Allocate", |_: AllocateRequest| {
            Ok(AllocateResponse {
                sandbox_uid: 10_000,
                ..Default::default()
            })
        })
        .unary("PrepareSandbox", {
            let asks = Arc::clone(&asks);
            move |request: PrepareSandboxRequest| {
                asks.prepared.lock().unwrap().push((
                    request.vm_config_json.unwrap_or_default(),
                    request.metadata_json,
                ));
                Ok(PrepareSandboxResponse {
                    resolved_execution: request.requested_execution,
                    ..Default::default()
                })
            }
        })
        .unary("LaunchSandbox", {
            let asks = Arc::clone(&asks);
            move |request: LaunchSandboxRequest| -> Result<LaunchSandboxResponse, Status> {
                asks.launched.lock().unwrap().push(request.empty_disk_slots);
                Err(Status::unavailable("launch refused by the test"))
            }
        })
        .unary("CleanupSandbox", |_: CleanupSandboxRequest| {
            Ok(CleanupSandboxResponse::default())
        })
        .serve();
    let mut service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            template_resolver: templates,
            create_cache_dir: Some(cache.path().to_path_buf()),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    service.config.empty_disk_slots = setting;
    service.kept_disks_in_cache_root = true;
    Fixture {
        service,
        id,
        sandbox_dir,
        asks,
        _node: node,
        _dirs: (template, cache),
    }
}

/// The disk the sandbox's last boot left on the node.
fn keep_a_disk(fixture: &Fixture) {
    std::fs::write(fixture.sandbox_dir.join("instance/rootfs.ext4"), b"disk").unwrap();
}

/// Writes the record and the disk of a boot of the fixture's sandbox with
/// `slots`.
fn record_a_boot_with(fixture: &Fixture, slots: EmptyDiskSlots) {
    keep_a_disk(fixture);
    let row = crate::db::get_sandbox(&fixture.service.db.lock().unwrap(), &fixture.id)
        .unwrap()
        .unwrap();
    std::fs::write(
        fixture.sandbox_dir.join("metadata.json"),
        crate::service::tail_support::activation_metadata_json(&row, None, None, None, slots)
            .unwrap(),
    )
    .unwrap();
}

async fn cold_start(fixture: &Fixture) -> Status {
    tokio::time::timeout(
        Duration::from_secs(30),
        fixture.service.start_sandbox_with_upgrade_authority(
            crate::proto::StartRequest {
                sandbox_id: fixture.id.clone(),
                ..Default::default()
            },
            false,
            crate::service::activation_support::IdentityFreeDirectActivationAuthority::LocalProducer,
            crate::service::start::StartAdmission::default(),
        ),
    )
    .await
    .expect("the start finishes within 30 seconds")
    .expect_err("the start stops at the launch the test refuses")
}

async fn shut_down(fixture: Fixture) {
    fixture.service.shutdown_token.cancel();
    fixture.service.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(30), fixture.service.task_tracker.wait())
        .await
        .expect("service tasks stop within 30 seconds of shutdown");
}

/// The slot count of the one cold start the fixture made, checked to be the
/// same in its three places: the drives of the boot configuration after the
/// root disk, the `metadata.json` and the launch request.
fn booted_slots(fixture: &Fixture, error: &Status) -> u8 {
    let launched = fixture.asks.launched.lock().unwrap().clone();
    assert_eq!(launched.len(), 1, "{launched:?}: {error:?}");
    let slots = EmptyDiskSlots::try_from(launched[0]).unwrap();
    // Written before the launch the node refuses.
    assert_eq!(
        crate::db::launched_empty_disk_slots(&fixture.service.db_conn().unwrap(), &fixture.id)
            .unwrap(),
        Some(slots),
    );
    let prepared = fixture.asks.prepared.lock().unwrap().clone();
    assert_eq!(prepared.len(), 1, "{prepared:?}");
    let (vm_config, metadata_json) = &prepared[0];

    let vm_config: serde_json::Value = serde_json::from_str(vm_config).unwrap();
    let drives: Vec<&str> = vm_config["drives"]
        .as_array()
        .unwrap()
        .iter()
        .map(|drive| drive["drive_id"].as_str().unwrap())
        .collect();
    let slot_drives: Vec<String> = slots.slots().map(|slot| slot.drive_id()).collect();
    assert_eq!(drives[1..], slot_drives[..], "{vm_config}");

    let metadata: pplx_space_artifact_model::SandboxArtifactMetadata =
        serde_json::from_str(metadata_json).unwrap();
    assert_eq!(metadata.empty_disk_slots, slots, "{metadata_json}");
    assert_eq!(
        metadata_json.contains("empty_disk_slots"),
        !slots.is_zero(),
        "{metadata_json}"
    );
    slots.count()
}

/// A cold start boots the larger of the node's setting and the count the
/// sandbox recorded at its last boot. A sandbox with no record takes the
/// setting; with the setting at zero and no record it boots its root disk
/// alone and writes the metadata it wrote before the count existed. A setting
/// below the record, zero too, takes no slot away.
#[rstest::rstest]
#[case::no_setting_and_no_record(0, None, 0)]
#[case::the_setting_alone(2, None, 2)]
#[case::a_record_of_no_slot_under_a_setting(2, Some(0), 2)]
#[case::a_record_above_a_setting_of_zero(0, Some(3), 3)]
#[case::a_record_above_the_setting(2, Some(3), 3)]
#[case::a_setting_above_the_record(3, Some(2), 3)]
#[tokio::test]
async fn a_cold_start_boots_the_larger_of_the_setting_and_the_recorded_slots(
    #[case] setting: u8,
    #[case] recorded: Option<u8>,
    #[case] booted: u8,
) {
    let fixture = fixture(EmptyDiskSlots::new(setting).unwrap());
    if let Some(recorded) = recorded {
        record_a_boot_with(&fixture, EmptyDiskSlots::new(recorded).unwrap());
    }

    let error = cold_start(&fixture).await;

    assert_eq!(booted_slots(&fixture, &error), booted, "{error:?}");
    shut_down(fixture).await;
}

/// A record that cannot be parsed does not stop the start, which writes the
/// record anew: the sandbox boots the node's setting.
#[rstest::rstest]
#[case::no_setting(0)]
#[case::a_setting(2)]
#[tokio::test]
async fn a_cold_start_over_an_unreadable_record_boots_the_setting(#[case] setting: u8) {
    let fixture = fixture(EmptyDiskSlots::new(setting).unwrap());
    std::fs::write(fixture.sandbox_dir.join("metadata.json"), b"not a record").unwrap();

    let error = cold_start(&fixture).await;

    assert_eq!(booted_slots(&fixture, &error), setting, "{error:?}");
    shut_down(fixture).await;
}

/// The way out of a lost record is a stop and a start. A draining node refuses
/// that start until its drain is cancelled.
#[tokio::test]
async fn a_start_refused_on_a_draining_node_goes_on_after_the_cancel() {
    use crate::proto::drain_node_request::{Cancel, Drain, Op};
    let fixture = fixture(EmptyDiskSlots::new(2).unwrap());
    let drain_node = async |op| {
        let request =
            crate::service::activation_support::internal_request(crate::proto::DrainNodeRequest {
                generation: 1,
                op: Some(op),
            });
        fixture.service.drain_node(request).await.unwrap();
    };
    drain_node(Op::Drain(Drain { evacuate: false })).await;

    let refused = cold_start(&fixture).await;

    assert!(
        refused.message().contains("refusing the cold activation"),
        "{refused:?}"
    );
    assert!(fixture.asks.launched.lock().unwrap().is_empty());

    drain_node(Op::Cancel(Cancel {})).await;
    let error = cold_start(&fixture).await;

    assert_eq!(booted_slots(&fixture, &error), 2, "{error:?}");
    shut_down(fixture).await;
}

/// At a setting of zero a cold start reads the sandbox's record only as part
/// of reading the disk it keeps, and not at all without one.
#[rstest::rstest]
#[case::no_disk(false, 0)]
#[case::a_kept_disk(true, 1)]
#[tokio::test]
async fn at_no_slots_a_cold_start_reads_the_record_only_with_a_kept_disk(
    #[case] kept: bool,
    #[case] reads: usize,
) {
    use crate::service::tail_support::METADATA_READS;
    let fixture = fixture(EmptyDiskSlots::default());
    record_a_boot_with(&fixture, EmptyDiskSlots::default());
    if !kept {
        std::fs::remove_file(fixture.sandbox_dir.join("instance/rootfs.ext4")).unwrap();
    }
    let before = METADATA_READS.get();

    let error = cold_start(&fixture).await;

    assert_eq!(METADATA_READS.get() - before, reads, "{error:?}");
    assert_eq!(booted_slots(&fixture, &error), 0);
    shut_down(fixture).await;
}

/// Where there is no slot to count, a capture's check takes no database lock.
#[tokio::test]
async fn at_no_slots_and_no_count_a_capture_check_does_not_wait_for_the_database() {
    let fixture = fixture(EmptyDiskSlots::default());
    let service = &fixture.service;
    let row = crate::db::get_sandbox(&service.db.lock().unwrap(), &fixture.id)
        .unwrap()
        .unwrap();
    let held = service.db.lock().unwrap();
    let (answer, answers) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let row = &row;
        scope.spawn(move || {
            answer.send(service.refuse_donor_clone_without_slot_count(row).unwrap())?;
            answer.send(service.suspend_slot_count(row).unwrap())?;
            answer.send(service.base_snapshot_slot_count(row).unwrap())
        });
        let got: Vec<_> = (0..3)
            .map_while(|_| answers.recv_timeout(Duration::from_secs(5)).ok())
            .collect();
        // Released before the assertion, so that a check that waits can end.
        drop(held);
        assert_eq!(got, [None, None, None]);
    });
    shut_down(fixture).await;
}

/// The other captures refuse an unreadable launch count by name too, and the
/// next cold start records the count of its VM, at a setting of zero too.
#[tokio::test]
async fn an_unreadable_launch_count_refuses_captures_until_the_next_start() {
    let fixture = fixture(EmptyDiskSlots::default());
    record_a_boot_with(&fixture, EmptyDiskSlots::default());
    let service = &fixture.service;
    let row = || {
        crate::db::get_sandbox(&service.db.lock().unwrap(), &fixture.id)
            .unwrap()
            .unwrap()
    };
    service
        .db
        .lock()
        .unwrap()
        .execute("UPDATE sandboxes SET launched_empty_disk_slots = 'two'", [])
        .unwrap();
    let bad = row();

    for refused in [
        service.refuse_donor_clone_without_slot_count(&bad),
        service.suspend_slot_count(&bad),
        service.base_snapshot_slot_count(&bad),
    ] {
        let refused = refused.expect_err("an unreadable count is not saved as none");
        assert!(
            refused.message().contains("launch count in the database"),
            "{refused:?}"
        );
    }

    let error = cold_start(&fixture).await;

    assert_eq!(booted_slots(&fixture, &error), 0);
    shut_down(fixture).await;
}

/// A disk-only fork boots the slot count of the node it starts on, not the
/// count of its parent.
#[rstest::rstest]
#[case::a_parent_with_slots_on_a_node_without(2, 0)]
#[case::a_parent_without_slots_on_a_node_with(0, 1)]
#[case::a_parent_with_more_slots_than_the_node_gives(2, 1)]
#[tokio::test]
async fn a_disk_only_fork_boots_the_slots_of_its_node(#[case] parent: u8, #[case] setting: u8) {
    let fixture = fixture(EmptyDiskSlots::new(setting).unwrap());
    keep_a_disk(&fixture);
    let (mut meta, _) = crate::service::recovery_cross_node::tests::disk_artifact_meta();
    meta.sandbox_id = fixture.id.clone();
    meta.execution = meta
        .execution
        .map(|execution| execution.with_empty_disk_slots(EmptyDiskSlots::new(parent).unwrap()));
    crate::service::recovery_cross_node::publish_rebound_sandbox_artifact_metadata(
        &meta,
        &fixture.sandbox_dir,
    )
    .unwrap();

    let error = cold_start(&fixture).await;

    assert_eq!(booted_slots(&fixture, &error), setting, "{error:?}");
    shut_down(fixture).await;
}
