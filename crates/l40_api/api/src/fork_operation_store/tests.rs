use pplx_space_accounts::{OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};

use super::*;
use crate::fork_operations::{ForkRequest, ForkTargetConfig};
use pplx_space_db_test_fixtures::try_pg_test_db;

#[test]
fn leader_selection_prefers_an_existing_leader() {
    let earlier_unclaimed = OperationId::new();
    let existing_leader = OperationId::new();
    assert_eq!(
        choose_capture_leader(
            [
                (earlier_unclaimed, None),
                (existing_leader, Some(existing_leader)),
            ],
            OperationId::new(),
        ),
        existing_leader
    );
}

#[test]
fn leader_selection_uses_the_earliest_unclaimed_operation() {
    let first = OperationId::new();
    let second = OperationId::new();
    assert_eq!(
        choose_capture_leader([(first, None), (second, None)], OperationId::new()),
        first
    );
}

#[test]
fn published_artifact_leader_is_not_a_capture_candidate() {
    let mut candidate = ForkSandboxPayloadV1::new(
        SandboxId::new(),
        ForkRequest::from_wire(Some(60), Some(1)).unwrap(),
        "e2b.example.test".to_string(),
    );
    candidate.freeze_source(
        7,
        ForkSourceLifecycle::Started,
        ForkTargetConfig {
            volume_encryption: false,
            egress_profiles: Default::default(),
            added_egress_profiles: Default::default(),
            template: "seed:latest".parse().unwrap(),
            source_template_id: Some("seed".to_string()),
            runtime: None,
            env: Default::default(),
            metadata: Default::default(),
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy: None,
        },
        None,
    );
    candidate.resolve_fork_snapshot(SnapshotId::new(), Uuid::now_v7());

    assert!(!is_capture_candidate(
        &candidate,
        7,
        ForkSourceLifecycle::Started
    ));
}

#[test]
fn capture_candidate_must_match_the_frozen_source_lifecycle() {
    let mut candidate = ForkSandboxPayloadV1::new(
        SandboxId::new(),
        ForkRequest::from_wire(Some(60), Some(1)).unwrap(),
        "e2b.example.test".to_string(),
    );
    candidate.freeze_source(
        7,
        ForkSourceLifecycle::Paused,
        ForkTargetConfig {
            volume_encryption: false,
            egress_profiles: Default::default(),
            added_egress_profiles: Default::default(),
            template: "seed:latest".parse().unwrap(),
            source_template_id: Some("seed".to_string()),
            runtime: None,
            env: Default::default(),
            metadata: Default::default(),
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy: None,
        },
        None,
    );

    assert!(!is_capture_candidate(
        &candidate,
        7,
        ForkSourceLifecycle::Started
    ));
    assert!(is_capture_candidate(
        &candidate,
        7,
        ForkSourceLifecycle::Paused
    ));
}

#[test]
fn capture_leader_must_still_match_the_followers_frozen_source() {
    let mut leader = ForkSandboxPayloadV1::new(
        SandboxId::new(),
        ForkRequest::from_wire(Some(60), Some(1)).unwrap(),
        "e2b.example.test".to_string(),
    );
    leader.freeze_source(
        8,
        ForkSourceLifecycle::Started,
        ForkTargetConfig {
            volume_encryption: false,
            egress_profiles: Default::default(),
            added_egress_profiles: Default::default(),
            template: "seed:latest".parse().unwrap(),
            source_template_id: Some("seed".to_string()),
            runtime: None,
            env: Default::default(),
            metadata: Default::default(),
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy: None,
        },
        None,
    );

    assert!(!capture_leader_matches_source(
        &leader,
        7,
        ForkSourceLifecycle::Started
    ));
    assert!(capture_leader_matches_source(
        &leader,
        8,
        ForkSourceLifecycle::Started
    ));
}

#[test]
fn capture_followers_only_wait_for_non_terminal_leaders() {
    assert!(is_capture_pending_state(OperationState::Queued));
    assert!(is_capture_pending_state(OperationState::Running));
    for state in [
        OperationState::Succeeded,
        OperationState::Failed,
        OperationState::Canceled,
        OperationState::Expired,
    ] {
        assert!(!is_capture_pending_state(state));
    }
}

/// A leader state this build does not know is an error, not a terminal leader.
///
/// `OperationState` is open, so a plain `parse()` turns an unknown persisted
/// value into `Other(_)`; classified as "not pending" that would read as
/// `TerminalWithoutArtifact`, and a follower would clear a live newer leader's
/// claim and start a duplicate capture.
#[test]
fn an_unknown_leader_state_is_invalid_rather_than_terminal() {
    assert!(matches!(
        capture_leader_state_observation("running".to_string()),
        Ok(CaptureLeaderObservation::Pending)
    ));
    assert!(matches!(
        capture_leader_state_observation("failed".to_string()),
        Ok(CaptureLeaderObservation::TerminalWithoutArtifact)
    ));
    assert!(matches!(
        capture_leader_state_observation("hibernating".to_string()),
        Err(ForkOperationStoreError::InvalidLeaderState(state)) if state == "hibernating"
    ));
}

#[tokio::test]
async fn retiring_a_published_copy_removes_the_snapshot_and_orphans_its_location() {
    let Some(db) = try_pg_test_db().await.unwrap() else {
        return;
    };
    let org_id = OrgId::new();
    let user_id = UserId::new();
    let source_sandbox_id = SandboxId::new();
    crate::test_support::create_organization(
        &db.pool,
        org_id,
        &format!("Fork copy retirement {org_id}"),
        &format!("fork-copy-retirement-{}", org_id.as_uuid().simple()),
    )
    .await
    .unwrap();
    crate::test_support::create_member(
        &db.pool,
        user_id,
        org_id,
        &format!("fork-copy-retirement-{user_id}@example.com"),
        "unused",
        "Fork copy retirement",
    )
    .await
    .unwrap();
    crate::test_support::seed_sandbox(
        &db.pool,
        crate::test_support::SandboxSeed::new(
            source_sandbox_id,
            user_id,
            org_id,
            pplx_space_sandbox_model::SandboxLifecycle::Suspended,
        ),
    )
    .await
    .unwrap();

    let store = ForkOperationStore::new(db.pool.clone());
    let snapshot_id = SnapshotId::new();
    let storage_location_id = Uuid::now_v7();
    store
        .prepare_copied_artifact(PrepareCopiedArtifact {
            snapshot_id,
            storage_location_id,
            owner_sandbox_id: source_sandbox_id,
            org_id,
            destination_storage_uri: "s3://fork-copy-retirement/artifact",
        })
        .await
        .unwrap();
    assert!(
        store
            .mark_copied_artifact_ready(
                snapshot_id,
                storage_location_id,
                source_sandbox_id,
                128,
                "s3://fork-copy-retirement/artifact",
                None
            )
            .await
            .unwrap()
    );
    let target_sandbox_id = SandboxId::new();
    crate::test_support::seed_sandbox(
        &db.pool,
        crate::test_support::SandboxSeed {
            managed_by: pplx_space_node_model::SubstrateKind::Kubernetes,
            placement: crate::test_support::SeedPlacement::OnNode(None),
            ..crate::test_support::SandboxSeed::new(
                target_sandbox_id,
                user_id,
                org_id,
                pplx_space_sandbox_model::SandboxLifecycle::Started,
            )
        },
    )
    .await
    .unwrap();
    assert!(
        store
            .rebind_copied_artifact_owner(snapshot_id, source_sandbox_id, target_sandbox_id,)
            .await
            .unwrap()
    );
    let rebound_owner = pplx_space_snapshot_store::get(&db.pool, snapshot_id)
        .await
        .unwrap()
        .expect("the copied snapshot exists")
        .sandbox_id();
    assert_eq!(rebound_owner, target_sandbox_id);

    store
        .retire_copied_artifact(snapshot_id, storage_location_id)
        .await
        .unwrap();

    let snapshot_exists = pplx_space_snapshot_store::get(&db.pool, snapshot_id)
        .await
        .unwrap()
        .is_some();
    let location_orphaned =
        pplx_space_snapshot_store::orphan_locations::page(&db.pool, None, 100, None)
            .await
            .unwrap()
            .iter()
            .any(|location| location.id == storage_location_id);
    assert!(!snapshot_exists);
    assert!(location_orphaned);

    store
        .prepare_copied_artifact(PrepareCopiedArtifact {
            snapshot_id,
            storage_location_id,
            owner_sandbox_id: source_sandbox_id,
            org_id,
            destination_storage_uri: "s3://fork-copy-retirement/artifact",
        })
        .await
        .unwrap();
    // The snapshot's read joins its location by `snapshot_id`.
    let location_reattached = pplx_space_snapshot_store::get(&db.pool, snapshot_id)
        .await
        .unwrap()
        .and_then(|snapshot| snapshot.storage_location().cloned())
        .is_some_and(|location| {
            location.id() == storage_location_id && location.orphaned_at().is_none()
        });
    assert!(location_reattached);
}

#[tokio::test]
async fn ready_fork_copy_records_only_the_verified_class_for_its_route()
-> pplx_space_test_env::TestResult {
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
    use pplx_space_sandbox_model::SandboxLifecycle;
    use pplx_space_sql_locator::sql;

    use ForkDiskStorageClass::{Cold, Hot};

    const ROUTE: &str = "s3://snapshots/fork-copy";
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let owner = SandboxId::new();
    crate::test_support::seed_sandbox(
        &db.pool,
        crate::test_support::SandboxSeed::new(
            owner,
            UserId::from_uuid(SEED_USER_ID),
            org_id,
            SandboxLifecycle::Suspended,
        ),
    )
    .await?;
    let store = ForkOperationStore::new(db.pool.clone());
    let prepare = |snapshot_id, storage_location_id| {
        store.prepare_copied_artifact(PrepareCopiedArtifact {
            snapshot_id,
            storage_location_id,
            owner_sandbox_id: owner,
            org_id,
            destination_storage_uri: ROUTE,
        })
    };
    let read = |snapshot_id: SnapshotId, location_id: Uuid| {
        sqlx::query_as::<_, (String, Option<String>)>(sql!(
            "SELECT s.state, l.storage_class FROM snapshots s
             JOIN snapshot_storage_locations l ON l.snapshot_id = s.id
             WHERE s.id = $1 AND l.id = $2 AND l.orphaned_at IS NULL"
        ))
        .bind(snapshot_id)
        .bind(location_id)
        .fetch_one(&db.pool)
    };

    let ordinary = (SnapshotId::new(), Uuid::now_v7());
    prepare(ordinary.0, ordinary.1).await?;
    assert!(
        store
            .mark_copied_artifact_ready(ordinary.0, ordinary.1, owner, 42, ROUTE, None)
            .await?
    );
    assert_eq!(read(ordinary.0, ordinary.1).await?, ("ready".into(), None));

    let (snapshot, location) = (SnapshotId::new(), Uuid::now_v7());
    prepare(snapshot, location).await?;
    for (route, class, accepted, state, expected) in [
        ("s3://snapshots/wrong-route", Cold, false, "creating", None),
        (ROUTE, Cold, true, "ready", Some("cold")),
        (ROUTE, Cold, true, "ready", Some("cold")),
        (ROUTE, Hot, false, "ready", Some("cold")),
    ] {
        assert_eq!(
            store
                .mark_copied_artifact_ready(snapshot, location, owner, 42, route, Some(class))
                .await?,
            accepted,
        );
        let (actual_state, actual_class) = read(snapshot, location).await?;
        assert_eq!(
            (actual_state.as_str(), actual_class.as_deref()),
            (state, expected)
        );
    }

    store.retire_copied_artifact(snapshot, location).await?;
    prepare(snapshot, location).await?;
    assert_eq!(read(snapshot, location).await?, ("creating".into(), None));
    Ok(())
}

#[tokio::test]
async fn live_capture_resolves_its_published_snapshot_artifact() {
    let Some(db) = try_pg_test_db().await.unwrap() else {
        return;
    };
    let org_id = OrgId::new();
    let user_id = UserId::new();
    let sandbox_id = SandboxId::new();
    let snapshot_id = SnapshotId::new();
    let local_artifact_id = LocalArtifactId::new();
    crate::test_support::create_organization(
        &db.pool,
        org_id,
        &format!("Fork artifact selection {org_id}"),
        &format!("fork-artifact-selection-{}", org_id.as_uuid().simple()),
    )
    .await
    .unwrap();
    crate::test_support::create_member(
        &db.pool,
        user_id,
        org_id,
        &format!("fork-artifact-selection-{user_id}@example.com"),
        "unused",
        "Fork artifact selection",
    )
    .await
    .unwrap();
    crate::test_support::seed_sandbox(
        &db.pool,
        crate::test_support::SandboxSeed::new(
            sandbox_id,
            user_id,
            org_id,
            pplx_space_sandbox_model::SandboxLifecycle::Suspended,
        ),
    )
    .await
    .unwrap();
    let storage_location_id = crate::test_support::insert_snapshot(
        &db.pool,
        &pplx_space_snapshot_store::NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            pplx_space_snapshot_model::SnapshotKind::Disk,
            pplx_space_snapshot_model::SnapshotState::Ready,
            org_id,
            "s3://fork-artifact-selection/artifact?region=us-east-1"
                .parse()
                .unwrap(),
        )
        .with_artifact(
            pplx_space_snapshot_store::SnapshotArtifact::new(
                Some(local_artifact_id),
                pplx_space_snapshot_model::ArtifactKind::Disk,
                pplx_space_snapshot_model::ArtifactOrigin::Snapshot,
                Some("fork-selection-regression".parse().unwrap()),
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();

    let artifact = ForkOperationStore::new(db.pool.clone())
        .ready_artifact_for_local_id(sandbox_id, local_artifact_id)
        .await
        .unwrap()
        .expect("the exact operation snapshot must resolve after upload");
    assert_eq!(artifact.snapshot_id, snapshot_id);
    assert_eq!(artifact.storage_location_id, storage_location_id);

    let fenced = ForkOperationStore::new(db.pool.clone())
        .ready_artifact(snapshot_id, storage_location_id)
        .await
        .unwrap()
        .expect("the persisted snapshot and location must remain resolvable");
    assert_eq!(fenced, artifact);
}

/// Forks of one source elect one capture leader whichever id form each
/// names the source by: a bare-UUID row from before the `sbx_` form and a
/// newer `sbx_` row, in either order, are candidates for the same leader.
#[tokio::test]
async fn capture_leader_election_spans_both_target_id_forms() {
    let Some(db) = try_pg_test_db().await.unwrap() else {
        return;
    };
    let org_id = OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID);
    let frozen = |source| {
        let mut payload = ForkSandboxPayloadV1::new(
            source,
            ForkRequest::from_wire(Some(60), Some(1)).unwrap(),
            "e2b.example.test".to_string(),
        );
        payload.freeze_source(
            7,
            ForkSourceLifecycle::Started,
            ForkTargetConfig {
                volume_encryption: false,
                egress_profiles: Default::default(),
                added_egress_profiles: Default::default(),
                template: "seed:latest".parse().unwrap(),
                source_template_id: Some("seed".to_string()),
                runtime: None,
                env: Default::default(),
                metadata: Default::default(),
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
                auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
                network_policy: None,
            },
            None,
        );
        payload
    };
    let store = ForkOperationStore::new(db.pool.clone());
    for earlier_is_public in [false, true] {
        let source = SandboxId::new();
        let bare = source.to_string();
        let public = pplx_space_public_api::PublicSandboxId::from(source).to_string();
        let (earlier_target, claimed_target) = if earlier_is_public {
            (public, bare)
        } else {
            (bare, public)
        };
        let earlier = OperationId::new();
        let claimed = OperationId::new();
        let claim_token = format!("capture-election-{claimed}");
        let payload_json = serde_json::to_value(ForkSandboxPayload::v1(frozen(source))).unwrap();
        // The earlier fork is recorded first; the later one is recorded and
        // claimed.
        for (operation_id, target_id) in [(earlier, &earlier_target), (claimed, &claimed_target)] {
            pplx_space_public_operation_store::operations::insert(
                &db.pool,
                pplx_space_public_operation_store::operations::NewOperation {
                    operation_id,
                    org_id,
                    actor_user_id: None,
                    api_product: crate::public_operations::ApiProduct::Native.as_str(),
                    kind: pplx_space_public_api::OperationKind::ForkSandbox,
                    target_type: Some(&pplx_space_public_api::OperationTargetType::Sandbox),
                    target_id: Some(target_id),
                    payload_json: payload_json.clone(),
                    gc_after_days: 7,
                    traceparent: None,
                },
            )
            .await
            .unwrap();
        }
        pplx_space_public_operation_store::operations::claim_created(
            &mut *db.pool.acquire().await.unwrap(),
            claimed,
            &claim_token,
        )
        .await
        .unwrap();
        let operation = ClaimedPublicOperation {
            id: claimed,
            org_id,
            actor_user_id: None,
            api_product: crate::public_operations::ApiProduct::Native,
            kind: pplx_space_public_api::OperationKind::ForkSandbox,
            target_type: Some(pplx_space_public_api::OperationTargetType::Sandbox),
            target_id: Some(claimed_target.clone()),
            payload: payload_json.clone(),
            attempts: 1,
            claim_generation: 1,
            traceparent: None,
            age_at_first_claim_secs: None,
        };

        let mut payload = frozen(source);
        let leader = store
            .select_capture_leader(&claim_token, &operation, &mut payload)
            .await
            .unwrap();

        assert_eq!(
            leader, earlier,
            "the earlier fork must lead the later one (earlier_is_public: {earlier_is_public})"
        );
        assert_eq!(payload.capture_operation_id(), Some(earlier));
    }
}
