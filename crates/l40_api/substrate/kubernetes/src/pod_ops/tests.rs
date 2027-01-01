use std::ffi::OsStr;

use pplx_space_common_grpc::internal_transport::{CA_ENV, INSECURE_DEV_ENV};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Identity, Server, ServerTlsConfig};

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use k8s_openapi::api::core::v1::PodStatus;
use kube::error::Status;
use pplx_space_sandbox_pod::{SANDBOX_EXECUTION_GENERATION_ANNOTATION, SANDBOX_ID_ANNOTATION};

use super::*;

#[test]
fn wake_receipt_keeps_legacy_guest_shape_separate_from_verified_dimensions() {
    for (verified, memory_verified) in [(false, false), (true, false), (true, true)] {
        let outcome = wake::SelectedWakeOutcome {
            dispatch: WakeDispatchStatus::MayHaveLanded,
            landed: true,
            pod_ip: None,
            effective_shape: Some(pplx_space_sbx_mgr_client::proto::SandboxEffectiveShape {
                vcpu: Some(8),
                memory_mib: Some(4096),
                applied_vcpu: verified.then_some(2),
                applied_memory_mib: memory_verified.then_some(4096),
            }),
        };
        let event = outcome.record(SandboxEventDetails::default(), None);
        assert_eq!(event.effective_vcpu.as_deref(), Some("8"));
        assert_eq!(event.effective_memory_mib.as_deref(), Some("4096"));
        assert_eq!(event.applied_vcpu.as_deref(), verified.then_some("2"));
        assert_eq!(
            event.applied_memory_mib.as_deref(),
            memory_verified.then_some("4096")
        );
    }
}

#[test]
fn wake_receipt_fallback_records_only_verified_readiness_dimensions() {
    let outcome = wake::SelectedWakeOutcome {
        dispatch: WakeDispatchStatus::MayHaveLanded,
        landed: false,
        pod_ip: None,
        effective_shape: None,
    };
    for memory_mib in [Some(512), None] {
        let ready = pplx_space_substrate::AppliedSandboxResources {
            vcpu: Some(1),
            memory_mib,
        };
        let event = outcome.record(SandboxEventDetails::default(), Some(ready));
        assert_eq!(event.applied_vcpu.as_deref(), Some("1"));
        assert_eq!(
            event.applied_memory_mib.as_deref(),
            memory_mib.map(|_| "512")
        );
        assert!(event.effective_vcpu.is_none());
    }
    let unknown = outcome.record(SandboxEventDetails::default(), None);
    assert!(unknown.applied_vcpu.is_none() && unknown.applied_memory_mib.is_none());
}

#[test]
fn activation_assignment_retains_the_database_canonical_id_across_clones() {
    let requested_id = SandboxActivationAttemptId::from_uuid(
        Uuid::parse_str("019c0000-0000-7000-8000-000000000001").unwrap(),
    );
    let assigned_id = SandboxActivationAttemptId::from_uuid(
        Uuid::parse_str("019c0000-0000-7000-8000-000000000002").unwrap(),
    );
    let assignment = ActivationAttemptAssignment::new(
        requested_id,
        SandboxTransitionTargetState::Started,
        pplx_space_substrate::KeyResolution::Unresolved,
    );

    assignment
        .clone()
        .record_assigned(assigned_id, 1, "space-sbx-a-g1");

    assert_eq!(assignment.assigned_id(), Some(assigned_id));
    assert_eq!(assignment.assigned(), Some((assigned_id, 1)));
    assert_eq!(
        assignment.assigned_pod_name().as_deref(),
        Some("space-sbx-a-g1")
    );
    assert_eq!(assignment.assigned_or_requested(), assigned_id);

    let replacement_id = SandboxActivationAttemptId::new_after(assigned_id)
        .expect("test activation identity has a successor");
    assignment
        .clone()
        .record_assigned(replacement_id, 2, "space-sbx-a-g2");
    assert_eq!(assignment.assigned_id(), Some(replacement_id));
    assert_eq!(assignment.assigned(), Some((replacement_id, 2)));
    assert_eq!(
        assignment.assigned_pod_name().as_deref(),
        Some("space-sbx-a-g2")
    );
    assert_eq!(assignment.assigned_or_requested(), replacement_id);
}

#[test]
fn lingering_sandbox_pod_names_selects_only_strictly_older_generations() {
    let sandbox_id = SandboxId::new();
    let other_sandbox = Uuid::now_v7();
    let annotated = |name: &str, id: SandboxId, generation: Option<&str>| {
        let mut annotations =
            std::collections::BTreeMap::from([(SANDBOX_ID_ANNOTATION.to_string(), id.to_string())]);
        if let Some(generation) = generation {
            annotations.insert(
                SANDBOX_EXECUTION_GENERATION_ANNOTATION.to_string(),
                generation.to_string(),
            );
        }
        SandboxPodView::from(Pod {
            metadata: kube::api::ObjectMeta {
                name: Some(name.to_string()),
                annotations: Some(annotations),
                ..Default::default()
            },
            ..Default::default()
        })
    };

    let ours_current = annotated("space-sbx-x-g3", sandbox_id, Some("3"));
    let ours_stale = annotated("space-sbx-x-g2", sandbox_id, Some("2"));
    // A concurrent request superseded this claim: its newer pod must
    // survive the sweep (a name-only exclusion would delete it).
    let ours_newer = annotated("space-sbx-x-g4", sandbox_id, Some("4"));
    // No parseable generation: conservatively skipped.
    let ours_ungenerationed = annotated("space-sbx-x-mystery", sandbox_id, None);
    let foreign = annotated(
        "space-sbx-y-g1",
        SandboxId::from_uuid(other_sandbox),
        Some("1"),
    );

    let lingering = lingering_sandbox_pod_names(
        [
            &ours_current,
            &ours_stale,
            &ours_newer,
            &ours_ungenerationed,
            &foreign,
        ],
        sandbox_id,
        3,
    );

    assert_eq!(lingering, vec!["space-sbx-x-g2".to_string()]);
}

#[test]
fn classify_precondition_reread_covers_all_post_conflict_shapes() {
    use k8s_openapi::api::core::v1::{
        Affinity, NodeAffinity, NodeSelector, NodeSelectorRequirement, NodeSelectorTerm,
        PodCondition, PodSpec, PodStatus,
    };

    let required_pin = || {
        Some(Affinity {
            node_affinity: Some(NodeAffinity {
                required_during_scheduling_ignored_during_execution: Some(NodeSelector {
                    node_selector_terms: vec![NodeSelectorTerm {
                        match_fields: Some(vec![NodeSelectorRequirement {
                            key: "metadata.name".to_string(),
                            operator: "In".to_string(),
                            values: Some(vec!["source-node".to_string()]),
                        }]),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let unschedulable_status = || {
        Some(PodStatus {
            conditions: Some(vec![PodCondition {
                type_: "PodScheduled".to_string(),
                status: "False".to_string(),
                reason: Some("Unschedulable".to_string()),
                ..Default::default()
            }]),
            ..Default::default()
        })
    };
    let pod = |node_name: Option<&str>, pinned: bool, unschedulable: bool| Pod {
        metadata: kube::api::ObjectMeta {
            uid: Some("uid-2".to_string()),
            resource_version: Some("rv-2".to_string()),
            ..Default::default()
        },
        spec: Some(PodSpec {
            node_name: node_name.map(str::to_string),
            affinity: pinned.then(required_pin).flatten(),
            ..Default::default()
        }),
        status: unschedulable.then(unschedulable_status).flatten(),
    };

    // Absent -> fall through to the successor POST.
    assert_eq!(
        classify_precondition_reread(None, Some("source-node"), "uid-2"),
        PreconditionReread::Absent
    );
    // Bound on the source -> retain, same-node.
    assert_eq!(
        classify_precondition_reread(
            Some(&SandboxPodView::from(pod(Some("source-node"), true, false))),
            Some("source-node"),
            "uid-2",
        ),
        PreconditionReread::Retain { cross_node: false }
    );
    // Bound on a shortlist fallback -> retain, cross-node.
    assert_eq!(
        classify_precondition_reread(
            Some(&SandboxPodView::from(pod(Some("other-node"), true, false))),
            Some("source-node"),
            "uid-2",
        ),
        PreconditionReread::Retain { cross_node: true }
    );
    // Unpinned, unbound -> concurrent cross-node successor, retain.
    assert_eq!(
        classify_precondition_reread(
            Some(&SandboxPodView::from(pod(None, false, false))),
            Some("source-node"),
            "uid-2",
        ),
        PreconditionReread::Retain { cross_node: true }
    );
    // Still required-pinned + Unschedulable on the SAME UID -> retry with fresh
    // identity, never retained (regression guard for the status-only RV bump).
    assert_eq!(
        classify_precondition_reread(
            Some(&SandboxPodView::from(pod(None, true, true))),
            Some("source-node"),
            "uid-2",
        ),
        PreconditionReread::RetryDelete {
            uid: "uid-2".to_string(),
            resource_version: "rv-2".to_string(),
        }
    );
    // Still required-pinned with an undecided verdict on the SAME UID -> defer
    // without deleting in the state the initial check refuses.
    assert_eq!(
        classify_precondition_reread(
            Some(&SandboxPodView::from(pod(None, true, false))),
            Some("source-node"),
            "uid-2",
        ),
        PreconditionReread::Indeterminate
    );
    // Different UID while still required-pinned + unbound -> foreign successor,
    // never retried against the foreign UID.
    assert_eq!(
        classify_precondition_reread(
            Some(&SandboxPodView::from(pod(None, true, true))),
            Some("source-node"),
            "uid-1",
        ),
        PreconditionReread::ForeignPinned
    );
    assert_eq!(
        classify_precondition_reread(
            Some(&SandboxPodView::from(pod(None, true, false))),
            Some("source-node"),
            "uid-1",
        ),
        PreconditionReread::ForeignPinned
    );
    // Still required-pinned but the apiserver exposed no UID/RV to
    // precondition on -> Indeterminate, never Absent: deferring is
    // fail-closed, whereas treating it as Absent would POST a successor
    // past a pod that may still exist.
    let pinned_without_identity = |uid: Option<&str>, resource_version: Option<&str>| Pod {
        metadata: kube::api::ObjectMeta {
            uid: uid.map(str::to_string),
            resource_version: resource_version.map(str::to_string),
            ..Default::default()
        },
        spec: Some(PodSpec {
            affinity: required_pin(),
            ..Default::default()
        }),
        status: Some(PodStatus {
            conditions: Some(vec![PodCondition {
                type_: "PodScheduled".to_string(),
                status: "False".to_string(),
                reason: Some("Unschedulable".to_string()),
                ..Default::default()
            }]),
            ..Default::default()
        }),
    };
    assert_eq!(
        classify_precondition_reread(
            Some(&SandboxPodView::from(pinned_without_identity(
                Some("uid-2"),
                None
            ))),
            Some("source-node"),
            "uid-2",
        ),
        PreconditionReread::Indeterminate,
        "a pinned, unbound pod missing its resourceVersion must defer, not POST a successor"
    );
    assert_eq!(
        classify_precondition_reread(
            Some(&SandboxPodView::from(pinned_without_identity(
                None,
                Some("rv-2")
            ))),
            Some("source-node"),
            "uid-2",
        ),
        PreconditionReread::Indeterminate,
        "a pinned, unbound pod missing its UID must defer, not POST a successor"
    );
    let mut deleting = pod(Some("other-node"), false, false);
    deleting.metadata.deletion_timestamp =
        Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
            k8s_openapi::jiff::Timestamp::UNIX_EPOCH,
        ));
    let mut failed = pod(None, false, false);
    failed.status = Some(PodStatus {
        phase: Some("Failed".to_string()),
        ..Default::default()
    });
    let mut failed_pinned = pod(None, true, true);
    failed_pinned.status = Some(PodStatus {
        phase: Some("Failed".to_string()),
        ..Default::default()
    });
    for non_live in [deleting, failed, failed_pinned] {
        assert_eq!(
            classify_precondition_reread(
                Some(&SandboxPodView::from(non_live)),
                Some("source-node"),
                "uid-2",
            ),
            PreconditionReread::NonLive
        );
    }
}

#[test]
fn restore_placement_sample_reflects_pin_shape() {
    use crate::metrics::sandbox::restore::{RestorePlacement, SourcePin};

    // On-demand carries no placement decision.
    assert!(restore_placement_sample(&PodCreateContext::OnDemand, true).is_none());

    // Portable restore, hard-pin on -> required affinity, same node.
    let portable = PodCreateContext::Restore(RestoreContext::UserRestore {
        suspend_restore_storage_uri: Some("s3://bucket/key"),
        suspend_restore_source_node: Some("source-node"),
        direct_node_name: None,
        preferred_node_name: Some("source-node"),
        runtime_upgrade: None,
    });
    let required = restore_placement_sample(&portable, true).unwrap();
    assert_eq!(required.placement, RestorePlacement::SameNode);
    assert_eq!(required.pin, SourcePin::RequiredAffinity);
    assert!(required.local_snapshot_present);

    // Same inputs, hard-pin off -> preferred affinity.
    let preferred = restore_placement_sample(&portable, false).unwrap();
    assert_eq!(preferred.pin, SourcePin::PreferredAffinity);
    assert_eq!(preferred.placement, RestorePlacement::SameNode);

    // Local-only restore (no S3) -> spec.nodeName pin.
    let local = PodCreateContext::Restore(RestoreContext::UserRestore {
        suspend_restore_storage_uri: None,
        suspend_restore_source_node: Some("source-node"),
        direct_node_name: Some("source-node"),
        preferred_node_name: None,
        runtime_upgrade: None,
    });
    let local_sample = restore_placement_sample(&local, true).unwrap();
    assert_eq!(local_sample.pin, SourcePin::NodeName);
    assert_eq!(local_sample.placement, RestorePlacement::SameNode);

    // Storage-only restore (source unknown) -> cross-node, no pin.
    let storage_only = PodCreateContext::Restore(RestoreContext::UserRestore {
        suspend_restore_storage_uri: Some("s3://bucket/key"),
        suspend_restore_source_node: None,
        direct_node_name: None,
        preferred_node_name: None,
        runtime_upgrade: None,
    });
    let cross = restore_placement_sample(&storage_only, true).unwrap();
    assert_eq!(cross.placement, RestorePlacement::CrossNode);
    assert_eq!(cross.pin, SourcePin::None);
    assert!(!cross.local_snapshot_present);

    // Evacuation always drops the pin -> cross-node.
    let evac = PodCreateContext::Restore(RestoreContext::Evacuation {
        stopped_materialization: None,
        suspend_restore_storage_uri: Some("s3://bucket/key"),
        extra_tolerations: &[],
        extra_required_affinity: None,
    });
    let evac_sample = restore_placement_sample(&evac, true).unwrap();
    assert_eq!(evac_sample.placement, RestorePlacement::CrossNode);
    assert_eq!(evac_sample.pin, SourcePin::None);
}

fn pod_with_phase(phase: &str) -> Pod {
    Pod {
        status: Some(PodStatus {
            phase: Some(phase.to_string()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn kube_api_error(code: u16) -> KubeError {
    KubeError::Api(
        Status::failure("synthetic kube API error", "Synthetic")
            .with_code(code)
            .boxed(),
    )
}

fn routable_pod(sandbox_id: SandboxId, generation: i64) -> Pod {
    let mut annotations = std::collections::BTreeMap::new();
    annotations.insert(SANDBOX_ID_ANNOTATION.to_string(), sandbox_id.to_string());
    annotations.insert(
        SANDBOX_EXECUTION_GENERATION_ANNOTATION.to_string(),
        generation.to_string(),
    );
    Pod {
        metadata: kube::api::ObjectMeta {
            annotations: Some(annotations),
            uid: Some("pod-uid-1".to_string()),
            ..Default::default()
        },
        spec: Some(k8s_openapi::api::core::v1::PodSpec {
            node_name: Some("worker-1".to_string()),
            ..Default::default()
        }),
        status: Some(PodStatus {
            phase: Some("Running".to_string()),
            pod_ip: Some("10.90.0.9".to_string()),
            ..Default::default()
        }),
    }
}

/// The full acceptance path: matching annotations, Running, not deleting,
/// IP present -> the identity the execution row is hydrated with.
#[test]
fn restored_pod_routability_accepts_matching_running_pod() {
    let sandbox_id = SandboxId::new();
    let identity = restored_pod_routability(
        &SandboxPodView::from(routable_pod(sandbox_id, 2)),
        sandbox_id,
        2,
    )
    .expect("matching Running pod with IP is routable");
    assert_eq!(identity.pod_ip, "10.90.0.9");
    assert_eq!(identity.pod_uid, "pod-uid-1");
    assert_eq!(identity.node_name, "worker-1");
}

/// Every single-field violation must reject: the hydration write is
/// truth-copying, so any mismatch means there is no truth to copy.
#[test]
fn restored_pod_routability_rejects_every_mismatch() {
    let sandbox_id = SandboxId::new();

    // Wrong sandbox id (a name collision must never vouch).
    assert!(
        restored_pod_routability(
            &SandboxPodView::from(routable_pod(SandboxId::new(), 2)),
            sandbox_id,
            2
        )
        .is_none()
    );

    // Stale prior-generation pod.
    assert!(
        restored_pod_routability(
            &SandboxPodView::from(routable_pod(sandbox_id, 1)),
            sandbox_id,
            2
        )
        .is_none()
    );

    // Not Running.
    let mut pending = routable_pod(sandbox_id, 2);
    pending.status.as_mut().unwrap().phase = Some("Pending".to_string());
    assert!(
        restored_pod_routability(&SandboxPodView::from(pending.clone()), sandbox_id, 2).is_none()
    );

    // Being deleted.
    let mut deleting = routable_pod(sandbox_id, 2);
    deleting.metadata.deletion_timestamp =
        Some(serde_json::from_str("\"2026-07-14T00:00:00Z\"").unwrap());
    assert!(
        restored_pod_routability(&SandboxPodView::from(deleting.clone()), sandbox_id, 2).is_none()
    );

    // No IP yet.
    let mut no_ip = routable_pod(sandbox_id, 2);
    no_ip.status.as_mut().unwrap().pod_ip = None;
    assert!(
        restored_pod_routability(&SandboxPodView::from(no_ip.clone()), sandbox_id, 2).is_none()
    );

    // Missing node name or UID.
    let mut no_node = routable_pod(sandbox_id, 2);
    no_node.spec.as_mut().unwrap().node_name = None;
    let mut no_uid = routable_pod(sandbox_id, 2);
    no_uid.metadata.uid = None;
    for bad in [no_node, no_uid] {
        assert!(restored_pod_routability(&SandboxPodView::from(bad), sandbox_id, 2).is_none());
    }

    // No annotations at all.
    let mut bare = routable_pod(sandbox_id, 2);
    bare.metadata.annotations = None;
    assert!(restored_pod_routability(&SandboxPodView::from(bare.clone()), sandbox_id, 2).is_none());

    // Unparseable generation annotation.
    let mut garbled = routable_pod(sandbox_id, 2);
    garbled.metadata.annotations.as_mut().unwrap().insert(
        SANDBOX_EXECUTION_GENERATION_ANNOTATION.to_string(),
        "x".to_string(),
    );
    assert!(
        restored_pod_routability(&SandboxPodView::from(garbled.clone()), sandbox_id, 2).is_none()
    );
}

#[test]
fn user_restore_without_ready_remote_snapshot_keeps_source_node_local_path() {
    match parse_pod_create_context(
        SandboxId::new(),
        2,
        "restoring",
        true,
        None,
        Some("source-node"),
        None,
    ) {
        Ok(PodCreateContext::Restore(RestoreContext::UserRestore {
            suspend_restore_source_node,
            direct_node_name,
            preferred_node_name,
            ..
        })) => {
            assert_eq!(suspend_restore_source_node, Some("source-node"));
            assert_eq!(direct_node_name, Some("source-node"));
            assert_eq!(preferred_node_name, None);
        }
        _ => panic!("local-only restore must use its captured source node"),
    }
}

/// The pre-flight that keeps a local-only restore off a node the boundary
/// excludes runs only where `direct_node_name` reports a pre-bound node, so a
/// mapping that lost the local-restore arm would silently disable the check
/// while every placement test still passed. Pinned per context, alongside the
/// metric path each one books — though see the note on the portable-restore
/// case, whose path assertion restates its match arm rather than pinning it
/// independently.
#[test]
fn pre_bound_node_and_metric_path_are_reported_per_context() {
    let on_demand = PodCreateContext::OnDemand;
    assert_eq!(on_demand.direct_node_name(), None);
    assert_eq!(
        on_demand.node_group_resolve_path(),
        NodeGroupResolvePath::Materialize
    );

    // The only shape that pre-binds: a restore with no portable snapshot, so
    // its bytes exist on the source node and nowhere else.
    let local_restore = PodCreateContext::Restore(RestoreContext::UserRestore {
        suspend_restore_storage_uri: None,
        suspend_restore_source_node: Some("source-node"),
        direct_node_name: Some("source-node"),
        preferred_node_name: None,
        runtime_upgrade: None,
    });
    assert_eq!(local_restore.direct_node_name(), Some("source-node"));
    assert_eq!(
        local_restore.node_group_resolve_path(),
        NodeGroupResolvePath::Restore
    );

    // A portable restore prefers its source and is placed by the scheduler
    // inside the candidate set, so there is nothing to pre-check.
    let portable_restore = PodCreateContext::Restore(RestoreContext::UserRestore {
        suspend_restore_storage_uri: Some("s3://bucket/key"),
        suspend_restore_source_node: Some("source-node"),
        direct_node_name: None,
        preferred_node_name: Some("source-node"),
        runtime_upgrade: None,
    });
    assert_eq!(portable_restore.direct_node_name(), None);
    // Both restore shapes book the same path: the pre-flight is what differs
    // between them, not the resolve. Not an independent pin — the mapping
    // matches `UserRestore { .. }` without reading a field, so this cannot fail
    // while the assertion above passes. It is here to fail loudly if that arm
    // is ever split per shape.
    assert_eq!(
        portable_restore.node_group_resolve_path(),
        NodeGroupResolvePath::Restore
    );

    let evacuation = PodCreateContext::Restore(RestoreContext::Evacuation {
        stopped_materialization: None,
        suspend_restore_storage_uri: Some("s3://bucket/key"),
        extra_tolerations: &[],
        extra_required_affinity: None,
    });
    assert_eq!(evacuation.direct_node_name(), None);
    assert_eq!(
        evacuation.node_group_resolve_path(),
        NodeGroupResolvePath::Evacuation
    );
}

#[test]
fn created_sandbox_without_preferred_node_renders_on_demand_pod() {
    match parse_pod_create_context(SandboxId::new(), 1, "created", false, None, None, None) {
        Ok(PodCreateContext::OnDemand) => {}
        Ok(PodCreateContext::Restore(_)) => {
            panic!("created sandbox must not carry restore pod intent")
        }
        Err(err) => panic!("created sandbox pod rendering failed: {err}"),
    }
}

#[test]
fn terminal_cleanup_requires_uncached_terminal_or_missing_pod() {
    let running = pod_with_phase("Running");
    let failed = pod_with_phase("Failed");

    assert_eq!(
        terminal_cleanup_phase_after_uncached_check(
            TerminalPodPhase::Succeeded,
            Some(&SandboxPodView::from(running.clone())),
        ),
        None,
        "a stale cached terminal phase must not clear tracking for an authoritative running pod"
    );
    assert_eq!(
        terminal_cleanup_phase_after_uncached_check(
            TerminalPodPhase::Succeeded,
            Some(&SandboxPodView::from(failed.clone()))
        ),
        Some(TerminalPodPhase::Failed),
        "authoritative terminal truth should drive cleanup/logging"
    );
    assert_eq!(
        terminal_cleanup_phase_after_uncached_check(TerminalPodPhase::Succeeded, None),
        Some(TerminalPodPhase::Succeeded),
        "an authoritatively missing pod can safely clear stale tracking"
    );
}

#[test]
fn successful_terminal_publication_grace_is_bounded() {
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": "sandbox", "namespace": "space" },
        "status": {
            "phase": "Succeeded",
            "containerStatuses": [{
                "name": "sandbox",
                "image": "space-node-stack:test",
                "imageID": "space-node-stack@test",
                "ready": false,
                "restartCount": 0,
                "state": {
                    "terminated": {
                        "exitCode": 0,
                        "finishedAt": "2026-08-06T00:00:00Z"
                    }
                }
            }]
        }
    }))
    .expect("test pod must decode");
    let within_grace = "2026-08-06T00:02:00Z"
        .parse::<jiff::Timestamp>()
        .expect("test time must parse");
    let after_grace = "2026-08-06T00:03:01Z"
        .parse::<jiff::Timestamp>()
        .expect("test time must parse");

    assert_eq!(
        succeeded_pod_publication_grace_remaining(&SandboxPodView::from(pod.clone()), within_grace),
        Some(Duration::from_secs(60))
    );
    assert_eq!(
        succeeded_pod_publication_grace_remaining(&SandboxPodView::from(pod.clone()), after_grace),
        None,
        "an old successful pod must fall through to genuine missing-source recovery"
    );
}

#[test]
fn kube_api_throttling_maps_to_retryable_substrate_timeout() {
    let err = kube_error_for_substrate("failed to verify cached sandbox pod", kube_api_error(429));

    assert!(
        matches!(
            err,
            SubstrateError::Timeout {
                ref message,
                phase: None
            } if message.contains("Kubernetes API throttling")
        ),
        "Kube 429 must stay retryable instead of becoming opaque 500: {err:?}"
    );
}

#[test]
fn kube_api_not_found_is_not_throttling() {
    assert!(!is_kube_api_throttling_error(&kube_api_error(404)));
}

#[test]
fn non_transient_kube_api_error_maps_to_failed_substrate_error() {
    let err = kube_error_for_substrate("failed to query K8s pod", kube_api_error(422));

    assert!(
        matches!(err, SubstrateError::Failed { .. }),
        "non-transient kube errors should still surface as substrate failures: {err:?}"
    );
}

#[test]
fn kube_api_server_error_maps_to_retryable_substrate_timeout() {
    let err = kube_error_for_substrate("failed to resolve selected Wake pod", kube_api_error(503));

    assert!(
        matches!(
            err,
            SubstrateError::Timeout {
                ref message,
                phase: None
            } if message.contains("transient Kubernetes API failure")
        ),
        "Kube 5xx must retry through the lifecycle deadline: {err:?}"
    );
}

#[tokio::test]
async fn delete_throttling_retry_retries_429_until_success() {
    let calls = Arc::new(AtomicUsize::new(0));

    let result = retry_kube_throttling("test_delete", || {
        let calls = Arc::clone(&calls);
        async move {
            let prior = calls.fetch_add(1, Ordering::SeqCst);
            if prior + 1 < K8S_THROTTLE_RETRY_ATTEMPTS {
                Err(kube_api_error(429))
            } else {
                Ok(())
            }
        }
    })
    .await;

    result.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), K8S_THROTTLE_RETRY_ATTEMPTS);
}

#[tokio::test]
async fn delete_throttling_retry_stops_after_bounded_429_budget() {
    let calls = Arc::new(AtomicUsize::new(0));

    let result = retry_kube_throttling("test_delete", || {
        let calls = Arc::clone(&calls);
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(kube_api_error(429))
        }
    })
    .await;

    assert!(matches!(result, Err(ref err) if is_kube_api_throttling_error(err)));
    assert_eq!(calls.load(Ordering::SeqCst), K8S_THROTTLE_RETRY_ATTEMPTS);
}

#[tokio::test]
async fn delete_throttling_retry_does_not_retry_non_429_errors() {
    let calls = Arc::new(AtomicUsize::new(0));

    let result = retry_kube_throttling("test_delete", || {
        let calls = Arc::clone(&calls);
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(kube_api_error(422))
        }
    })
    .await;

    assert!(matches!(result, Err(ref err) if !is_kube_api_throttling_error(err)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// The seed rows of the Postgres tests below, reached through the store verbs
/// production runs rather than inserted, so each row holds only what some
/// writer leaves.
mod seed {
    use pplx_space_accounts::{NodeId, OrgId, UserId};
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
    use pplx_space_k8s_ids::PodUid;
    use pplx_space_node_model::{NodeDrainMode, NodeRole, SubstrateKind};
    use pplx_space_node_registration_store::drain_write::{
        DrainColumnsUpdate, update_drain_columns,
    };
    use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
    use pplx_space_sandbox_store::action_stamp::{
        ActionStamp, StartSubstrate, stamp_action_lifecycle,
    };
    use pplx_space_sandbox_store::k8s_executions::{claim, materialize, retire};
    use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};
    use pplx_space_test_env::TestResult;
    use sqlx::PgPool;

    /// The lease a seeded restore claim takes, long enough to outlive a test.
    const RESTORE_LEASE_SECS: i64 = 600;

    /// Insert `sandbox_id` the way a create does: `creating` and unplaced,
    /// Kubernetes-managed, owned by the seed user, with the default network
    /// policy as its override.
    pub(super) async fn creating_sandbox(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
        let policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
        pplx_space_sandbox_store::insert_unplaced(
            pool,
            &pplx_space_sandbox_store::SandboxCreate {
                id: sandbox_id,
                name: None,
                user_id: UserId::from_uuid(SEED_USER_ID),
                org_id: OrgId::from_uuid(SEED_ORG_ID),
                managed_by: SubstrateKind::Kubernetes.as_str(),
                template: "seed",
                content_hash: "sha256:seed",
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
                disk_io_limits: Default::default(),
                env: &Default::default(),
                metadata: &Default::default(),
                auto_lifecycle: &Default::default(),
                network_policy_override_json: Some(&policy),
                egress_profiles: &[],
                activating_client_id: None,
            },
            false,
            None,
            0,
        )
        .await?;
        Ok(())
    }

    /// Stamp `stamp`'s lifecycle onto the row, as the action's post-action
    /// stamp does.
    pub(super) async fn stamp(
        pool: &PgPool,
        sandbox_id: SandboxId,
        stamp: ActionStamp,
    ) -> TestResult {
        if !stamp_action_lifecycle(pool, sandbox_id, stamp).await? {
            return Err(format!("the {stamp:?} stamp refused the row").into());
        }
        Ok(())
    }

    /// A `stopped` sandbox: created, then stopped.
    pub(super) async fn stopped_sandbox(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
        creating_sandbox(pool, sandbox_id).await?;
        stamp(pool, sandbox_id, ActionStamp::Stop).await
    }

    /// Claim the sandbox's next execution, named `pod_name`, as an activation
    /// does under the row lock, and return its generation.
    pub(super) async fn claim_execution(
        pool: &PgPool,
        sandbox_id: SandboxId,
        pod_name: &str,
    ) -> TestResult<i64> {
        let mut tx = pool.begin().await?;
        let generation = claim::mint_generation(&mut *tx, sandbox_id).await?;
        claim::insert_creating_claim(&mut *tx, sandbox_id, generation, pod_name, "space")
            .await?
            .ok_or("the execution claim conflicted")?;
        tx.commit().await?;
        Ok(generation)
    }

    /// Record the pod a claimed execution created: its UID and, once
    /// scheduled, its IP.
    pub(super) async fn record_pod(
        pool: &PgPool,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: &str,
        pod_ip: Option<&str>,
    ) -> TestResult {
        if !materialize::record_pod_metadata(pool, sandbox_id, generation, Some(pod_uid), pod_ip)
            .await?
        {
            return Err("no active execution took the pod metadata".into());
        }
        Ok(())
    }

    /// Retire the sandbox's active execution as `state`, as a stop
    /// (`stopped`) or a forgotten pod (`forgotten`) does.
    pub(super) async fn retire_active(
        pool: &PgPool,
        sandbox_id: SandboxId,
        state: &str,
    ) -> TestResult {
        if !retire::finish_active(pool, sandbox_id, state).await? {
            return Err("the sandbox has no active execution to retire".into());
        }
        Ok(())
    }

    /// A sandbox whose suspend committed: generation 1 ran as `pod_name` with
    /// `pod_uid`, was claimed for a suspend while `started`, and was retired
    /// `suspended` with a full suspend artifact as the row's current local
    /// artifact. The row is `suspended` and unplaced.
    pub(super) async fn suspended_sandbox(
        pool: &PgPool,
        sandbox_id: SandboxId,
        pod_name: &str,
        pod_uid: &str,
    ) -> TestResult {
        creating_sandbox(pool, sandbox_id).await?;
        let generation = claim_execution(pool, sandbox_id, pod_name).await?;
        record_pod(pool, sandbox_id, generation, pod_uid, Some("10.0.0.5")).await?;
        stamp(
            pool,
            sandbox_id,
            ActionStamp::Start(StartSubstrate::ClaimsRestoring),
        )
        .await?;
        let claimed = pplx_space_sandbox_store::suspend::claim(
            pool,
            sandbox_id,
            ExecutionGeneration::new(generation)?,
            &PodUid::parse(pod_uid)?,
            SandboxLifecycle::Started,
        )
        .await?;
        if !claimed {
            return Err("the suspend claim refused the row".into());
        }
        let mut tx = pool.begin().await?;
        pplx_space_sandbox_store::suspend::finalize_with_committed_artifact(
            &mut *tx,
            sandbox_id,
            LocalArtifactId::new(),
            ArtifactKind::Full,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// [`suspended_sandbox`], then restored and paused: a user restore claims
    /// it, its generation 2 (`pod_name`) comes up and completes the restore,
    /// a pause stamps it `paused`, and the pod is then forgotten. The row
    /// keeps the suspend's artifact and has no active execution.
    pub(super) async fn paused_after_restore(
        pool: &PgPool,
        sandbox_id: SandboxId,
        retired_pod_name: &str,
        pod_name: &str,
    ) -> TestResult {
        suspended_sandbox(pool, sandbox_id, retired_pod_name, "retired-pod-uid").await?;
        let token = uuid::Uuid::now_v7();
        pplx_space_sandbox_store::restore_lease::claim_user_restore(
            pool,
            sandbox_id,
            RESTORE_LEASE_SECS,
            token,
            0,
            None,
        )
        .await?
        .ok_or("the user restore claim refused the row")?;
        let generation = claim_execution(pool, sandbox_id, pod_name).await?;
        record_pod(
            pool,
            sandbox_id,
            generation,
            "restored-pod-uid",
            Some("10.0.0.6"),
        )
        .await?;
        if !pplx_space_sandbox_store::restore_lease::complete_owned_user_restore(
            pool, sandbox_id, token,
        )
        .await?
        {
            return Err("the restore's completion refused the row".into());
        }
        stamp(pool, sandbox_id, ActionStamp::Pause).await?;
        retire_active(pool, sandbox_id, "forgotten").await
    }

    /// Register a Kubernetes worker `k8s_node_name` as node `node_id`, as
    /// node sync does.
    pub(super) async fn k8s_worker(
        pool: &PgPool,
        node_id: NodeId,
        k8s_node_name: &str,
    ) -> TestResult {
        let mut tx = pool.begin().await?;
        let uid = format!("{k8s_node_name}-uid");
        let registered = pplx_space_node_registration_store::register_k8s_node(
            &mut *tx,
            pplx_space_node_registration_store::K8sNodeRegistration {
                node_id,
                name: k8s_node_name,
                uid: &uid,
                role: NodeRole::Worker,
                address: Some("10.0.0.81"),
                state: "ready",
                manage_state: true,
                instance_id: None,
            },
            |_| {},
        )
        .await?;
        if !registered {
            return Err("the node registration wrote nothing".into());
        }
        tx.commit().await?;
        Ok(())
    }

    /// Write `phase` into `node_id`'s drain columns as the admin drain route
    /// does: `draining` stamps the start, no phase (`:undrain`) clears the start
    /// and the mode, and any other phase keeps the start. With a phase, a given
    /// `mode` replaces the stored one, and `None` keeps it.
    pub(super) async fn drain_phase(
        pool: &PgPool,
        node_id: NodeId,
        phase: Option<&'static str>,
        mode: Option<NodeDrainMode>,
    ) -> TestResult {
        let starts = phase == Some("draining");
        let written = update_drain_columns(
            pool,
            node_id,
            DrainColumnsUpdate {
                phase,
                set_started_at: starts,
                // `:undrain` (no phase) clears the start and the mode.
                clear_started_at: phase.is_none(),
                terminate_decrement_capacity: None,
                drain_mode: mode,
            },
        )
        .await?;
        if !written {
            return Err("no node took the drain columns".into());
        }
        Ok(())
    }

    /// Start a forced v1 drain of `node_id`, the one a stopped or suspend
    /// evacuation claims under.
    pub(super) async fn force_drain(pool: &PgPool, node_id: NodeId) -> TestResult {
        drain_phase(pool, node_id, Some("draining"), Some(NodeDrainMode::Forced)).await
    }
}

/// The `stopped` restore plan reads only the store, so the kube client here is
/// a capture-only mock that never receives a request.
mod v2_drain_restore_tests;

mod stopped_restore_plan_tests {

    use super::*;
    use crate::test_fixtures::{mock_kubernetes_client, substrate_with_store_and_client};
    use pplx_space_db_test_fixtures::publish_ready_disk_artifact;
    use pplx_space_node_model::NodeRole;
    use pplx_space_node_test_fixtures::insert_ready_worker_node;
    use pplx_space_sandbox_model::SandboxId;
    use pplx_space_sandbox_store::action_stamp::{ActionStamp, StartSubstrate};
    use pplx_space_snapshot_model::LocalArtifactId;
    use pplx_space_substrate::fetch_sandbox;
    use pplx_space_test_env::TestResult;
    use sqlx::PgPool;
    use std::sync::Mutex;

    /// The execution-ownership window the restore-gate read takes, which
    /// this module's tests don't read.
    const IGNORED_AGE_SECS: i64 = 0;

    /// The lease TTL a seeded evacuation restore claim is checked against;
    /// the claim writes no lease.
    const EVACUATION_RESTORE_LEASE_SECS: i64 = 60;

    /// A stopped start restores from its source node, so it sweeps its prior
    /// generation's pods too. While one stays after its delete is accepted,
    /// every retry defers without minting an execution.
    #[tokio::test(flavor = "current_thread")]
    async fn stopped_start_deferred_on_a_lingering_pod_mints_no_execution() -> TestResult {
        use crate::test_fixtures::{
            running_pod_kubernetes_client_with_create_barrier,
            substrate_with_store_client_proxy_port_and_pod,
        };
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let sandbox_id = SandboxId::new();
        insert_stopped_sandbox(&pool, sandbox_id).await?;
        place_on_node(&pool, sandbox_id, "holder-node").await?;
        let lingering_pod_name = format!("space-sbx-{sandbox_id}-g1");
        // Generation 1 ran as the lingering pod until the stop retired it.
        let generation = seed::claim_execution(&pool, sandbox_id, &lingering_pod_name).await?;
        seed::record_pod(&pool, sandbox_id, generation, "lingering-pod-uid", None).await?;
        seed::retire_active(&pool, sandbox_id, "stopped").await?;
        let lingering_pod = serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": lingering_pod_name,
                "namespace": "space",
                "uid": "lingering-pod-uid",
                "annotations": {
                    pplx_space_sandbox_pod::SANDBOX_ID_ANNOTATION: sandbox_id.to_string(),
                    SANDBOX_EXECUTION_GENERATION_ANNOTATION: "1"
                }
            },
            "status": { "phase": "Running" }
        });
        let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
        let mut substrate = substrate_with_store_client_proxy_port_and_pod(
            pool.clone(),
            running_pod_kubernetes_client_with_create_barrier(
                Arc::clone(&captured_pod_creates),
                "127.0.0.1",
                None,
                true,
                Some(lingering_pod.clone()),
            ),
            DEFAULT_SANDBOX_PROXY_PORT,
            Some(serde_json::from_value(lingering_pod)?),
        );
        substrate.k8s.k8s_blocking_delete_timeout = std::time::Duration::from_millis(10);
        let sandbox = fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("stopped sandbox should exist");

        for _ in 0..3 {
            let error = substrate
                .ensure_pod_exists(&sandbox, None, None, None, Default::default())
                .await
                .map_err(|error| error.into_error())
                .expect_err("an unconfirmed prior-generation pod must defer the start");
            assert!(
                matches!(error, SubstrateError::Unavailable { .. }),
                "{error:?}"
            );
        }

        assert!(captured_pod_creates.lock().unwrap().is_empty());
        let executions = pplx_space_sandbox_store::debug_reads::executions(&pool, sandbox_id)
            .await?
            .len();
        assert_eq!(
            executions, 1,
            "a deferred start must not leave a replaced execution per retry"
        );
        Ok(())
    }

    async fn insert_stopped_sandbox(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
        seed::stopped_sandbox(pool, sandbox_id).await
    }

    /// Give the sandbox a live `active_node_id` -> `node_k8s` mapping, and
    /// return the node's id. `restore_source_node_name` resolves that through
    /// its placement branch, which reads `target_node_id.or(active_node_id)` —
    /// so this fixture takes the `active_node_id` half of it, as a create's
    /// placement record does, with `target_node_id` left NULL.
    async fn place_on_node(
        pool: &PgPool,
        sandbox_id: SandboxId,
        node_name: &str,
    ) -> TestResult<NodeId> {
        let node_id = NodeId::new();
        seed::k8s_worker(pool, node_id, node_name).await?;
        pplx_space_sandbox_store::create::record_created_placement(pool, sandbox_id, node_id)
            .await?;
        Ok(node_id)
    }

    /// The drain's claim of `sandbox_id`, a `stopped` resident of the
    /// force-draining `node_id`, for a stopped evacuation: the
    /// `'stopped'` marker. `reused` names the pin it reuses, if the row has
    /// a durable one.
    async fn claim_stopped_evacuation(
        pool: &PgPool,
        sandbox_id: SandboxId,
        node_id: NodeId,
        reused: Option<LocalArtifactId>,
    ) -> TestResult {
        let claim = pplx_space_sandbox_store::drain::claim_stopped_evacuation(
            pool, sandbox_id, node_id, true, reused,
        )
        .await?;
        if !claim.holds() {
            return Err("the stopped evacuation claim refused the row".into());
        }
        Ok(())
    }

    /// The stopped evacuation's teardown release of `node_id`, once the
    /// pinned disk artifact is durable.
    async fn release_stopped_evacuation(
        pool: &PgPool,
        sandbox_id: SandboxId,
        node_id: NodeId,
    ) -> TestResult {
        let mut tx = pool.begin().await?;
        let released =
            pplx_space_sandbox_store::pod_tracking::release_published_stopped_evacuation(
                &mut *tx, sandbox_id, node_id,
            )
            .await?;
        if !released {
            return Err("the stopped evacuation's release refused the row".into());
        }
        tx.commit().await?;
        Ok(())
    }

    /// The three plan shapes a stopped restart can resolve to, plus the one it
    /// must refuse. The operator-visible properties:
    ///
    /// * a stopped sandbox whose node still holds it restarts there;
    /// * once its rootfs is durable in S3 it still restarts only there, since
    ///   no other node can boot a disk artifact;
    /// * with the node gone but the bytes durable it restarts elsewhere;
    /// * with neither, `start` is told to retry — not that the sandbox failed.
    ///
    /// Each case is one fixture mutation from a neighbour, so no assertion
    /// holds because the fixture was missing something unrelated.
    #[tokio::test(flavor = "current_thread")]
    async fn stopped_restore_plan_resolves_node_and_evacuated_artifact_independently() -> TestResult
    {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let substrate = substrate_with_store_and_client(
            pool.clone(),
            mock_kubernetes_client(Arc::new(Mutex::new(Vec::new()))),
        );
        let uri = "s3://space-test/stopped-plan-disk?region=us-east-1";

        // Neither: the evacuation window before the artifact is durable, and
        // the state a `start` hits when its node is already gone.
        let stranded = SandboxId::new();
        insert_stopped_sandbox(&pool, stranded).await?;
        let sandbox = fetch_sandbox(&pool, stranded)
            .await?
            .expect("stranded sandbox should exist");
        let Err(error) = substrate.stopped_restore_plan(&sandbox).await else {
            panic!("no source and no artifact must not resolve a plan");
        };
        let SubstrateError::Timeout { message, phase } = &error else {
            panic!("a stopped restart with nothing to restore from must stay a retryable 503");
        };
        // A guard on the constructor, not coverage of the mapping: `phase` is a
        // literal here, so no fixture state could make it `Some`. The
        // `Timeout` -> 503 + `Retry-After` translation itself lives in the
        // substrate error conversion and is not asserted by this suite.
        assert!(
            phase.is_none(),
            "the unphased Timeout variant is what the 503 + Retry-After mapping keys on"
        );
        // The variant is what produces the 503; the message is the only part
        // of this arm the change is visible in, so assert it names both
        // sources rather than only the node it used to name.
        assert!(
            message.contains("source node") && message.contains("disk artifact"),
            "the retry message must name both restore sources, got {message:?}"
        );

        // Node only: unchanged from before this selector existed.
        let node_only = SandboxId::new();
        insert_stopped_sandbox(&pool, node_only).await?;
        place_on_node(&pool, node_only, "holder-node").await?;
        let sandbox = fetch_sandbox(&pool, node_only)
            .await?
            .expect("node-only sandbox should exist");
        let plan = substrate.stopped_restore_plan(&sandbox).await?;
        assert_eq!(
            plan.source_node_name.as_deref(),
            Some("holder-node"),
            "a stopped sandbox whose node still holds it must restart there"
        );
        assert_eq!(
            plan.storage_uri, None,
            "with no published disk artifact the plan must not invent a remote source"
        );

        // Both: the node still holds the rootfs, and the disk artifact can't
        // boot anywhere else, so the plan keeps the node alone. Planning the URI
        // too would make the node a preference the scheduler may pass over, onto
        // another node that holds an older `stopped` row for the sandbox.
        publish_ready_disk_artifact(&pool, node_only, LocalArtifactId::new(), uri).await?;
        let sandbox = fetch_sandbox(&pool, node_only)
            .await?
            .expect("node-only sandbox should still exist");
        let plan = substrate.stopped_restore_plan(&sandbox).await?;
        assert_eq!(
            plan.source_node_name.as_deref(),
            Some("holder-node"),
            "a durable artifact must not take the start off the node holding the rootfs"
        );
        assert_eq!(
            plan.storage_uri, None,
            "with the node known the disk artifact must not reach the plan"
        );

        // Artifact only. Reaching this shape takes a sandbox with *no*
        // surviving node history: `restore_source_node_name` falls back to the
        // newest `sandbox_k8s_executions` row whose `k8s_node_name` is set, and
        // that fallback has no liveness or age filter. This fixture seeds no
        // execution row at all, so it exercises the URI-only branch of the plan
        // — but it is deliberately *not* the shape an older release's teardown left;
        // see the next case for that one.
        let artifact_only = SandboxId::new();
        insert_stopped_sandbox(&pool, artifact_only).await?;
        publish_ready_disk_artifact(&pool, artifact_only, LocalArtifactId::new(), uri).await?;
        let sandbox = fetch_sandbox(&pool, artifact_only)
            .await?
            .expect("artifact-only sandbox should exist");
        let plan = substrate.stopped_restore_plan(&sandbox).await?;
        assert_eq!(
            plan.source_node_name, None,
            "with no node history at all there is no source node to prefer"
        );
        assert_eq!(
            plan.storage_uri.as_deref(),
            Some(uri),
            "the evacuated artifact must reach the plan as the sole restore source rather \
             than timing out"
        );

        // The unplaced shape a stopped sandbox an older release tore down
        // presents: placement pointers cleared and no evacuation marker, but
        // the execution row still names the node it last ran on. Because that
        // fallback filters on nothing but `k8s_node_name IS NOT NULL`, the plan
        // resolves that node — which may already be terminated — and, a node
        // being known, drops the artifact. Asserting it here so the shape is on
        // record. (An evacuation still in flight is refused before this; see
        // the next test.)
        let torn_down = SandboxId::new();
        insert_stopped_sandbox(&pool, torn_down).await?;
        // Build the execution row through the store rather than by hand, so it
        // carries every column production sets, then clear the placement
        // pointers. What survives is the execution row's `k8s_node_name`.
        let node_id = NodeId::new();
        insert_ready_worker_node(&pool, node_id).await?;
        substrate
            .store
            .ensure_active_execution_row(torn_down)
            .await?;
        substrate
            .store
            .persist_pod_node_placement(PodNodePlacement {
                sandbox_id: torn_down,
                node_name: "since-terminated-node",
                node_uid: "since-terminated-node-uid",
                node_id,
                role: NodeRole::Worker,
                address: None,
                instance_id: None,
            })
            .await?;
        // An older release's pod teardown, before stopped rows were kept on
        // their node until the drain releases them: it unplaced a `stopped`
        // row as it did any other. No current writer clears both node columns
        // of a `stopped` row without the evacuation's marker: the activation
        // rollback leaves `target_node_id` set.
        pplx_space_sandbox_test_fixtures::other_release::stopped_row_unplaced_by_pod_teardown(
            &pool, torn_down,
        )
        .await?;
        publish_ready_disk_artifact(&pool, torn_down, LocalArtifactId::new(), uri).await?;
        let sandbox = fetch_sandbox(&pool, torn_down)
            .await?
            .expect("torn-down sandbox should exist");
        assert_eq!(
            (sandbox.active_node_id, sandbox.target_node_id),
            (None, None),
            "the older release's teardown cleared both node columns"
        );
        let plan = substrate.stopped_restore_plan(&sandbox).await?;
        assert_eq!(
            plan.source_node_name.as_deref(),
            Some("since-terminated-node"),
            "execution history outlives placement, so a stopped sandbox an older release unplaced \
             still resolves a source node — a dead one"
        );
        assert_eq!(
            plan.storage_uri, None,
            "and, a node being known, not the artifact: another node couldn't boot it"
        );

        Ok(())
    }

    /// **A stopped start can't land on another node holding an older copy; a
    /// portable restore still schedules freely.** The stopped sandbox was
    /// re-placed: it now lives on `destination-node`, with its disk durable in
    /// S3, and the source it left still holds the pre-evacuation rootfs after
    /// an operator undrained it. Its start is pre-bound to the destination, so
    /// the source is never a candidate. A suspended sandbox with a portable
    /// snapshot keeps the scheduler's choice: its source node is only a
    /// preference, with the snapshot as the fallback.
    #[tokio::test(flavor = "current_thread")]
    async fn a_stopped_start_is_bound_to_its_node_and_a_portable_restore_is_not() -> TestResult {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let substrate = substrate_with_store_and_client(
            pool.clone(),
            mock_kubernetes_client(Arc::new(Mutex::new(Vec::new()))),
        );
        let uri = "s3://space-test/re-placed-stopped-disk?region=us-east-1";
        let sandbox_id = SandboxId::new();
        insert_stopped_sandbox(&pool, sandbox_id).await?;
        place_on_node(&pool, sandbox_id, "destination-node").await?;
        publish_ready_disk_artifact(&pool, sandbox_id, LocalArtifactId::new(), uri).await?;
        let sandbox = fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("the fixture just inserted this sandbox");

        let plan = substrate.stopped_restore_plan(&sandbox).await?;
        match parse_pod_create_context(
            sandbox_id,
            3,
            "stopped",
            true,
            None,
            plan.source_node_name.as_deref(),
            plan.storage_uri.as_deref(),
        )? {
            PodCreateContext::Restore(RestoreContext::UserRestore {
                direct_node_name,
                preferred_node_name,
                suspend_restore_storage_uri,
                ..
            }) => {
                assert_eq!(
                    (
                        direct_node_name,
                        preferred_node_name,
                        suspend_restore_storage_uri
                    ),
                    (Some("destination-node"), None, None),
                    "a stopped start must be pre-bound to the node holding its rootfs"
                );
            }
            _ => panic!("a stopped start must be a restore placement"),
        }

        match parse_pod_create_context(
            SandboxId::new(),
            3,
            "suspended",
            true,
            None,
            Some("source-node"),
            Some("s3://space-test/portable-full?region=us-east-1"),
        )? {
            PodCreateContext::Restore(RestoreContext::UserRestore {
                direct_node_name,
                preferred_node_name,
                ..
            }) => {
                assert_eq!(
                    (direct_node_name, preferred_node_name),
                    (None, Some("source-node")),
                    "a portable restore keeps its source node as a preference only"
                );
            }
            _ => panic!("a portable restore must be a restore placement"),
        }
        Ok(())
    }

    /// The plan a `start` gets for a stopped sandbox a forced drain is
    /// evacuating. The operator-visible properties, in the order a sandbox
    /// passes through them:
    ///
    /// * claimed but not yet torn down, it still restarts on its own node —
    ///   its rootfs is there, and nothing ever clears a stale marker, so
    ///   refusing on the claim would strand a sandbox that is fine;
    /// * torn down, `start` is told to retry, **even once its disk is durable
    ///   in S3** — the drained node has no bytes, and sandbox-manager cannot
    ///   yet boot a same-id disk artifact, so planning either would hand the
    ///   caller a pod that never comes up instead of a 503.
    ///
    /// The last phase clears the marker on the same row, and the plan then
    /// resolves both sources. That proves the marker is what refuses: the
    /// fixture had a resolvable node name and a durable artifact all along.
    #[tokio::test(flavor = "current_thread")]
    async fn a_start_is_refused_while_a_stopped_evacuation_has_unplaced_the_sandbox() -> TestResult
    {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let substrate = substrate_with_store_and_client(
            pool.clone(),
            mock_kubernetes_client(Arc::new(Mutex::new(Vec::new()))),
        );
        let uri = "s3://space-test/evacuated-stopped-disk?region=us-east-1";

        let sandbox_id = SandboxId::new();
        insert_stopped_sandbox(&pool, sandbox_id).await?;
        let node_id = NodeId::new();
        insert_ready_worker_node(&pool, node_id).await?;
        substrate
            .store
            .ensure_active_execution_row(sandbox_id)
            .await?;
        substrate
            .store
            .persist_pod_node_placement(PodNodePlacement {
                sandbox_id,
                node_name: "drained-node",
                node_uid: "drained-node-uid",
                node_id,
                role: NodeRole::Worker,
                address: None,
                instance_id: None,
            })
            .await?;
        seed::force_drain(&pool, node_id).await?;
        claim_stopped_evacuation(&pool, sandbox_id, node_id, None).await?;

        // Claimed, not torn down: still placed, so still its own node's.
        let sandbox = fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("the fixture just inserted this sandbox");
        let plan = substrate.stopped_restore_plan(&sandbox).await?;
        assert_eq!(
            plan.source_node_name.as_deref(),
            Some("drained-node"),
            "a claimed-but-placed sandbox still has its rootfs on its node and must \
             restart there"
        );

        // Torn down: the teardown clears both placement columns. Before the
        // drain's own release, which waits for a durable disk artifact, an
        // older release's pod teardown unplaced a claimed `stopped` row as it
        // did any other, durable artifact or not; no current writer does.
        pplx_space_sandbox_test_fixtures::other_release::stopped_row_unplaced_by_pod_teardown(
            &pool, sandbox_id,
        )
        .await?;
        let sandbox = fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("the fixture just inserted this sandbox");
        let error = match substrate.stopped_restore_plan(&sandbox).await {
            Err(error) => error,
            Ok(plan) => panic!(
                "a torn-down evacuation with no resolvable copy must not plan a pod, but it \
                 planned one on {:?}",
                plan.source_node_name
            ),
        };
        let SubstrateError::Timeout { ref message, .. } = error else {
            panic!("the window before the copy resolves must be a retryable 503, got {error:?}");
        };
        // The execution row still names `drained-node`, so the generic
        // neither-source arm cannot produce this.
        assert!(
            message.contains("being migrated off a"),
            "the 503 must come from the evacuation arm, got {message:?}"
        );

        // Durable: still refused.
        publish_ready_disk_artifact(&pool, sandbox_id, LocalArtifactId::new(), uri).await?;
        let sandbox = fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("the fixture just inserted this sandbox");
        let error = match substrate.stopped_restore_plan(&sandbox).await {
            Err(error) => error,
            Ok(plan) => panic!(
                "a durable disk artifact must not lift the refusal — sandbox-manager cannot \
                 boot it as the same sandbox — but it planned {:?} / {:?}",
                plan.source_node_name, plan.storage_uri
            ),
        };
        let SubstrateError::Timeout { ref message, .. } = error else {
            panic!("the refusal must stay a retryable 503, got {error:?}");
        };
        assert!(
            message.contains("being migrated off a"),
            "the 503 must come from the evacuation arm, got {message:?}"
        );

        // Same row, marker cleared: the node resolves. The re-placement's
        // claim and its `restoring -> stopped` finalize clear it.
        claim_stopped_evacuation_restore(&pool, sandbox_id).await?;
        if !pplx_space_sandbox_store::drain::finalize_evacuation_restore(
            &pool,
            sandbox_id,
            SandboxLifecycle::Stopped,
        )
        .await?
        {
            return Err("the evacuation restore's finalize refused the row".into());
        }
        let sandbox = fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("the fixture just inserted this sandbox");
        let plan = substrate.stopped_restore_plan(&sandbox).await?;
        assert_eq!(
            (
                plan.source_node_name.as_deref(),
                plan.storage_uri.as_deref()
            ),
            (Some("drained-node"), None),
            "without the marker the same row plans its node, so the marker is what refused \
             above"
        );

        Ok(())
    }

    /// The evacuation restore claim of a released stopped evacuation: the
    /// shape it leaves, `restoring` with the `'stopped'` marker kept.
    async fn claim_stopped_evacuation_restore(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
        claim_evacuation_restore(pool, sandbox_id, SandboxLifecycle::Stopped).await
    }

    /// The evacuation restore claim of `sandbox_id` toward `target`.
    async fn claim_evacuation_restore(
        pool: &PgPool,
        sandbox_id: SandboxId,
        target: SandboxLifecycle,
    ) -> TestResult {
        pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(
            pool,
            sandbox_id,
            EVACUATION_RESTORE_LEASE_SECS,
            IGNORED_AGE_SECS,
            Some(target),
        )
        .await?
        .ok_or("the evacuation restore claim refused the row")?;
        Ok(())
    }

    /// The plan the drain's restore sweep re-places an evacuated stopped
    /// sandbox with. The properties sandbox-manager's stopped wake depends on:
    ///
    /// * it names the drain's pinned disk artifact by URI **and** by id, and
    ///   the two describe the same artifact;
    /// * a newer ready disk row for a *different* artifact never displaces the
    ///   pinned one, and a newer row for the pinned artifact (a retried
    ///   backup) does;
    /// * it never names a source node, because the drain released it;
    /// * only a claimed stopped evacuation resolves one: a suspended
    ///   evacuation's `restoring` row, or a stopped row the claim hasn't taken,
    ///   is refused even with the same pinned disk artifact in the catalog.
    #[tokio::test(flavor = "current_thread")]
    async fn the_stopped_re_placement_plan_names_the_pinned_disk_artifact_and_no_node() -> TestResult
    {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let substrate = substrate_with_store_and_client(
            pool.clone(),
            mock_kubernetes_client(Arc::new(Mutex::new(Vec::new()))),
        );
        let pinned_uri = "s3://space-test/re-place-pinned?region=us-east-1";
        let decoy_uri = "s3://space-test/re-place-decoy?region=us-east-1";
        let retried_uri = "s3://space-test/re-place-retried?region=us-east-1";

        let sandbox_id = SandboxId::new();
        insert_stopped_sandbox(&pool, sandbox_id).await?;
        let node_id = place_on_node(&pool, sandbox_id, "drained-node").await?;
        let pin = LocalArtifactId::new();
        publish_ready_disk_artifact(&pool, sandbox_id, pin, pinned_uri).await?;
        // A newer ready disk row for another artifact, then the pin put back,
        // as the node's report of its current artifact writes it: a selector
        // that ignored the pin would take this one.
        publish_ready_disk_artifact(&pool, sandbox_id, LocalArtifactId::new(), decoy_uri).await?;
        let mut tx = pool.begin().await?;
        pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
            &mut *tx,
            sandbox_id,
            Some((pin, pplx_space_snapshot_model::ArtifactKind::Disk)),
            pplx_space_snapshot_model::ArtifactOrigin::Stop,
        )
        .await?;
        tx.commit().await?;
        // The drain's claim reusing the durable pin, the teardown's release,
        // then the evacuation claim.
        seed::force_drain(&pool, node_id).await?;
        claim_stopped_evacuation(&pool, sandbox_id, node_id, Some(pin)).await?;
        release_stopped_evacuation(&pool, sandbox_id, node_id).await?;
        claim_stopped_evacuation_restore(&pool, sandbox_id).await?;

        let sandbox = fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("the fixture just inserted this sandbox");
        let plan = substrate.stopped_evacuation_restore_plan(&sandbox).await?;
        assert_eq!(
            (
                plan.source_node_name.as_deref(),
                plan.storage_uri.as_deref(),
                plan.expected_local_artifact_id,
            ),
            (None, Some(pinned_uri), Some(pin)),
            "the plan must name the pinned artifact by URI and id, and no node"
        );

        publish_ready_disk_artifact(&pool, sandbox_id, pin, retried_uri).await?;
        let plan = substrate.stopped_evacuation_restore_plan(&sandbox).await?;
        assert_eq!(
            (plan.storage_uri.as_deref(), plan.expected_local_artifact_id),
            (Some(retried_uri), Some(pin)),
            "a retried backup of the pinned artifact is the newest copy to load"
        );

        // A pinned disk artifact in the catalog too, but the row isn't a
        // claimed stopped evacuation: a suspended evacuation's `restoring`
        // row, and a released stopped evacuation the re-placement hasn't
        // claimed yet.
        let suspended_evacuation = SandboxId::new();
        seed::creating_sandbox(&pool, suspended_evacuation).await?;
        seed::stamp(&pool, suspended_evacuation, ActionStamp::Pause).await?;
        let node_id = place_on_node(&pool, suspended_evacuation, "suspend-drained-node").await?;
        seed::force_drain(&pool, node_id).await?;
        if !pplx_space_sandbox_store::drain::claim_evacuation_suspend(
            &pool,
            suspended_evacuation,
            node_id,
            SandboxLifecycle::Paused,
        )
        .await?
        {
            return Err("the evacuation suspend claim refused the row".into());
        }
        let mut tx = pool.begin().await?;
        pplx_space_sandbox_store::suspend::finalize_with_committed_artifact(
            &mut *tx,
            suspended_evacuation,
            LocalArtifactId::new(),
            pplx_space_snapshot_model::ArtifactKind::Full,
        )
        .await?;
        tx.commit().await?;
        claim_evacuation_restore(&pool, suspended_evacuation, SandboxLifecycle::Paused).await?;
        publish_ready_disk_artifact(
            &pool,
            suspended_evacuation,
            LocalArtifactId::new(),
            pinned_uri,
        )
        .await?;

        let released = SandboxId::new();
        insert_stopped_sandbox(&pool, released).await?;
        let node_id = place_on_node(&pool, released, "released-node").await?;
        seed::force_drain(&pool, node_id).await?;
        claim_stopped_evacuation(&pool, released, node_id, None).await?;
        publish_ready_disk_artifact(&pool, released, LocalArtifactId::new(), pinned_uri).await?;
        release_stopped_evacuation(&pool, released, node_id).await?;

        for (subject, lifecycle, marker) in [
            (suspended_evacuation, "restoring", "paused"),
            (released, "stopped", "stopped"),
        ] {
            let sandbox = fetch_sandbox(&pool, subject)
                .await?
                .expect("the fixture just inserted this sandbox");
            let error = match substrate.stopped_evacuation_restore_plan(&sandbox).await {
                Err(error) => error,
                Ok(plan) => panic!(
                    "{lifecycle}/{marker} must not resolve a stopped re-placement, got {:?}",
                    plan.storage_uri
                ),
            };
            assert!(
                matches!(error, SubstrateError::Conflict { .. }),
                "{lifecycle}/{marker}: got {error:?}"
            );
        }
        Ok(())
    }

    /// The row a stopped evacuation leaves while it waits out a failed
    /// re-placement attempt: `restoring` with the `'stopped'` marker, both
    /// placement columns NULL (the evacuation claim writes only `lifecycle`),
    /// an inactive execution that still names the drained node, and the
    /// pinned disk artifact durable in S3.
    async fn stopped_re_placement_backoff_row(
        pool: &PgPool,
        substrate: &KubernetesSubstrate,
        uri: &str,
    ) -> Result<SandboxId, Box<dyn std::error::Error + Send + Sync>> {
        let sandbox_id = SandboxId::new();
        seed::creating_sandbox(pool, sandbox_id).await?;
        let node_id = NodeId::new();
        insert_ready_worker_node(pool, node_id).await?;
        // The execution ran on the node before the stop.
        substrate
            .store
            .ensure_active_execution_row(sandbox_id)
            .await?;
        substrate
            .store
            .persist_pod_node_placement(PodNodePlacement {
                sandbox_id,
                node_name: "drained-node",
                node_uid: "drained-node-uid",
                node_id,
                role: NodeRole::Worker,
                address: None,
                instance_id: None,
            })
            .await?;
        seed::stamp(
            pool,
            sandbox_id,
            ActionStamp::Start(StartSubstrate::ClaimsRestoring),
        )
        .await?;
        seed::stamp(pool, sandbox_id, ActionStamp::Stop).await?;
        // Then the drain claims the row, publishes its disk, retires the
        // execution that predates the stop, releases the node and claims the
        // re-placement.
        seed::force_drain(pool, node_id).await?;
        claim_stopped_evacuation(pool, sandbox_id, node_id, None).await?;
        publish_ready_disk_artifact(pool, sandbox_id, LocalArtifactId::new(), uri).await?;
        if !substrate
            .store
            .retire_executions_predating_current_stop(sandbox_id)
            .await?
        {
            return Err("the stopped evacuation refused to retire the pre-stop execution".into());
        }
        release_stopped_evacuation(pool, sandbox_id, node_id).await?;
        claim_stopped_evacuation_restore(pool, sandbox_id).await?;
        Ok(sandbox_id)
    }

    const BLOCKING_START: ActivationOptions = ActivationOptions {
        blocking: true,
        ready_timeout: std::time::Duration::from_secs(1),
    };

    /// A user `start` on a stopped evacuation that is waiting out a failed
    /// re-placement is told to retry, and places nothing: no pod pre-bound to
    /// the drained node (see `refuse_user_wake_of_stopped_re_placement`).
    ///
    /// The row is left exactly as the drain owns it, so its next re-placement
    /// attempt still claims it.
    ///
    /// Kubernetes only: Direct has no drain, so no row there carries the
    /// marker (the "Drain and evacuation" gap row in `direct.rs`).
    #[tokio::test(flavor = "current_thread")]
    async fn a_user_start_is_refused_while_a_stopped_re_placement_backs_off() -> TestResult {
        use pplx_space_substrate::SubstrateAdapter;
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
        let substrate = substrate_with_store_and_client(
            pool.clone(),
            mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
        );
        let uri = "s3://space-test/backoff-stopped-disk?region=us-east-1";
        let sandbox_id = stopped_re_placement_backoff_row(&pool, &substrate, uri).await?;

        let result = substrate
            .start_execution(
                crate::metrics::sandbox::api::SandboxApiMetricIdentity::native("start"),
                sandbox_id,
                BLOCKING_START,
                pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
            )
            .await;

        let pods = captured_pod_creates.lock().unwrap().clone();
        assert!(
            pods.is_empty(),
            "a start must not place a pod while the drain owns the re-placement, but it \
             created {pods:?} (result: {:?})",
            result.as_ref().err()
        );
        // No phase: the refusal comes before any readiness wait.
        assert!(
            matches!(
                &result,
                Err(SubstrateError::Timeout { message, phase: None })
                    if message.contains("being migrated off a")
            ),
            "the refusal must be the evacuation's retryable 503, got {:?}",
            result.as_ref().err()
        );

        let mut tx = pool.begin().await?;
        let gate = pplx_space_sandbox_store::restore_lease::restore_ownership_snapshot(
            &mut *tx,
            sandbox_id,
            IGNORED_AGE_SECS,
        )
        .await?
        .ok_or("no sandbox row")?;
        let lease_token =
            pplx_space_sandbox_store::restore_lease::lock_restore_lease_token(&mut *tx, sandbox_id)
                .await?
                .ok_or("no sandbox row")?;
        tx.commit().await?;
        let (lifecycle, marker) = (gate.lifecycle, gate.evacuation_restore_target);
        assert_eq!(
            (lifecycle.as_str(), marker.as_deref(), lease_token),
            ("restoring", Some("stopped"), None),
            "the refusal must leave the drain's row untouched"
        );
        Ok(())
    }

    /// The drain's own re-placement of the same row still goes through: it
    /// claims the row and creates a pod the scheduler places from the pinned
    /// disk artifact, with no node pre-bound. A guard that the refusal stays
    /// on the user path; it passes without the refusal too. With a rollout
    /// cohort, the pod also carries the cohort's toleration and its required
    /// node affinity.
    #[tokio::test(flavor = "current_thread")]
    async fn the_drains_re_placement_of_a_backed_off_stopped_evacuation_still_places_a_pod()
    -> TestResult {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
        let substrate = substrate_with_store_and_client(
            pool.clone(),
            mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
        );
        let uri = "s3://space-test/re-placed-backoff-disk?region=us-east-1";
        let sandbox_id = stopped_re_placement_backoff_row(&pool, &substrate, uri).await?;
        let cohort = EvacuationPlacement::from_parts("space.example/cohort", "blue")
            .expect("a non-empty cohort is a placement");

        // The mock never runs the pod, so the restore can't complete; what
        // matters is that it got past the claim and planned the pod.
        let result = substrate
            .restore_evacuated_execution(
                crate::metrics::sandbox::api::SandboxApiMetricIdentity::ecw("evacuation"),
                sandbox_id,
                BLOCKING_START,
                Some(&cohort),
                SandboxLifecycle::Stopped,
            )
            .await;

        let pods = captured_pod_creates.lock().unwrap().clone();
        let [pod] = pods.as_slice() else {
            panic!(
                "the re-placement must create exactly one pod, created {} (result: {result:?})",
                pods.len()
            );
        };
        assert_eq!(
            pod.pointer("/spec/nodeName"),
            None,
            "a re-placement pod is placed by the scheduler, not pre-bound"
        );
        assert_eq!(
            pod.pointer("/metadata/annotations")
                .and_then(|annotations| {
                    annotations.get(SandboxPodKey::SuspendRestoreStorageUri.as_str())
                })
                .and_then(serde_json::Value::as_str),
            Some(uri),
            "the re-placement pod restores from the pinned disk artifact"
        );
        let cohort_toleration = serde_json::json!({
            "key": "space.example/cohort",
            "operator": "Equal",
            "value": "blue",
            "effect": "NoSchedule",
        });
        assert!(
            pod.pointer("/spec/tolerations")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|tolerations| tolerations.contains(&cohort_toleration)),
            "the re-placement pod tolerates the rollout cohort: {:?}",
            pod.pointer("/spec/tolerations")
        );
        let cohort_match = serde_json::json!({
            "key": "space.example/cohort",
            "operator": "In",
            "values": ["blue"],
        });
        let terms = pod
            .pointer(
                "/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution\
                 /nodeSelectorTerms",
            )
            .and_then(serde_json::Value::as_array)
            .expect("the re-placement pod has required node affinity");
        assert!(!terms.is_empty(), "the required node affinity has terms");
        for term in terms {
            assert!(
                term.get("matchExpressions")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|expressions| expressions.contains(&cohort_match)),
                "every required term matches the rollout cohort: {term}"
            );
        }
        Ok(())
    }

    /// Runs the drain's re-placement of a stopped evacuation whose network
    /// policy has egress forward rules, into the `blue` rollout cohort, with
    /// `node` the only cached node, and returns its result and the Pods it
    /// created. The earlier execution ran on `drained-node`, which the Pod
    /// excludes by name.
    async fn forward_rules_re_placement(
        node: k8s_openapi::api::core::v1::Node,
    ) -> Result<
        (Result<(), SubstrateError>, Vec<serde_json::Value>),
        Box<dyn std::error::Error + Send + Sync>,
    > {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
        let substrate = crate::test_fixtures::substrate_with_store_client_proxy_port_pods_and_nodes(
            pool.clone(),
            mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
            pplx_space_sandbox_pod::DEFAULT_SANDBOX_PROXY_PORT,
            Vec::new(),
            vec![node],
        );
        let uri = "s3://space-test/re-placed-forward-rules-disk?region=us-east-1";
        let sandbox_id = stopped_re_placement_backoff_row(&pool, &substrate, uri).await?;
        sqlx::query(pplx_space_sql_locator::sql!(
            "UPDATE sandboxes
                SET network_policy_override_json = $1,
                    network_policy_generation = 4
              WHERE id = $2"
        ))
        .bind(serde_json::to_value(
            crate::tests::egress_forward_rules_placement::forward_rules_policy()?,
        )?)
        .bind(sandbox_id)
        .execute(&pool)
        .await?;
        let cohort = EvacuationPlacement::from_parts("space.example/cohort", "blue")
            .expect("a non-empty cohort is a placement");
        let result = substrate
            .restore_evacuated_execution(
                crate::metrics::sandbox::api::SandboxApiMetricIdentity::ecw("evacuation"),
                sandbox_id,
                BLOCKING_START,
                Some(&cohort),
                SandboxLifecycle::Stopped,
            )
            .await;
        let pods = captured_pod_creates.lock().unwrap().clone();
        Ok((result, pods))
    }

    /// A ready sandbox node that publishes the forward-rules label, in
    /// `cohort` and carrying that cohort's `NoSchedule` taint.
    fn forward_rules_node(name: &str, cohort: &str) -> k8s_openapi::api::core::v1::Node {
        let mut labels = pplx_space_sandbox_pod::SandboxPodConfigValues::default()
            .base_node_selector()
            .into_labels();
        labels.insert(
            pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL.to_string(),
            pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.to_string(),
        );
        labels.insert("space.example/cohort".to_string(), cohort.to_string());
        let mut node = (*crate::test_fixtures::node_with_network_slots(
            name,
            labels,
            Some(8),
            None,
            true,
            false,
        ))
        .clone();
        if let Some(spec) = node.spec.as_mut() {
            spec.taints = Some(vec![k8s_openapi::api::core::v1::Taint {
                key: "space.example/cohort".to_string(),
                value: Some(cohort.to_string()),
                effect: "NoSchedule".to_string(),
                ..Default::default()
            }]);
        }
        node
    }

    /// The only labeled node is outside the rollout cohort, or is the node
    /// the earlier execution ran on, which the Pod excludes: either way the
    /// Pod's required node affinity refuses the re-placement before its Pod is
    /// created. One labeled node in the cohort gets the Pod. Every node
    /// carries a cohort taint, which the check doesn't evaluate.
    #[tokio::test(flavor = "current_thread")]
    async fn a_forward_rules_re_placement_needs_a_labeled_node_its_pod_admits() -> TestResult {
        for (case, node) in [
            (
                "outside the cohort",
                forward_rules_node("fresh-node", "green"),
            ),
            (
                "excluded by name",
                forward_rules_node("drained-node", "blue"),
            ),
        ] {
            let (result, pods) = forward_rules_re_placement(node).await?;
            assert!(
                matches!(&result, Err(SubstrateError::Unavailable { message })
                    if message.contains(pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL)),
                "{case}: {result:?}"
            );
            assert!(
                pods.is_empty(),
                "{case}: no Pod is created, got {}",
                pods.len()
            );
        }

        let (result, pods) =
            forward_rules_re_placement(forward_rules_node("fresh-node", "blue")).await?;
        assert_eq!(
            pods.len(),
            1,
            "the labeled cohort node gets the Pod (result: {result:?})"
        );
        Ok(())
    }
}

#[tokio::test]
async fn pod_worker_channel_verifies_tls_for_raw_pod_ips() {
    let temp = tempfile::tempdir().unwrap();
    let ca_path = temp.path().join("ca.pem");
    if !pplx_space_test_env::enter_test_process(&[
        (CA_ENV, Some(ca_path.as_os_str())),
        (INSECURE_DEV_ENV, None),
        (
            "SPACE_NODE_API_TLS_SERVER_NAME",
            Some(OsStr::new("node.example")),
        ),
    ]) {
        return;
    }
    pplx_space_rustls_provider::install_default_rustls_crypto_provider();
    let ca_path = std::path::PathBuf::from(std::env::var_os(CA_ENV).unwrap());
    // The certificate has no IP SAN: dialing a Pod IP must use the configured
    // NodeApi identity as well as the mounted CA.
    let certificate = rcgen::generate_simple_self_signed(vec!["node.example".into()]).unwrap();
    let untrusted = rcgen::generate_simple_self_signed(vec!["node.example".into()]).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (reporter, health) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    let shutdown = CancellationToken::new();
    let server = tokio::spawn(
        Server::builder()
            .tls_config(ServerTlsConfig::new().identity(Identity::from_pem(
                certificate.cert.pem(),
                certificate.signing_key.serialize_pem(),
            )))
            .unwrap()
            .add_service(health)
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                shutdown.clone().cancelled_owned(),
            ),
    );
    for (trust, accepted) in [
        (Some(certificate.cert.pem()), true),
        (Some(untrusted.cert.pem()), false),
        (None, false),
    ] {
        if let Some(pem) = trust {
            tokio::fs::write(&ca_path, pem).await.unwrap();
        } else {
            tokio::fs::remove_file(&ca_path).await.unwrap();
        }
        let channel = tokio::time::timeout(
            Duration::from_secs(3),
            KubernetesSubstrate::pod_worker_channel(
                PodIp(address.ip()),
                address.port(),
                Duration::from_secs(2),
            ),
        )
        .await
        .expect("connection establishment must remain bounded");
        assert_eq!(channel.is_some(), accepted);
        if let Some(channel) = channel {
            let response = tokio::time::timeout(
                Duration::from_secs(3),
                tonic_health::pb::health_client::HealthClient::new(channel).check(
                    tonic_health::pb::HealthCheckRequest {
                        service: String::new(),
                    },
                ),
            )
            .await
            .expect("health RPC must remain bounded")
            .unwrap();
            assert_eq!(
                response.into_inner().status,
                tonic_health::ServingStatus::Serving as i32,
            );
        }
    }
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("listener shutdown must remain bounded")
        .unwrap()
        .unwrap();
}

/// A `restoring` sandbox's pod carrying a runtime upgrade is kept whatever
/// the resume renders now, no upgrade or another operation: the pod's upgrade
/// may have retired the checkpoint the resume read, so replacing it could
/// strand the sandbox. A stopped sandbox's start replaces a pod carrying an
/// operation it doesn't render, and any sandbox's upgrade replaces a pod
/// carrying none.
#[test]
fn a_restoring_upgrade_pod_is_kept_whatever_the_resume_renders() {
    use crate::pod_runtime_upgrade::PodUpgrade;
    use pplx_space_sandbox_pod::{
        PodRuntimeUpgradeTargetState, SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
        SANDBOX_RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION,
    };
    let carried = Uuid::parse_str("019c0000-0000-7000-8000-00000000000a").unwrap();
    let rendered = Uuid::parse_str("019c0000-0000-7000-8000-00000000000b").unwrap();
    let pod_carrying = |operation: Option<Uuid>| {
        let mut annotations = std::collections::BTreeMap::new();
        if let Some(operation) = operation {
            annotations.insert(
                SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION.to_string(),
                operation.to_string(),
            );
            annotations.insert(
                SANDBOX_RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION.to_string(),
                PodRuntimeUpgradeTargetState::Started.as_str().to_string(),
            );
        }
        SandboxPodView::from(Pod {
            metadata: kube::api::ObjectMeta {
                name: Some("space-sbx-a-g1".to_string()),
                annotations: Some(annotations),
                ..Default::default()
            },
            ..Default::default()
        })
    };
    let upgrade = PodUpgrade {
        operation_id: rendered,
        target: "sha256:1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap(),
        authorization_id: "runtime-environment-blocked:e0".to_string(),
        authorization_reason: "blocked".to_string(),
        memory_loss: true,
        target_state: PodRuntimeUpgradeTargetState::Started,
        checkpoint_local_artifact_id: None,
    };

    for (lifecycle, pod, renders, stale) in [
        ("restoring", Some(carried), None, false),
        ("restoring", Some(carried), Some(&upgrade), false),
        ("restoring", Some(rendered), Some(&upgrade), false),
        ("restoring", None, Some(&upgrade), true),
        ("stopped", Some(carried), None, true),
        ("stopped", Some(carried), Some(&upgrade), true),
        ("started", Some(carried), None, false),
    ] {
        assert_eq!(
            runtime_upgrade_stale_reason(&pod_carrying(pod), renders, lifecycle).is_some(),
            stale,
            "{lifecycle} pod carrying {pod:?}, rendering {:?}",
            renders.map(|upgrade| upgrade.operation_id)
        );
    }
}

/// An existing Pod is kept whatever policy reference it carries: an
/// older generation of the sandbox's policy, other content at its
/// generation, a newer generation than the sandbox's row, a template's
/// reference, or none. The Pod's policy is the sandbox's to update, so a
/// row read before a later policy write doesn't replace a Pod built from
/// that write.
#[test]
fn an_existing_pod_is_kept_whatever_policy_reference_it_carries() {
    use pplx_space_net_common::{EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope};
    use pplx_space_sandbox_pod::{
        SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION,
        SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION,
    };

    let digest = |byte: char| byte.to_string().repeat(64);
    for lifecycle in ["started", "starting", "restoring"] {
        let mut sandbox = crate::test_fixtures::test_sandbox_with_lifecycle(lifecycle);
        sandbox.network_policy_generation = 5;
        let owner = sandbox.id.to_string();
        let sandbox_ref = |generation: u64, sha: char| {
            EffectiveNetworkPolicyRef::cluster(
                EffectiveNetworkPolicyRefScope::Sandbox,
                &owner,
                generation,
                digest(sha),
            )
            .expect("a sandbox reference")
            .to_string()
        };
        let template_ref = EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Template,
            "base",
            9,
            digest('c'),
        )
        .expect("a template reference")
        .to_string();
        for (case, generation, reference) in [
            ("an older generation", "3", Some(sandbox_ref(3, 'a'))),
            ("other content", "5", Some(sandbox_ref(5, 'b'))),
            ("a newer generation", "7", Some(sandbox_ref(7, 'a'))),
            ("a template's reference", "0", Some(template_ref.clone())),
            ("no reference", "5", None),
        ] {
            let mut annotations = std::collections::BTreeMap::from([(
                SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION.to_string(),
                generation.to_string(),
            )]);
            if let Some(reference) = reference {
                annotations.insert(
                    SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION.to_string(),
                    reference,
                );
            }
            let pod = SandboxPodView::from(Pod {
                metadata: kube::api::ObjectMeta {
                    annotations: Some(annotations),
                    ..Default::default()
                },
                ..Default::default()
            });
            assert_eq!(
                stale_existing_pod_reason(&sandbox, &pod, None),
                None,
                "{lifecycle}: a Pod with {case} is kept"
            );
            assert_eq!(
                runtime_upgrade_stale_reason(&pod, None, lifecycle),
                None,
                "{lifecycle}: a Pod with {case} is kept"
            );
        }
    }
}
