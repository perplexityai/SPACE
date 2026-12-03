//! Golden fixtures for the fork payload codec and the fork request
//! fingerprint.
//!
//! `fork-v1-phases.json` and `fork-federated.json` hold the payloads this
//! release writes, and the older forms it still reads, in the `jsonb` column
//! `public_operations.payload_json`; old and new binaries read each other's
//! rows during a deploy or rollback.
//! V2 is the envelope this release decodes for a fork with an explicit
//! storage class. No release writes it yet: only tests set a class
//! (`ForkRequest::with_disk_storage_class` is compiled only for tests and for
//! the `test-support` feature, which only `[dev-dependencies]` enable), so
//! `fork-v2-phases.json` pins what a later writer must produce, in each
//! phase a classed fork can reach. The expected values are built field by
//! field here, not through the payload's own transitions.
//!
//! Payloads compare as JSON values, because `jsonb` keeps no key order. A
//! mismatch means the stored format changed: do not regenerate the file.
//! Keep the old fixture decoding, and add the new form beside it with a
//! mixed-version plan.

use std::collections::BTreeSet;

use pplx_space_test_env::TestResult;

use super::*;

const SOURCE: SandboxId =
    SandboxId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0001));
const TARGET: SandboxId =
    SandboxId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0002));
const CAPTURE: Uuid = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0003);
const SOURCE_SNAPSHOT: SnapshotId =
    SnapshotId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0004));
const SOURCE_SNAPSHOT_LOCATION: Uuid = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0005);
const FORK_SNAPSHOT: SnapshotId =
    SnapshotId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0006));
const FORK_SNAPSHOT_LOCATION: Uuid = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0007);

fn base_payload() -> TestResult<ForkSandboxPayloadV1> {
    Ok(ForkSandboxPayloadV1 {
        source_sandbox_id: SOURCE,
        requested_timeout_seconds: ForkSandboxLifetimeSeconds::try_from(300)?,
        requested_count: ForkCount::try_from(1)?,
        hard_deadline_seconds: 240,
        ecw_host_domain: Some("e2b.example.test".to_string()),
        federated_create: None,
        source_refreeze_count: 0,
        target_sandbox_id: TARGET,
        workflow: ForkWorkflowState::AwaitingSource,
        client_id: Some(ClientId::parse("example-client")?),
        disk_storage_class: None,
    })
}

fn target_config() -> TestResult<ForkTargetConfig> {
    Ok(ForkTargetConfig {
        volume_encryption: false,
        egress_profiles: Default::default(),
        added_egress_profiles: Default::default(),
        template: "seed:latest".parse()?,
        source_template_id: Some("tpl-seed".to_string()),
        runtime: None,
        env: BTreeMap::from([("GREETING".to_string(), "hello".to_string())]),
        metadata: Default::default(),
        vcpu: Some(2),
        memory_mib: Some(2048),
        disk_mib: None,
        auto_lifecycle: AutoLifecyclePolicy::disabled(),
        network_policy: None,
    })
}

fn frozen(lifecycle: ForkSourceLifecycle) -> TestResult<ForkFrozenSource> {
    Ok(ForkFrozenSource {
        execution_generation: 7,
        lifecycle,
        target_config: target_config()?,
    })
}

fn restoring() -> TestResult<ForkRestoringTarget> {
    Ok(ForkRestoringTarget {
        source: frozen(ForkSourceLifecycle::Paused)?,
        fork_snapshot_id: FORK_SNAPSHOT,
        fork_snapshot_storage_location_id: FORK_SNAPSHOT_LOCATION,
    })
}

/// One payload per persisted workflow phase and artifact progress, in the
/// order the fixtures list them. [`variants`] checks that it covers every
/// variant.
fn every_phase() -> TestResult<Vec<(&'static str, ForkSandboxPayloadV1)>> {
    let base = base_payload()?;
    let mut legacy = base.clone();
    legacy.ecw_host_domain = None;
    legacy.client_id = None;
    let mut refrozen = base.clone();
    refrozen.source_refreeze_count = 1;
    let with = |workflow| ForkSandboxPayloadV1 {
        workflow,
        ..base.clone()
    };
    Ok(vec![
        ("awaiting_source without optional fields", legacy),
        ("awaiting_source after a refreeze", refrozen),
        (
            "materializing_artifact, live, nothing captured",
            with(ForkWorkflowState::MaterializingArtifact(
                ForkMaterializingArtifact {
                    source: frozen(ForkSourceLifecycle::Started)?,
                    capture_id: CAPTURE,
                    progress: ForkArtifactProgress::Live(ForkLiveCaptureProgress {
                        capture_operation_id: None,
                        local_artifact_id: None,
                        backup_attempt_id: None,
                        backup_attempt_count: 0,
                    }),
                },
            )),
        ),
        (
            "materializing_artifact, live, backup observed",
            with(ForkWorkflowState::MaterializingArtifact(
                ForkMaterializingArtifact {
                    source: frozen(ForkSourceLifecycle::Paused)?,
                    capture_id: CAPTURE,
                    progress: ForkArtifactProgress::Live(ForkLiveCaptureProgress {
                        capture_operation_id: Some(OperationId::from_uuid(Uuid::from_u128(
                            0x0193_0000_0000_7000_8000_0000_0000_0008,
                        ))),
                        local_artifact_id: Some(LocalArtifactId::from_uuid(Uuid::from_u128(
                            0x0193_0000_0000_7000_8000_0000_0000_0009,
                        ))),
                        backup_attempt_id: Some(BackupAttemptId::from_uuid(Uuid::from_u128(
                            0x0193_0000_0000_7000_8000_0000_0000_000a,
                        ))),
                        backup_attempt_count: 2,
                    }),
                },
            )),
        ),
        (
            "materializing_artifact, suspended source",
            with(ForkWorkflowState::MaterializingArtifact(
                ForkMaterializingArtifact {
                    source: frozen(ForkSourceLifecycle::Suspended)?,
                    capture_id: CAPTURE,
                    progress: ForkArtifactProgress::Suspended(ForkSuspendedArtifact {
                        source_snapshot_id: SOURCE_SNAPSHOT,
                        source_snapshot_storage_location_id: SOURCE_SNAPSHOT_LOCATION,
                    }),
                },
            )),
        ),
        (
            "restoring_target",
            with(ForkWorkflowState::RestoringTarget(restoring()?)),
        ),
        (
            "target_completed, succeeded",
            with(ForkWorkflowState::TargetCompleted(ForkCompletedTarget {
                restore: restoring()?,
                result: ForkTargetOutcome::Succeeded {
                    sandbox_id: TARGET,
                    template_id: "tpl-seed".to_string(),
                    ecw_host_domain: Some("e2b.example.test".to_string()),
                    credential_epoch: EcwCredentialEpoch::new(3)?,
                },
            })),
        ),
        (
            "target_completed, failed",
            with(ForkWorkflowState::TargetCompleted(ForkCompletedTarget {
                restore: restoring()?,
                result: ForkTargetOutcome::Failed {
                    code: 500,
                    message: "restore failed".to_string(),
                },
            })),
        ),
    ])
}

/// The variants of the workflow, its artifact progress, its outcome and the
/// frozen source's lifecycle that `payload` carries. Each `match` names every
/// variant, so a new one fails to compile here until it has a label. Add that
/// label to [`EVERY_VARIANT`], and the V1 test then fails until
/// [`every_phase`] has a case for it.
fn variants(payload: &ForkSandboxPayloadV1) -> Vec<&'static str> {
    let lifecycle = |source: &ForkFrozenSource| match source.lifecycle {
        ForkSourceLifecycle::Started => "source started",
        ForkSourceLifecycle::Paused => "source paused",
        ForkSourceLifecycle::Suspended => "source suspended",
    };
    match &payload.workflow {
        ForkWorkflowState::AwaitingSource => vec!["awaiting_source"],
        ForkWorkflowState::MaterializingArtifact(materializing) => vec![
            "materializing_artifact",
            match materializing.progress {
                ForkArtifactProgress::Live(_) => "live progress",
                ForkArtifactProgress::Suspended(_) => "suspended artifact",
            },
            lifecycle(&materializing.source),
        ],
        ForkWorkflowState::RestoringTarget(restoring) => {
            vec!["restoring_target", lifecycle(&restoring.source)]
        }
        ForkWorkflowState::TargetCompleted(completed) => vec![
            "target_completed",
            match completed.result {
                ForkTargetOutcome::Succeeded { .. } => "succeeded",
                ForkTargetOutcome::Failed { .. } => "failed",
            },
            lifecycle(&completed.restore.source),
        ],
    }
}

/// Every label [`variants`] can return.
const EVERY_VARIANT: [&str; 11] = [
    "awaiting_source",
    "materializing_artifact",
    "live progress",
    "suspended artifact",
    "restoring_target",
    "target_completed",
    "succeeded",
    "failed",
    "source started",
    "source paused",
    "source suspended",
];

fn egress_selection(header: &str) -> TestResult<crate::egress_profiles::EgressProfileSelection> {
    Ok(crate::egress_profiles::EgressProfiles::from_config(
        r#"{"alpha":{"allow":[{"domain":"alpha.example.test"}]},"sensor":{"allow":[{"domain":"sensor.example.test"}]}}"#,
    )?
    .parse_fork_additions(Some(header))?)
}

fn federated_context() -> TestResult<ForkFederatedCreateContext> {
    Ok(ForkFederatedCreateContext {
        egress_profiles: Some(egress_selection("+sensor")?),
        issuer: UpstreamIssuer::parse("example-issuer")?,
        org_id: UpstreamOrgId::parse("upstream-org")?,
        subject_id: UpstreamSubjectId::parse("upstream-user")?,
        service_grant_base64: Some("b3BhcXVlLWdyYW50".to_string()),
        service_grant_expires_at_unix: Some(1_797_120_000),
        service_grant_issued_at_unix: Some(1_796_515_200),
    })
}

/// Federated forks: the full context with egress additions on a frozen
/// source whose selection carries them, the context an older release wrote
/// before issued-at and additions, and the full context after its grant was
/// scrubbed.
fn federated_payloads() -> TestResult<Vec<(&'static str, ForkSandboxPayloadV1)>> {
    let mut config = target_config()?;
    config.volume_encryption = true;
    config.egress_profiles = egress_selection("+alpha +sensor")?;
    config.added_egress_profiles = egress_selection("+sensor")?;
    let full = ForkSandboxPayloadV1 {
        federated_create: Some(federated_context()?),
        workflow: ForkWorkflowState::MaterializingArtifact(ForkMaterializingArtifact {
            source: ForkFrozenSource {
                execution_generation: 7,
                lifecycle: ForkSourceLifecycle::Started,
                target_config: config,
            },
            capture_id: CAPTURE,
            progress: ForkArtifactProgress::Live(ForkLiveCaptureProgress {
                capture_operation_id: None,
                local_artifact_id: None,
                backup_attempt_id: None,
                backup_attempt_count: 0,
            }),
        }),
        ..base_payload()?
    };
    let older = ForkSandboxPayloadV1 {
        federated_create: Some(ForkFederatedCreateContext {
            egress_profiles: None,
            service_grant_issued_at_unix: None,
            ..federated_context()?
        }),
        ..base_payload()?
    };
    let mut scrubbed = full.clone();
    scrubbed
        .federated_create
        .as_mut()
        .ok_or("the full payload is federated")?
        .service_grant_base64 = None;
    Ok(vec![
        ("federated with egress additions", full),
        ("federated before issued-at and additions", older),
        ("federated after the grant scrub", scrubbed),
    ])
}

/// Decodes `fixture` through the executor's read path, compares each element
/// with `expected`, and re-encodes the decoded payloads with
/// `serde_json::to_value`, as admission and the store write them, to the
/// fixture's JSON value.
fn assert_fork_fixture(
    name: &str,
    fixture: &str,
    expected: &[(&str, ForkSandboxPayloadV1)],
) -> TestResult<Vec<ForkSandboxPayloadV1>> {
    let stored: Vec<serde_json::Value> = serde_json::from_str(fixture)?;
    assert_eq!(stored.len(), expected.len(), "{name}: case count");
    let mut decoded = Vec::new();
    for (value, (case, want)) in stored.iter().zip(expected) {
        let payload = decode_fork_payload(value.clone())?;
        assert_eq!(&payload, want, "{name}: {case}");
        assert_eq!(
            &serde_json::to_value(ForkSandboxPayload::from_payload(payload.clone()))?,
            value,
            "{name}: {case}: re-encoded value"
        );
        decoded.push(payload);
    }
    Ok(decoded)
}

#[test]
fn v1_fork_payload_fixture_decodes_and_re_encodes_in_every_phase() -> TestResult {
    let cases = every_phase()?;
    let covered: BTreeSet<_> = cases
        .iter()
        .flat_map(|(_, payload)| variants(payload))
        .collect();
    assert_eq!(covered, BTreeSet::from(EVERY_VARIANT), "every variant");
    assert_fork_fixture(
        "fork-v1-phases.json",
        include_str!("fixtures/fork-v1-phases.json"),
        &cases,
    )?;
    Ok(())
}

/// The executor refuses a classed fork unless its source is suspended, so a
/// V2 payload never carries a live capture, a refreeze, or a started or
/// paused source.
#[test]
fn v2_fork_payload_fixture_decodes_and_re_encodes_for_a_suspended_source() -> TestResult {
    let base = base_payload()?;
    let restoring = || -> TestResult<ForkRestoringTarget> {
        Ok(ForkRestoringTarget {
            source: frozen(ForkSourceLifecycle::Suspended)?,
            fork_snapshot_id: FORK_SNAPSHOT,
            fork_snapshot_storage_location_id: FORK_SNAPSHOT_LOCATION,
        })
    };
    let classed = |workflow| ForkSandboxPayloadV1 {
        disk_storage_class: Some(ForkDiskStorageClass::Cold),
        workflow,
        ..base.clone()
    };
    let expected = [
        (
            "awaiting_source",
            ForkSandboxPayloadV1 {
                disk_storage_class: Some(ForkDiskStorageClass::Hot),
                ..base.clone()
            },
        ),
        (
            "materializing_artifact, suspended source",
            ForkSandboxPayloadV1 {
                disk_storage_class: Some(ForkDiskStorageClass::Cold),
                workflow: ForkWorkflowState::MaterializingArtifact(ForkMaterializingArtifact {
                    source: frozen(ForkSourceLifecycle::Suspended)?,
                    capture_id: CAPTURE,
                    progress: ForkArtifactProgress::Suspended(ForkSuspendedArtifact {
                        source_snapshot_id: SOURCE_SNAPSHOT,
                        source_snapshot_storage_location_id: SOURCE_SNAPSHOT_LOCATION,
                    }),
                }),
                ..base.clone()
            },
        ),
        (
            "restoring_target, suspended source",
            classed(ForkWorkflowState::RestoringTarget(restoring()?)),
        ),
        (
            "target_completed, succeeded",
            classed(ForkWorkflowState::TargetCompleted(ForkCompletedTarget {
                restore: restoring()?,
                result: ForkTargetOutcome::Succeeded {
                    sandbox_id: TARGET,
                    template_id: "tpl-seed".to_string(),
                    ecw_host_domain: Some("e2b.example.test".to_string()),
                    credential_epoch: EcwCredentialEpoch::new(3)?,
                },
            })),
        ),
        (
            "target_completed, failed",
            classed(ForkWorkflowState::TargetCompleted(ForkCompletedTarget {
                restore: restoring()?,
                result: ForkTargetOutcome::Failed {
                    code: 500,
                    message: "restore failed".to_string(),
                },
            })),
        ),
    ];
    assert_fork_fixture(
        "fork-v2-phases.json",
        include_str!("fixtures/fork-v2-phases.json"),
        &expected,
    )?;
    Ok(())
}

#[test]
fn federated_fork_payload_fixture_decodes_re_encodes_and_scrubs() -> TestResult {
    const FIXTURE: &str = include_str!("fixtures/fork-federated.json");
    let decoded = assert_fork_fixture("fork-federated.json", FIXTURE, &federated_payloads()?)?;

    // The database-side scrub rule removes the grant by this JSON path, so
    // the stored key must stay where the rule points.
    let stored: Vec<serde_json::Value> = serde_json::from_str(FIXTURE)?;
    let grant_path = format!("/{}", FORK_FEDERATED_SERVICE_GRANT_JSON_PATH.join("/"));
    assert_eq!(
        stored[0].pointer(&grant_path),
        Some(&serde_json::json!("b3BhcXVlLWdyYW50"))
    );
    assert_eq!(stored[2].pointer(&grant_path), None);

    let mut scrubbed = decoded[0].clone();
    assert!(scrubbed.scrub_federated_service_grant());
    assert_eq!(
        serde_json::to_value(ForkSandboxPayload::from_payload(scrubbed))?,
        stored[2]
    );
    Ok(())
}

/// The digest is the SHA-256 of the compact preimage, computed outside this
/// crate. Optional members are omitted when unset, so a request that sets
/// none of them keeps the digest it had before they existed. No release sets
/// a storage class yet, so the `HOT` and `COLD` cases pin what a later writer
/// must produce.
#[test]
fn fork_request_fingerprints_keep_their_digests() -> TestResult {
    let plain = ForkRequest::from_wire(Some(300), Some(1))?;
    let subject = UpstreamSubjectId::parse("upstream-user")?;
    let additions = egress_selection("+alpha +sensor")?;
    let none = crate::egress_profiles::EgressProfileSelection::default();
    let cases = [
        (
            plain,
            None,
            &none,
            r#"{"source_sandbox_id":"01930000-0000-7000-8000-000000000001","requested_timeout_seconds":300,"requested_count":1}"#,
            "af14a0a8ef98c944ddcef956a4bbe2795425354f96ad21d529448f0f4b6bb061",
        ),
        (
            plain,
            Some(&subject),
            &none,
            r#"{"source_sandbox_id":"01930000-0000-7000-8000-000000000001","requested_timeout_seconds":300,"requested_count":1,"federated_subject_id":"upstream-user"}"#,
            "c058a8a0ba6924dc6254502c50f603fb35df48149483a3ed82c0b07a34929959",
        ),
        (
            plain,
            Some(&subject),
            &additions,
            r#"{"source_sandbox_id":"01930000-0000-7000-8000-000000000001","requested_timeout_seconds":300,"requested_count":1,"federated_subject_id":"upstream-user","egress_profile_additions":["alpha","sensor"]}"#,
            "f36ced04e1699cd21f45491e4ab033f12197970ca86a58426783e78d8b65f29f",
        ),
        (
            plain.with_disk_storage_class(ForkDiskStorageClass::Hot),
            None,
            &none,
            r#"{"source_sandbox_id":"01930000-0000-7000-8000-000000000001","requested_timeout_seconds":300,"requested_count":1,"disk_storage_class":"HOT"}"#,
            "ce6b168210307f6db001fbade7dad20ee924a4d5318a0b0517377fba1e662295",
        ),
        (
            plain.with_disk_storage_class(ForkDiskStorageClass::Cold),
            Some(&subject),
            &additions,
            r#"{"source_sandbox_id":"01930000-0000-7000-8000-000000000001","requested_timeout_seconds":300,"requested_count":1,"federated_subject_id":"upstream-user","egress_profile_additions":["alpha","sensor"],"disk_storage_class":"COLD"}"#,
            "afa8a5950b99fe292f0969600463a071426a3a7b7bda41373f2143586194752c",
        ),
    ];
    for (request, subject, additions, preimage, digest) in cases {
        assert_eq!(hex::encode(Sha256::digest(preimage)), digest, "{preimage}");
        assert_eq!(
            fork_request_fingerprint(SOURCE, request, subject, additions)?,
            RequestFingerprint::parse(digest)?,
            "{preimage}"
        );
    }
    Ok(())
}

/// Every fork's idempotency lock and stored record are keyed by this path
/// template, so a retry that lands on another release finds the same lock
/// and record. Releases before the `sbx_` switch match a fork's source by
/// the bare UUID that the default `target_id` records.
#[test]
fn fork_idempotency_path_and_target_id_keep_their_form() {
    assert_eq!(FORK_PATH_TEMPLATE.as_str(), "/sandboxes/{sandboxID}/fork");
    assert_eq!(
        fork_operation_target_id(SOURCE, false),
        "01930000-0000-7000-8000-000000000001"
    );
    assert_eq!(
        fork_operation_target_id(SOURCE, true),
        "sbx_01930000-0000-7000-8000-000000000001"
    );
}
