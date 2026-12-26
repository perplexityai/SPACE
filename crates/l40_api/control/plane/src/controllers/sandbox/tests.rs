use super::*;
use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_template_model::TemplateId;

mod touch_auto_lifecycle_tests {
    use super::*;

    #[test]
    fn deadline_generation_requires_current_authoritative_runtime_identity() {
        use pplx_space_sbx_mgr_client::proto::{SandboxInfo, SandboxLifecycleState, StateResponse};

        let sandbox_id = SandboxId::new();
        let observed = SandboxInfo {
            sandbox_id: sandbox_id.to_string(),
            lifecycle: Some(SandboxLifecycleState::Started as i32),
            execution_generation: Some(7),
            // Historical provenance must never substitute for current identity.
            route_provenance_execution_generation: Some(42),
            ..Default::default()
        };
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Observation {
            Current,
            Missing,
            Foreign,
            Duplicate,
            UnexpectedSibling,
            ContradictoryAbsence,
            Degraded,
            MissingLifecycle,
            InvalidLifecycle,
            NotStarted,
            MissingGeneration,
            ZeroGeneration,
            NegativeGeneration,
        }
        use Observation::*;
        for scenario in [
            Current,
            Missing,
            Foreign,
            Duplicate,
            UnexpectedSibling,
            ContradictoryAbsence,
            Degraded,
            MissingLifecycle,
            InvalidLifecycle,
            NotStarted,
            MissingGeneration,
            ZeroGeneration,
            NegativeGeneration,
        ] {
            let mut response = StateResponse {
                sandboxes: vec![observed.clone()],
                ..Default::default()
            };
            match scenario {
                Current => {}
                Missing => response.sandboxes.clear(),
                Foreign => response.sandboxes[0].sandbox_id = SandboxId::new().to_string(),
                Duplicate => response.sandboxes.push(observed.clone()),
                UnexpectedSibling => response.sandboxes.push(SandboxInfo {
                    sandbox_id: SandboxId::new().to_string(),
                    ..observed.clone()
                }),
                ContradictoryAbsence => response.missing_ids.push(sandbox_id.to_string()),
                Degraded => response.sandboxes[0].state_degraded = true,
                MissingLifecycle => response.sandboxes[0].lifecycle = None,
                InvalidLifecycle => response.sandboxes[0].lifecycle = Some(i32::MAX),
                NotStarted => {
                    response.sandboxes[0].lifecycle = Some(SandboxLifecycleState::Starting as i32)
                }
                MissingGeneration => response.sandboxes[0].execution_generation = None,
                ZeroGeneration => response.sandboxes[0].execution_generation = Some(0),
                NegativeGeneration => response.sandboxes[0].execution_generation = Some(-1),
            }
            let result = updates::observed_access_idle_generation(sandbox_id, response);
            assert_eq!(
                result.ok().map(|generation| generation.get()),
                (scenario == Current).then_some(7),
                "{scenario:?}"
            );
        }
    }

    #[test]
    fn deadline_success_requires_specific_acknowledgement() {
        for (result, successful) in [
            (AutoLifecycleTouchResult::Unspecified as i32, false),
            (AutoLifecycleTouchResult::Applied as i32, true),
            (AutoLifecycleTouchResult::AlreadyCurrent as i32, true),
            (AutoLifecycleTouchResult::NotStarted as i32, false),
            (AutoLifecycleTouchResult::Disabled as i32, false),
            (i32::MAX, false),
        ] {
            for acknowledgement in [None, Some("1"), Some("0"), Some("")] {
                let mut response = tonic::Response::new(TouchAutoLifecycleResponse { result });
                if let Some(value) = acknowledgement {
                    response.metadata_mut().insert(
                        pplx_space_sbx_mgr_client::ACCESS_IDLE_UPDATE_ACK_METADATA,
                        tonic::metadata::MetadataValue::from_static(value),
                    );
                }
                let outcome = updates::require_access_idle_update_acknowledgement(response);
                assert_eq!(
                    outcome.is_ok(),
                    acknowledgement == Some("1") && successful,
                    "result={result}, acknowledgement={acknowledgement:?}"
                );
            }
        }
    }

    #[test]
    fn touch_response_returns_typed_result() {
        let outcome = updates::touch_auto_lifecycle_response_outcome(Ok(tonic::Response::new(
            TouchAutoLifecycleResponse {
                result: AutoLifecycleTouchResult::AlreadyCurrent as i32,
            },
        )))
        .unwrap();

        assert_eq!(outcome, AutoLifecycleTouchOutcome::AlreadyCurrent);
    }

    #[test]
    fn touch_response_rejects_an_unknown_result() {
        for result in [AutoLifecycleTouchResult::Unspecified as i32, i32::MAX] {
            updates::touch_auto_lifecycle_response_outcome(Ok(tonic::Response::new(
                TouchAutoLifecycleResponse { result },
            )))
            .unwrap_err();
        }
    }

    #[test]
    fn touch_response_classifies_transport_error_separately() {
        let outcome = updates::touch_auto_lifecycle_response_outcome(Err(tonic::Status::unknown(
            "transport error",
        )))
        .unwrap();

        assert_eq!(outcome, AutoLifecycleTouchOutcome::TransportUnavailable);
    }

    #[test]
    fn touch_response_propagates_application_rpc_error() {
        let result = updates::touch_auto_lifecycle_response_outcome(Err(
            tonic::Status::failed_precondition("sandbox is not started"),
        ));

        result.unwrap_err();
    }
}

mod policy_tests {

    use pplx_space_sandbox_model::SandboxId;
    use std::collections::BTreeMap;

    use pplx_space_auto_lifecycle::{
        AutoLifecycleConditionKind, AutoLifecycleConditionSet, AutoLifecycleConditionSetId,
        AutoLifecycleWakePolicy, AutoLifecycleWakeSource,
    };

    use super::*;
    use crate::controllers::sandbox::ports::{
        SANDBOX_PORT_APPLY_APPLIED, SANDBOX_PORT_DESIRED_OPEN, sandbox_port_exposure_ready_on_node,
    };

    #[test]
    fn create_auto_lifecycle_policy_rejects_invalid_policy() {
        let policy = AutoLifecyclePolicy {
            condition_sets: BTreeMap::from([(
                AutoLifecycleConditionSetId::AccessIdle,
                AutoLifecycleConditionSet {
                    kind: AutoLifecycleConditionKind::GuestActivity,
                    activity_source: None,
                    max_guest_idle_extension: None,
                },
            )]),
            ..Default::default()
        };

        let error = create_auto_lifecycle_policy(Some(policy)).unwrap_err();
        assert!(error.to_string().contains("access_idle"));
    }

    #[test]
    fn create_auto_lifecycle_policy_normalizes_policy() {
        let policy = AutoLifecyclePolicy {
            wake: AutoLifecycleWakePolicy {
                on: vec![
                    AutoLifecycleWakeSource::Command,
                    AutoLifecycleWakeSource::Access,
                    AutoLifecycleWakeSource::Command,
                ],
            },
            ..Default::default()
        };

        let policy = create_auto_lifecycle_policy(Some(policy)).unwrap();
        assert_eq!(
            policy.wake.on,
            vec![
                AutoLifecycleWakeSource::Access,
                AutoLifecycleWakeSource::Command
            ]
        );
    }

    #[test]
    fn sandbox_port_exposure_ready_requires_matching_node_and_bridge_observation() {
        let node_id = NodeId::from_uuid(Uuid::from_u128(1));
        let other_node_id = NodeId::from_uuid(Uuid::from_u128(2));
        let exposure = SandboxPortExposure {
            sandbox_id: SandboxId::from_uuid(Uuid::nil()),
            protocol: "tcp".to_string(),
            guest_port: 3000,
            visibility: "private".to_string(),
            source: "ecw".to_string(),
            desired_state: SANDBOX_PORT_DESIRED_OPEN.to_string(),
            apply_state: SANDBOX_PORT_APPLY_APPLIED.to_string(),
            last_applied_node_id: Some(node_id),
            last_error: None,
            last_bridge_status: Some("loopback_forwarded".to_string()),
            last_applied_bridge_generation: Some("generation-1".to_string()),
            last_observed_at: Some(time::OffsetDateTime::now_utc()),
            created_at: time::OffsetDateTime::UNIX_EPOCH,
            updated_at: time::OffsetDateTime::UNIX_EPOCH,
        };

        assert!(sandbox_port_exposure_ready_on_node(
            &exposure,
            Some(node_id)
        ));
        assert!(!sandbox_port_exposure_ready_on_node(
            &exposure,
            Some(other_node_id)
        ));
        assert!(!sandbox_port_exposure_ready_on_node(&exposure, None));
    }

    #[test]
    fn sandbox_port_exposure_missing_bridge_observation_is_not_ready() {
        let node_id = NodeId::from_uuid(Uuid::from_u128(1));
        let exposure = SandboxPortExposure {
            sandbox_id: SandboxId::from_uuid(Uuid::nil()),
            protocol: "tcp".to_string(),
            guest_port: 3000,
            visibility: "private".to_string(),
            source: "ecw".to_string(),
            desired_state: SANDBOX_PORT_DESIRED_OPEN.to_string(),
            apply_state: SANDBOX_PORT_APPLY_APPLIED.to_string(),
            last_applied_node_id: Some(node_id),
            last_error: None,
            last_bridge_status: None,
            last_applied_bridge_generation: None,
            last_observed_at: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
            updated_at: time::OffsetDateTime::UNIX_EPOCH,
        };

        assert!(!sandbox_port_exposure_ready_on_node(
            &exposure,
            Some(node_id)
        ));
    }

    #[test]
    fn sandbox_port_exposure_pending_is_not_applied() {
        let node_id = NodeId::from_uuid(Uuid::from_u128(1));
        let exposure = SandboxPortExposure {
            sandbox_id: SandboxId::from_uuid(Uuid::nil()),
            protocol: "tcp".to_string(),
            guest_port: 3000,
            visibility: "private".to_string(),
            source: "ecw".to_string(),
            desired_state: SANDBOX_PORT_DESIRED_OPEN.to_string(),
            apply_state: "pending".to_string(),
            last_applied_node_id: Some(node_id),
            last_error: None,
            last_bridge_status: None,
            last_applied_bridge_generation: None,
            last_observed_at: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
            updated_at: time::OffsetDateTime::UNIX_EPOCH,
        };

        assert!(!sandbox_port_exposure_ready_on_node(
            &exposure,
            Some(node_id)
        ));
    }

    #[test]
    fn proxy_failure_bridge_close_skips_dormant_and_terminal_lifecycles() {
        assert!(super::ports::sandbox_lifecycle_may_have_live_loopback_bridge("started"));
        assert!(super::ports::sandbox_lifecycle_may_have_live_loopback_bridge("restoring"));
        assert!(!super::ports::sandbox_lifecycle_may_have_live_loopback_bridge("paused"));
        assert!(!super::ports::sandbox_lifecycle_may_have_live_loopback_bridge("suspended"));
        assert!(!super::ports::sandbox_lifecycle_may_have_live_loopback_bridge("stopped"));
    }

    #[test]
    fn sandbox_port_exposure_admission_enforces_guest_listener_budget() {
        super::ports::enforce_sandbox_port_exposure_capacity(
            pplx_space_sandbox_model::MAX_SANDBOX_PORT_EXPOSURES as i64 - 1,
            false,
        )
        .unwrap();
        let error = super::ports::enforce_sandbox_port_exposure_capacity(
            pplx_space_sandbox_model::MAX_SANDBOX_PORT_EXPOSURES as i64,
            false,
        )
        .unwrap_err();
        assert_eq!(error.status(), axum::http::StatusCode::CONFLICT);
        super::ports::enforce_sandbox_port_exposure_capacity(
            pplx_space_sandbox_model::MAX_SANDBOX_PORT_EXPOSURES as i64,
            true,
        )
        .expect("existing desired-open exposure remains idempotent above the new admission limit");
    }
}

mod template_release_resolution_postgres_tests {
    use pplx_space_db_test_fixtures::pg_test_db;
    use pplx_space_net_common::NetworkPolicyV1;
    use pplx_space_node_model::{NodeRole, SubstrateKind};
    use pplx_space_node_registration_store::direct::registry::{self, RegistryNodeWrite};
    use pplx_space_template_model::{TemplateDesiredState, TemplateTag, TemplateVisibility};
    use pplx_space_template_release_store::registration;
    use pplx_space_template_store::release_tags;
    use pplx_space_template_store::templates::{self, NewTemplate};
    use sqlx::PgPool;

    use super::*;

    const TEMPLATE_COMMIT_SHA_TAG: &str = "62f56c72e6af1173d3e6445c778be4a392d9e442";

    /// Seeded org ids from the baseline migration.
    const TENANT_ORG: &str = "00000000-0000-0000-0000-000000000003";
    const OTHER_ORG: &str = "00000000-0000-0000-0000-000000000002";

    fn org(id: &str) -> OrgId {
        OrgId::from_uuid(Uuid::parse_str(id).expect("valid org UUID"))
    }

    use pplx_space_test_env::TestResult;

    #[tokio::test(flavor = "current_thread")]
    async fn resolves_custom_template_commit_sha_tag_to_distinct_content_hash() -> TestResult {
        let db = pg_test_db().await?;
        let content_hash =
            "sha256:1111111111111111111111111111111111111111111111111111111111111111";

        insert_template(
            &db.pool,
            "custom-template",
            None,
            TemplateVisibility::Generic,
        )
        .await?;
        let release_id =
            insert_release(&db.pool, "custom-template", content_hash, None, None).await?;
        insert_tag(
            &db.pool,
            release_id,
            "custom-template",
            TEMPLATE_COMMIT_SHA_TAG,
        )
        .await?;

        insert_release_with_latest_tag(
            &db.pool,
            "custom-template",
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            None,
        )
        .await?;

        let template = format!("custom-template:{TEMPLATE_COMMIT_SHA_TAG}")
            .parse::<TemplateReference>()
            .unwrap();
        assert_eq!(
            template.tag().map(|tag| tag.as_str()),
            Some(TEMPLATE_COMMIT_SHA_TAG)
        );
        assert_eq!(template.artifact_digest(), None);

        let resolved = resolve_template_release(
            &Db::from(db.pool.clone()),
            &template,
            RuntimeKind::Firecracker,
            OrgId::new(),
            ReleaseMissReport::Classified,
        )
        .await?;

        assert_eq!(resolved, (release_id, content_hash.to_string()));
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn missing_explicit_tag_does_not_resolve_latest() -> TestResult {
        let db = pg_test_db().await?;
        let content_hash =
            "sha256:2222222222222222222222222222222222222222222222222222222222222222";
        insert_template(
            &db.pool,
            "custom-template",
            None,
            TemplateVisibility::Generic,
        )
        .await?;
        let caller_org = OrgId::new();
        let missing = "custom-template:v123".parse::<TemplateReference>()?;
        let error = resolve_template_release(
            &Db::from(db.pool.clone()),
            &missing,
            RuntimeKind::Firecracker,
            caller_org,
            ReleaseMissReport::Classified,
        )
        .await
        .unwrap_err();
        assert_eq!(error.status(), axum::http::StatusCode::NOT_FOUND);

        let release_id =
            insert_release_with_latest_tag(&db.pool, "custom-template", content_hash, None).await?;
        let error = resolve_template_release(
            &Db::from(db.pool.clone()),
            &missing,
            RuntimeKind::Firecracker,
            caller_org,
            ReleaseMissReport::Classified,
        )
        .await
        .unwrap_err();
        assert_eq!(error.status(), axum::http::StatusCode::NOT_FOUND);
        assert_eq!(
            error.template_release_miss(),
            Some(TemplateReleaseMiss::NoMatchingRelease),
            "{error}"
        );
        assert!(error.to_string().contains("tag 'v123'"), "{error}");
        for reference in ["custom-template:latest", "custom-template"] {
            let template = reference.parse::<TemplateReference>()?;

            let resolved = resolve_template_release(
                &Db::from(db.pool.clone()),
                &template,
                RuntimeKind::Firecracker,
                caller_org,
                ReleaseMissReport::Classified,
            )
            .await?;

            assert_eq!(resolved, (release_id, content_hash.to_string()));
        }
        let missing_digest = "custom-template@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            .parse::<TemplateReference>()?;
        let error = resolve_template_release(
            &Db::from(db.pool.clone()),
            &missing_digest,
            RuntimeKind::Firecracker,
            caller_org,
            ReleaseMissReport::Classified,
        )
        .await
        .unwrap_err();
        assert_eq!(error.status(), axum::http::StatusCode::NOT_FOUND);
        Ok(())
    }

    /// Pins the backfill policy: an org-owned template left at the default
    /// `generic` visibility stays usable by every other org, so adding the
    /// visibility column is a no-op for existing workloads.
    #[tokio::test(flavor = "current_thread")]
    async fn create_resolution_allows_org_owned_template_releases_during_rollout() -> TestResult {
        let db = pg_test_db().await?;
        let tenant_org_id = Uuid::parse_str(TENANT_ORG)?;
        let cross_org_caller = org(OTHER_ORG);
        let content_hash =
            "sha256:3333333333333333333333333333333333333333333333333333333333333333";

        insert_template(
            &db.pool,
            "tenant-private",
            Some(tenant_org_id),
            TemplateVisibility::Generic,
        )
        .await?;
        let release_id = insert_release_with_latest_tag(
            &db.pool,
            "tenant-private",
            content_hash,
            Some(tenant_org_id),
        )
        .await?;

        let tagged_template = "tenant-private:latest"
            .parse::<TemplateReference>()
            .unwrap();
        let resolved_tag = resolve_template_release(
            &Db::from(db.pool.clone()),
            &tagged_template,
            RuntimeKind::Firecracker,
            cross_org_caller,
            ReleaseMissReport::Classified,
        )
        .await?;
        assert_eq!(resolved_tag, (release_id, content_hash.to_string()));

        let digest_template = format!("tenant-private@{content_hash}")
            .parse::<TemplateReference>()
            .unwrap();
        let resolved_digest = resolve_template_release(
            &Db::from(db.pool.clone()),
            &digest_template,
            RuntimeKind::Firecracker,
            cross_org_caller,
            ReleaseMissReport::Classified,
        )
        .await?;
        assert_eq!(resolved_digest, (release_id, content_hash.to_string()));

        let wrong_runtime = resolve_template_release(
            &Db::from(db.pool.clone()),
            &digest_template,
            RuntimeKind::CloudHypervisor,
            cross_org_caller,
            ReleaseMissReport::Classified,
        )
        .await
        .unwrap_err();
        assert_eq!(wrong_runtime.status(), axum::http::StatusCode::NOT_FOUND);

        Ok(())
    }

    use crate::controllers::test_fixtures::insert_org_specific_template;

    /// A present template with the default network policy.
    async fn insert_template(
        pool: &PgPool,
        name: &str,
        owner_org: Option<Uuid>,
        visibility: TemplateVisibility,
    ) -> TestResult {
        templates::insert_if_absent(
            pool,
            NewTemplate {
                id: TemplateId::new(),
                name,
                description: None,
                org_id: owner_org.map(OrgId::from_uuid),
                visibility,
                network_policy: &NetworkPolicyV1::default(),
                desired_state: TemplateDesiredState::Present,
            },
        )
        .await?
        .ok_or("the template name is free")?;
        Ok(())
    }

    /// A Firecracker release of `name`'s template, owned by `owner_org` or,
    /// without one, by the template's owner.
    async fn insert_release(
        pool: &PgPool,
        name: &str,
        content_hash: &str,
        owner_org: Option<Uuid>,
        execution_metadata: Option<&serde_json::Value>,
    ) -> TestResult<Uuid> {
        let mut conn = pool.acquire().await?;
        let release = registration::insert_release(
            &mut *conn,
            name,
            "fc",
            content_hash,
            owner_org.map(OrgId::from_uuid),
            execution_metadata,
        )
        .await?
        .ok_or("the template exists and the release is new")?;
        Ok(release.id)
    }

    async fn insert_tag(pool: &PgPool, release_id: Uuid, name: &str, tag: &str) -> TestResult {
        if release_tags::insert_if_absent(pool, release_id, name, &TemplateTag::parse(tag)?).await?
        {
            Ok(())
        } else {
            Err(format!("{name} already has tag {tag}").into())
        }
    }

    async fn insert_release_with_latest_tag(
        pool: &PgPool,
        name: &str,
        content_hash: &str,
        owner_org: Option<Uuid>,
    ) -> TestResult<Uuid> {
        let release_id = insert_release(pool, name, content_hash, owner_org, None).await?;
        insert_tag(pool, release_id, name, "latest").await?;
        Ok(release_id)
    }

    async fn insert_builder_observed_template(
        pool: &PgPool,
        name: &str,
        content_hash: &str,
    ) -> TestResult {
        let builder_id = NodeId::new();
        registry::register_node(
            pool,
            builder_id,
            &RegistryNodeWrite {
                address: Some("10.0.0.10"),
                role: NodeRole::Builder,
                managed_by: SubstrateKind::Space,
                state: Some("ready"),
                stamp_heartbeat: false,
            },
        )
        .await?;
        let published = pplx_space_node_template_inventory_store::upsert_published_templates(
            pool,
            builder_id,
            &serde_json::json!([{
                "template_name": name,
                "content_hash": content_hash,
                "runtime": "fc",
            }]),
        )
        .await?;
        if published.len() == 1 {
            Ok(())
        } else {
            Err(format!("the inventory takes {name}'s build").into())
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn same_org_caller_resolves_org_specific_template() -> TestResult {
        let db = pg_test_db().await?;
        let content_hash =
            "sha256:4444444444444444444444444444444444444444444444444444444444444444";

        insert_org_specific_template(&db.pool, "tenant-secret", Uuid::parse_str(TENANT_ORG)?)
            .await?;
        let release_id = insert_release_with_latest_tag(
            &db.pool,
            "tenant-secret",
            content_hash,
            Some(Uuid::parse_str(TENANT_ORG)?),
        )
        .await?;

        let template = "tenant-secret:latest".parse::<TemplateReference>().unwrap();
        let resolved = resolve_template_release(
            &Db::from(db.pool.clone()),
            &template,
            RuntimeKind::Firecracker,
            org(TENANT_ORG),
            ReleaseMissReport::Classified,
        )
        .await?;

        assert_eq!(resolved, (release_id, content_hash.to_string()));
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cross_org_caller_gets_not_found_indistinguishable_from_absent() -> TestResult {
        let db = pg_test_db().await?;
        let content_hash =
            "sha256:5555555555555555555555555555555555555555555555555555555555555555";

        insert_org_specific_template(&db.pool, "tenant-secret", Uuid::parse_str(TENANT_ORG)?)
            .await?;
        insert_release_with_latest_tag(
            &db.pool,
            "tenant-secret",
            content_hash,
            Some(Uuid::parse_str(TENANT_ORG)?),
        )
        .await?;

        let denied_template = "tenant-secret:latest".parse::<TemplateReference>().unwrap();
        let denied = resolve_template_release(
            &Db::from(db.pool.clone()),
            &denied_template,
            RuntimeKind::Firecracker,
            org(OTHER_ORG),
            ReleaseMissReport::Classified,
        )
        .await
        .unwrap_err();
        assert_eq!(denied.status(), axum::http::StatusCode::NOT_FOUND);

        // The denial must be byte-identical (modulo the requested name) to a
        // truly-absent template so a caller can't probe which template names
        // exist in other orgs.
        let absent_template = "tenant-absent:latest".parse::<TemplateReference>().unwrap();
        let absent = resolve_template_release(
            &Db::from(db.pool.clone()),
            &absent_template,
            RuntimeKind::Firecracker,
            org(OTHER_ORG),
            ReleaseMissReport::Classified,
        )
        .await
        .unwrap_err();
        assert_eq!(absent.status(), axum::http::StatusCode::NOT_FOUND);
        assert_eq!(
            denied.to_string().replace("tenant-secret", "{name}"),
            absent.to_string().replace("tenant-absent", "{name}"),
        );

        assert_eq!(denied.template_release_miss(), None);
        assert_eq!(absent.template_release_miss(), None);

        // The digest path is gated too, with the digest-shaped message.
        let denied_digest_template = format!("tenant-secret@{content_hash}")
            .parse::<TemplateReference>()
            .unwrap();
        let denied_digest = resolve_template_release(
            &Db::from(db.pool.clone()),
            &denied_digest_template,
            RuntimeKind::Firecracker,
            org(OTHER_ORG),
            ReleaseMissReport::Classified,
        )
        .await
        .unwrap_err();
        assert_eq!(denied_digest.status(), axum::http::StatusCode::NOT_FOUND);
        assert_eq!(
            denied_digest.to_string(),
            format!(
                "no release found for template 'tenant-secret' runtime 'fc' hash '{content_hash}'"
            ),
        );
        assert_eq!(denied_digest.template_release_miss(), None);

        Ok(())
    }

    /// A miss on a template the caller may use says whether the template has
    /// any release at all, on the tag and digest paths alike; an absent or
    /// foreign template stays the plain not-found. The status and message do
    /// not depend on the cause, so synchronous surfaces cannot tell them apart.
    #[tokio::test(flavor = "current_thread")]
    async fn a_release_miss_says_whether_the_template_has_any_release() -> TestResult {
        use crate::controllers::TemplateReleaseMiss::{NoMatchingRelease, NoRelease};

        let db = pg_test_db().await?;
        let released_hash =
            "sha256:6666666666666666666666666666666666666666666666666666666666666666";
        let other_hash = "sha256:7777777777777777777777777777777777777777777777777777777777777777";
        let caller = Uuid::parse_str(OTHER_ORG)?;
        insert_org_specific_template(&db.pool, "own-unreleased", caller).await?;
        insert_org_specific_template(&db.pool, "own-released", caller).await?;
        insert_release_with_latest_tag(&db.pool, "own-released", released_hash, Some(caller))
            .await?;
        // Released, but `latest` points nowhere: only a `v1` tag exists.
        insert_org_specific_template(&db.pool, "own-untagged", caller).await?;
        let untagged_release =
            insert_release(&db.pool, "own-untagged", other_hash, Some(caller), None).await?;
        insert_tag(&db.pool, untagged_release, "own-untagged", "v1").await?;
        insert_org_specific_template(&db.pool, "foreign", Uuid::parse_str(TENANT_ORG)?).await?;

        for (reference, runtime, expected) in [
            (
                "own-unreleased:latest",
                RuntimeKind::Firecracker,
                Some(NoRelease),
            ),
            (
                &format!("own-unreleased@{other_hash}"),
                RuntimeKind::Firecracker,
                Some(NoRelease),
            ),
            // Every stored release is Firecracker's.
            (
                "own-released:latest",
                RuntimeKind::Gvisor,
                Some(NoMatchingRelease),
            ),
            (
                &format!("own-released@{released_hash}"),
                RuntimeKind::CloudHypervisor,
                Some(NoMatchingRelease),
            ),
            (
                &format!("own-released@{other_hash}"),
                RuntimeKind::Firecracker,
                Some(NoMatchingRelease),
            ),
            (
                "own-untagged:v2",
                RuntimeKind::Firecracker,
                Some(NoMatchingRelease),
            ),
            ("absent:latest", RuntimeKind::Firecracker, None),
            (
                &format!("absent@{other_hash}"),
                RuntimeKind::Firecracker,
                None,
            ),
            ("foreign:latest", RuntimeKind::Firecracker, None),
            (
                &format!("foreign@{other_hash}"),
                RuntimeKind::Firecracker,
                None,
            ),
        ] {
            let template = reference.parse::<TemplateReference>().unwrap();
            let error = resolve_template_release(
                &Db::from(db.pool.clone()),
                &template,
                runtime,
                org(OTHER_ORG),
                ReleaseMissReport::Classified,
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.status(),
                axum::http::StatusCode::NOT_FOUND,
                "{reference}"
            );
            assert_eq!(
                error.template_release_miss(),
                expected,
                "{reference} {runtime:?}"
            );
            let name = template.name().as_str();
            // The auto-lifecycle update resolves with a runtime that may not
            // be the sandbox's, so it keeps the plain not-found.
            let unclassified = resolve_template_release(
                &Db::from(db.pool.clone()),
                &template,
                runtime,
                org(OTHER_ORG),
                ReleaseMissReport::NotFound,
            )
            .await
            .unwrap_err();
            assert_eq!(unclassified.template_release_miss(), None, "{reference}");
            assert_eq!(unclassified.to_string(), error.to_string(), "{reference}");
            let shape = error.to_string().replace(&format!("'{name}'"), "'{name}'");
            let expected_shape = match template.artifact_digest() {
                Some(digest) => format!(
                    "no release found for template '{{name}}' runtime '{}' hash '{digest}'",
                    runtime.alias()
                ),
                None => format!(
                    "no release found for template '{{name}}' runtime '{}' tag '{}'",
                    runtime.alias(),
                    template.tag().unwrap().as_str()
                ),
            };
            assert_eq!(shape, expected_shape, "{reference}");
        }
        Ok(())
    }

    #[rstest::rstest]
    #[case::generic(None, "generic", OTHER_ORG)]
    #[case::private_owner(Some(TENANT_ORG), "org_specific", TENANT_ORG)]
    #[case::private_foreign(Some(TENANT_ORG), "org_specific", OTHER_ORG)]
    #[tokio::test]
    async fn inventory_cannot_mint_releases_or_tags(
        #[case] owner: Option<&str>,
        #[case] visibility: &str,
        #[case] caller: &str,
    ) -> TestResult {
        let db = pg_test_db().await?;
        let name = "observed-tpl";
        let hash = "sha256:6666666666666666666666666666666666666666666666666666666666666666";
        insert_template(
            &db.pool,
            name,
            owner.map(Uuid::parse_str).transpose()?,
            TemplateVisibility::parse(visibility)?,
        )
        .await?;
        insert_builder_observed_template(&db.pool, name, hash).await?;

        for reference in [
            format!("{name}:latest"),
            format!("{name}:missing"),
            format!("{name}@{hash}"),
        ] {
            let error = resolve_template_release(
                &Db::from(db.pool.clone()),
                &reference.parse()?,
                RuntimeKind::Firecracker,
                org(caller),
                ReleaseMissReport::Classified,
            )
            .await
            .expect_err("inventory cannot publish a release");
            assert_eq!(error.status(), axum::http::StatusCode::NOT_FOUND);
        }

        // Every release of the template (it is present, and unowned or owned
        // by `owner`), and their tags: a tag names its template's release
        // (the tags' foreign key is on the release id and template name), so
        // these are all of the template's tags.
        let owner_orgs = owner
            .map(|owner| Uuid::parse_str(owner).map(OrgId::from_uuid))
            .transpose()?
            .into_iter()
            .collect::<Vec<_>>();
        let releases = pplx_space_template_release_store::lookup::releases_unowned_or_owned_by(
            &db.pool,
            &owner_orgs,
        )
        .await?
        .into_iter()
        .filter(|release| release.template_name == name)
        .map(|release| release.id)
        .collect::<Vec<_>>();
        let tags = release_tags::list_for_releases(&db.pool, &releases).await?;
        let counts = (releases.len(), tags.len());
        assert_eq!(counts, (0, 0));
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn published_latest_wins_over_observed_inventory() -> TestResult {
        let db = pg_test_db().await?;
        let template_name = "observed-retag";
        let republished_hash =
            "sha256:1212121212121212121212121212121212121212121212121212121212121212";
        let newer_hash = "sha256:1313131313131313131313131313131313131313131313131313131313131313";

        insert_template(&db.pool, template_name, None, TemplateVisibility::Generic).await?;
        // Registered in this order, so the republished build is the older.
        insert_release(&db.pool, template_name, republished_hash, None, None).await?;
        let newer_release_id =
            insert_release_with_latest_tag(&db.pool, template_name, newer_hash, None).await?;
        pplx_space_cluster_pool::upsert_fc_warm_pool_policy(
            &db.pool,
            &pplx_space_cluster_pool::WarmPoolPolicyUpsert {
                template_name,
                vcpu: 2,
                memory_mib: 1024,
                disk_mib: None,
                min_ready_slots: 1,
                max_ready_slots: 10,
                refill_per_tick: 5,
                max_warming_slots: 10,
                retain_releases: 1,
                disk_io_max_operations_per_sec: None,
                disk_io_max_bandwidth_mib_per_sec: None,
                enabled: true,
                reset_disk_to_template_default: false,
                reset_disk_io_to_default: false,
            },
        )
        .await?;
        insert_builder_observed_template(&db.pool, template_name, republished_hash).await?;

        let before_modified_at = pplx_space_template_store::test_support::tag_modified_at(
            &db.pool,
            template_name,
            "latest",
        )
        .await?
        .ok_or("no latest tag")?;
        let resolved = resolve_template_release(
            &Db::from(db.pool.clone()),
            &format!("{template_name}:latest").parse()?,
            RuntimeKind::Firecracker,
            org(OTHER_ORG),
            ReleaseMissReport::Classified,
        )
        .await?;
        let mut tx = db.pool.begin().await?;
        let latest_release = pplx_space_template_store::release_tags::current_release_locked(
            &mut *tx,
            template_name,
            "latest",
        )
        .await?
        .ok_or("no latest tag")?;
        tx.commit().await?;
        let latest = (
            latest_release,
            pplx_space_template_store::test_support::tag_modified_at(
                &db.pool,
                template_name,
                "latest",
            )
            .await?
            .ok_or("no latest tag")?,
        );
        let protected = pplx_space_cluster_pool::WarmPoolStore::new(
            pplx_space_postgres_pool::Db::from(db.pool.clone()),
        )
        .protected_template_releases()
        .await?;

        assert_eq!(resolved, (newer_release_id, newer_hash.to_string()));
        assert_eq!(latest.0, newer_release_id);
        assert_eq!(latest.1, before_modified_at);
        assert!(!protected.iter().any(|release| {
            release.template_name == template_name && release.content_hash == republished_hash
        }));
        assert!(protected.iter().any(|release| {
            release.template_name == template_name && release.content_hash == newer_hash
        }));

        Ok(())
    }

    /// The release lookup itself must be visibility-constrained in SQL, not
    /// just hidden behind the up-front gate: a template published or flipped
    /// to org_specific between the gate read and the release lookup (separate
    /// READ COMMITTED statements) must still not resolve cross-org. Calling
    /// the lookup directly simulates that race window.
    #[tokio::test(flavor = "current_thread")]
    async fn release_lookup_rechecks_visibility_in_sql() -> TestResult {
        let db = pg_test_db().await?;
        let content_hash =
            "sha256:8888888888888888888888888888888888888888888888888888888888888888";

        insert_org_specific_template(&db.pool, "tenant-secret", Uuid::parse_str(TENANT_ORG)?)
            .await?;
        let release_id = insert_release_with_latest_tag(
            &db.pool,
            "tenant-secret",
            content_hash,
            Some(Uuid::parse_str(TENANT_ORG)?),
        )
        .await?;

        let cross_org = resolve_template_release_by_tag(
            &Db::from(db.pool.clone()),
            &TemplateName::parse("tenant-secret")?,
            &TemplateTag::latest(),
            RuntimeKind::Firecracker,
            org(OTHER_ORG),
        )
        .await?;
        assert_eq!(cross_org, None, "cross-org caller must not see the release");

        let same_org = resolve_template_release_by_tag(
            &Db::from(db.pool.clone()),
            &TemplateName::parse("tenant-secret")?,
            &TemplateTag::latest(),
            RuntimeKind::Firecracker,
            org(TENANT_ORG),
        )
        .await?;
        assert_eq!(same_org, Some((release_id, content_hash.to_string())));

        for (caller, expected) in [
            (org(OTHER_ORG), None),
            (
                org(TENANT_ORG),
                Some((release_id, content_hash.to_string())),
            ),
        ] {
            let resolved = pplx_space_template_release_store::lookup::resolve_by_digest(
                &db.pool,
                &TemplateName::parse("tenant-secret")?,
                content_hash.parse()?,
                RuntimeKind::Firecracker,
                caller,
            )
            .await?;
            assert_eq!(resolved, expected);
        }

        Ok(())
    }

    /// A digest resolves to its original release (the first registered),
    /// never a twin bound to another environment that was registered after
    /// it. Twins exist only once the `(template_name, hash)` unique index is
    /// dropped, which the test does to stand in for the contract migration.
    #[tokio::test(flavor = "current_thread")]
    async fn digest_lookup_resolves_the_original_not_a_twin() -> TestResult {
        let db = pg_test_db().await?;
        let content_hash =
            "sha256:7777777777777777777777777777777777777777777777777777777777777777";
        insert_org_specific_template(&db.pool, "tenant-twin", Uuid::parse_str(TENANT_ORG)?).await?;
        sqlx::query("DROP INDEX IF EXISTS idx_template_releases_template_name_hash_unique")
            .execute(&db.pool)
            .await?;
        // The twins go into the heap first, so a lookup with no age order
        // would scan one of them first.
        for seed in ["a", "b", "c"] {
            insert_release(
                &db.pool,
                "tenant-twin",
                content_hash,
                Some(Uuid::parse_str(TENANT_ORG)?),
                Some(&serde_json::json!({ "environment": format!("sha256:{}", seed.repeat(64)) })),
            )
            .await?;
        }
        let release_id = insert_release_with_latest_tag(
            &db.pool,
            "tenant-twin",
            content_hash,
            Some(Uuid::parse_str(TENANT_ORG)?),
        )
        .await?;
        pplx_space_template_test_fixtures::aged::release_registered_an_hour_ago(
            &db.pool, release_id,
        )
        .await?;

        let resolved = pplx_space_template_release_store::lookup::resolve_by_digest(
            &db.pool,
            &TemplateName::parse("tenant-twin")?,
            content_hash.parse()?,
            RuntimeKind::Firecracker,
            org(TENANT_ORG),
        )
        .await?;
        assert_eq!(resolved, Some((release_id, content_hash.to_string())));
        Ok(())
    }

    /// A create finds the build its tag or digest names, then runs the
    /// release `resolved_release_sql` picks. With no default the twin's
    /// environment has no policy state, and with E0 the default the original
    /// is default-bound, so both stay on the original; with E1 the default
    /// it's the twin.
    #[tokio::test(flavor = "current_thread")]
    async fn a_create_resolves_the_twin_bound_to_the_default() -> TestResult {
        use pplx_space_runtime_environment_policy_store::{
            PolicyChange, PolicyChangeReason, set_default,
        };

        let db = pg_test_db().await?;
        let content_hash =
            "sha256:7171717171717171717171717171717171717171717171717171717171717171";
        let e0 = "sha256:".to_owned() + &"0".repeat(64);
        let e1 = "sha256:".to_owned() + &"1".repeat(64);
        insert_org_specific_template(&db.pool, "tenant-twin", Uuid::parse_str(TENANT_ORG)?).await?;
        let original = insert_release_with_latest_tag(
            &db.pool,
            "tenant-twin",
            content_hash,
            Some(Uuid::parse_str(TENANT_ORG)?),
        )
        .await?;
        let mut conn = db.pool.acquire().await?;
        if !registration::fill_execution_metadata(
            &mut *conn,
            original,
            &serde_json::json!({ "environment": e0 }),
        )
        .await?
        {
            return Err("the original has no execution metadata yet".into());
        }
        drop(conn);
        // Twins exist only once the `(template_name, hash)` unique index is
        // dropped; the test drops it to stand in for the contract migration.
        sqlx::query("DROP INDEX IF EXISTS idx_template_releases_template_name_hash_unique")
            .execute(&db.pool)
            .await?;
        let twin = insert_release(
            &db.pool,
            "tenant-twin",
            content_hash,
            Some(Uuid::parse_str(TENANT_ORG)?),
            Some(&serde_json::json!({ "environment": e1 })),
        )
        .await?;
        let by_tag = "tenant-twin:latest".parse::<TemplateReference>()?;
        let by_digest = format!("tenant-twin@{content_hash}").parse::<TemplateReference>()?;
        let resolve = |template: TemplateReference| {
            let pool = db.pool.clone();
            async move {
                resolve_template_release(
                    &Db::from(pool.clone()),
                    &template,
                    RuntimeKind::Firecracker,
                    org(TENANT_ORG),
                    ReleaseMissReport::Classified,
                )
                .await
            }
        };
        let set = |environment: &str| {
            let pool = db.pool.clone();
            let environment = environment.parse().expect("environment reference");
            async move {
                let mut tx = pool.begin().await?;
                set_default(
                    &mut *tx,
                    environment,
                    &PolicyChange {
                        actor: None,
                        reason: PolicyChangeReason::new("test").expect("reason"),
                    },
                )
                .await?;
                tx.commit().await?;
                TestResult::Ok(())
            }
        };

        for template in [by_tag.clone(), by_digest.clone()] {
            assert_eq!(
                resolve(template).await?,
                (original, content_hash.to_string())
            );
        }
        set(&e0).await?;
        for template in [by_tag.clone(), by_digest.clone()] {
            assert_eq!(
                resolve(template).await?,
                (original, content_hash.to_string())
            );
        }
        set(&e1).await?;
        for template in [by_tag.clone(), by_digest.clone()] {
            assert_eq!(
                resolve(template).await?,
                (twin, content_hash.to_string()),
                "the twin bound to the default answers, with its original's hash"
            );
        }
        // Where creates don't boot the twin they resolve to, they run the
        // named release, whose build the worker boots.
        for (template, boots, expected) in [
            (by_tag.clone(), true, twin),
            (by_digest.clone(), true, twin),
            (by_tag, false, original),
            (by_digest, false, original),
        ] {
            assert_eq!(
                resolve_create_release(
                    &Db::from(db.pool.clone()),
                    &template,
                    RuntimeKind::Firecracker,
                    org(TENANT_ORG),
                    ReleaseMissReport::Classified,
                    boots,
                )
                .await?,
                (expected, content_hash.to_string())
            );
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn org_specific_template_without_owner_is_rejected_by_check() -> TestResult {
        let db = pg_test_db().await?;

        let error = sqlx::query(
            "INSERT INTO templates (id, name, description, org_id, visibility, network_policy_generation)
             VALUES ($1, 'unowned-secret', NULL, NULL, 'org_specific', 1)",
        )
        .bind(TemplateId::new().as_uuid())
        .execute(&db.pool)
        .await
        .unwrap_err();

        assert!(
            error.to_string().contains("org_specific_requires_owner"),
            "unexpected error: {error}",
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn digest_prefix_shared_by_two_releases_is_rejected() -> TestResult {
        let db = pg_test_db().await?;
        insert_template(
            &db.pool,
            "custom-template",
            None,
            TemplateVisibility::Generic,
        )
        .await?;
        let shared = "0123456789ab";
        let first = format!("sha256:{shared}{}", "1".repeat(52));
        let first_id = insert_release(&db.pool, "custom-template", &first, None, None).await?;
        insert_release(
            &db.pool,
            "custom-template",
            &format!("sha256:{shared}{}", "2".repeat(52)),
            None,
            None,
        )
        .await?;
        let caller_org = OrgId::new();
        let ambiguous = format!("custom-template@sha256:{shared}").parse()?;
        let error = resolve_template_release(
            &Db::from(db.pool.clone()),
            &ambiguous,
            RuntimeKind::Firecracker,
            caller_org,
            ReleaseMissReport::Classified,
        )
        .await
        .unwrap_err();
        assert_eq!(error.status(), axum::http::StatusCode::BAD_REQUEST);
        assert!(
            error.to_string().contains("more than one release"),
            "{error}"
        );

        let longer = format!("custom-template@sha256:{shared}1").parse()?;
        let resolved = resolve_template_release(
            &Db::from(db.pool.clone()),
            &longer,
            RuntimeKind::Firecracker,
            caller_org,
            ReleaseMissReport::Classified,
        )
        .await?;
        assert_eq!(resolved, (first_id, first));
        Ok(())
    }

    /// Characterization of sandbox-create release resolution (exact tag, full
    /// digest or unique digest prefix, stored as given or with `sha256:`
    /// stripped)
    /// over the shared resolver world. A bare-hex request cannot reach this
    /// resolver: `TemplateReference` rejects `name@<hex>` without an algorithm.
    #[tokio::test(flavor = "current_thread")]
    async fn sandbox_create_release_resolution_characterization() -> TestResult {
        use crate::controllers::test_fixtures::{
            RESOLVER_OTHER_ORG as OTHER, RESOLVER_OWNER_ORG as OWNER, hex, seed_resolver_world,
        };
        let db = pg_test_db().await?;
        let w = seed_resolver_world(&db.pool).await?;
        let (fc, ch) = (RuntimeKind::Firecracker, RuntimeKind::CloudHypervisor);
        let sha = |c| format!("sha256:{}", hex(c));
        let blake = |c| format!("blake3:{}", hex(c));
        let sha_prefix = |c: char| format!("sha256:{}", c.to_string().repeat(12));
        let blake_prefix = |c: char| format!("blake3:{}", c.to_string().repeat(12));
        let hit = |id, hash: String| Some((id, hash));

        let cases = [
            // The digest path answers the requested canonical form, not the stored one.
            (
                format!("resolver-fixture@{}", sha('a')),
                fc,
                OTHER,
                hit(w.bare, sha('a')),
            ),
            (
                format!("resolver-fixture@{}", sha('b')),
                fc,
                OTHER,
                hit(w.prefixed, sha('b')),
            ),
            (
                format!("resolver-fixture@{}", blake('c')),
                fc,
                OTHER,
                hit(w.blake3, blake('c')),
            ),
            (format!("resolver-fixture@{}", blake('a')), fc, OTHER, None),
            (format!("resolver-fixture@{}", sha('c')), fc, OTHER, None),
            // A digest prefix resolves to the one release it starts, answered
            // in canonical form like a full digest. A legacy bare row is a
            // SHA-256 digest, and one stored in both forms is one release.
            (
                format!("resolver-fixture@{}", sha_prefix('a')),
                fc,
                OTHER,
                hit(w.bare, sha('a')),
            ),
            (
                format!("resolver-fixture@{}", sha_prefix('b')),
                fc,
                OTHER,
                hit(w.prefixed, sha('b')),
            ),
            (
                format!("resolver-fixture@{}", blake_prefix('c')),
                fc,
                OTHER,
                hit(w.blake3, blake('c')),
            ),
            (
                format!("resolver-fixture@{}", sha_prefix('9')),
                fc,
                OTHER,
                hit(w.dual_prefixed, sha('9')),
            ),
            (
                format!("resolver-fixture@{}", blake_prefix('a')),
                fc,
                OTHER,
                None,
            ),
            (
                format!("resolver-fixture@{}", sha_prefix('c')),
                fc,
                OTHER,
                None,
            ),
            (
                format!("resolver-fixture@{}", sha_prefix('b')),
                ch,
                OTHER,
                None,
            ),
            // Both forms stored, neither with a storage location: the digest's
            // original is the older row whichever form the request names,
            // answered in the requested canonical form.
            (
                format!("resolver-fixture@{}", sha('9')),
                fc,
                OTHER,
                hit(w.dual_prefixed, sha('9')),
            ),
            (
                format!("resolver-fixture@{}", sha('8')),
                fc,
                OTHER,
                hit(w.early_bare, sha('8')),
            ),
            // `latest` moved from `newest_created` to `latest_holder`.
            (
                "resolver-fixture:latest".into(),
                fc,
                OTHER,
                hit(w.latest_holder, sha('d')),
            ),
            (
                "resolver-fixture".into(),
                fc,
                OTHER,
                hit(w.latest_holder, sha('d')),
            ),
            // The tag path answers the stored (here bare) form.
            (
                "resolver-fixture:legacy".into(),
                fc,
                OTHER,
                hit(w.bare, hex('a')),
            ),
            // An unknown tag is not found, as it is for a build base.
            ("resolver-fixture:missing".into(), fc, OTHER, None),
            ("resolver-fixture:latest".into(), ch, OTHER, None),
            ("resolver-fixture:missing".into(), ch, OTHER, None),
            (format!("resolver-fixture@{}", sha('b')), ch, OTHER, None),
            // No `latest`: not found. The pool config upsert picks the newest by
            // created_at.
            ("resolver-fixture-untagged:latest".into(), fc, OTHER, None),
            ("resolver-fixture-untagged:missing".into(), fc, OTHER, None),
            // A template being deleted resolves nothing; the pool config upsert,
            // which never reads `templates`, still answers its `latest`.
            ("resolver-fixture-deleting:latest".into(), fc, OTHER, None),
            (
                format!("resolver-fixture-deleting@{}", sha('7')),
                fc,
                OTHER,
                None,
            ),
            (
                "resolver-fixture-private:latest".into(),
                fc,
                OWNER,
                hit(w.private, sha('f')),
            ),
            ("resolver-fixture-private:latest".into(), fc, OTHER, None),
            (
                format!("resolver-fixture-private@{}", sha('f')),
                fc,
                OTHER,
                None,
            ),
            (
                format!("resolver-fixture-private@{}", sha_prefix('f')),
                fc,
                OWNER,
                hit(w.private, sha('f')),
            ),
            (
                format!("resolver-fixture-private@{}", sha_prefix('f')),
                fc,
                OTHER,
                None,
            ),
            (
                format!("resolver-fixture-deleting@{}", sha_prefix('7')),
                fc,
                OTHER,
                None,
            ),
        ];
        for (reference, runtime, caller, expected) in cases {
            let resolved = resolve_template_release(
                &Db::from(db.pool.clone()),
                &reference.parse()?,
                runtime,
                OrgId::from_uuid(caller),
                ReleaseMissReport::Classified,
            )
            .await;
            let actual = match resolved {
                Ok(release) => Some(release),
                Err(error) if error.status() == axum::http::StatusCode::NOT_FOUND => None,
                Err(error) => return Err(error.into()),
            };
            assert_eq!(
                actual, expected,
                "{reference} runtime={runtime:?} caller={caller}"
            );
        }
        Ok(())
    }

    /// Characterization of build-base resolution (`resolve_base`): tag or full
    /// digest, Firecracker only, no `latest` fallback, answer parsed into a
    /// canonical `ContentHash`. Its runtime is fixed, so no runtime cases.
    #[tokio::test(flavor = "current_thread")]
    async fn build_base_release_resolution_characterization() -> TestResult {
        use crate::controllers::test_fixtures::{
            RESOLVER_OTHER_ORG as OTHER, RESOLVER_OWNER_ORG as OWNER, hex, seed_resolver_world,
        };
        use crate::template_releases_store::{ResolveBaseError, resolve_base};
        let db = pg_test_db().await?;
        seed_resolver_world(&db.pool).await?;
        let sha = |c| format!("sha256:{}", hex(c));
        let blake = |c| format!("blake3:{}", hex(c));

        let cases: [(String, Uuid, Result<String, &str>); 14] = [
            (
                format!("resolver-fixture@{}", sha('a')),
                OTHER,
                Ok(sha('a')),
            ),
            (
                format!("resolver-fixture@{}", sha('b')),
                OTHER,
                Ok(sha('b')),
            ),
            (
                format!("resolver-fixture@{}", blake('c')),
                OTHER,
                Ok(blake('c')),
            ),
            (
                format!("resolver-fixture@{}", blake('a')),
                OTHER,
                Err("not_found"),
            ),
            (
                format!("resolver-fixture@{}", sha('c')),
                OTHER,
                Err("not_found"),
            ),
            ("resolver-fixture:latest".into(), OTHER, Ok(sha('d'))),
            // The stored bare form comes back canonicalized.
            ("resolver-fixture:legacy".into(), OTHER, Ok(sha('a'))),
            // No fallback; sandbox create answers `latest` here.
            ("resolver-fixture:missing".into(), OTHER, Err("not_found")),
            (
                "resolver-fixture@sha256:aaaaaaaaaaaa".into(),
                OTHER,
                Err("digest_prefix"),
            ),
            ("resolver-fixture-untagged".into(), OTHER, Err("not_found")),
            (
                "resolver-fixture-private:latest".into(),
                OWNER,
                Ok(sha('f')),
            ),
            (
                "resolver-fixture-private:latest".into(),
                OTHER,
                Err("not_found"),
            ),
            (
                format!("resolver-fixture-private@{}", sha('f')),
                OTHER,
                Err("not_found"),
            ),
            (
                "resolver-fixture-deleting:latest".into(),
                OTHER,
                Err("not_found"),
            ),
        ];
        for (reference, caller, expected) in cases {
            let actual =
                match resolve_base(&db.pool, &reference.parse()?, OrgId::from_uuid(caller)).await {
                    Ok(hash) => Ok(hash.to_string()),
                    Err(ResolveBaseError::NotFound) => Err("not_found"),
                    Err(ResolveBaseError::DigestPrefix) => Err("digest_prefix"),
                    Err(error) => return Err(error.into()),
                };
            assert_eq!(actual, expected, "{reference} caller={caller}");
        }
        Ok(())
    }
}

mod response_tests {

    use super::*;
    use pplx_space_accounts::{NodeId, SandboxOwnerSource};
    use pplx_space_accounts::{OrgId, UserId};
    use pplx_space_api_route::{
        ed25519::SPACE_API_ROUTE_ED25519_ISSUER_ENV,
        ed25519::SPACE_API_ROUTE_ED25519_SIGNING_KEY_ID_ENV,
        ed25519::SPACE_API_ROUTE_ED25519_SIGNING_KEY_PATH_ENV,
        ed25519::SpaceApiRouteEd25519Authority,
        ed25519::decode_unverified_space_api_route_ed25519_claims,
    };
    use pplx_space_node_model::NodeManagedBy;
    use pplx_space_sandbox_model::SandboxId;

    #[test]
    fn legacy_worker_proves_pinned_rollback_or_same_generation_resume() {
        use crate::controllers::sandbox::upload_priority::{Resident, resident};
        use pplx_space_sbx_mgr_client::proto::{
            ArtifactKind, ArtifactOrigin, SandboxInfo, SandboxLifecycleState,
        };
        use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
        let mut sandbox = sandbox_with_network_policy(None, 1, None, None);
        sandbox.active_node_id = Some(pplx_space_accounts::NodeId::new());
        sandbox.active_execution_generation = Some(7);
        let artifact = LocalArtifactId::new();
        let upload = pplx_space_snapshot_store::upload::SuspendUpload {
            id: SnapshotId::new(),
            local_artifact_id: Some(artifact),
            source_node_id: sandbox.active_node_id,
        };
        let mut info = SandboxInfo {
            sandbox_id: sandbox.id.to_string(),
            runtime_alive: true,
            execution_generation: Some(7),
            lifecycle: Some(SandboxLifecycleState::Paused as i32),
            current_local_artifact_id: Some(artifact.to_string()),
            current_local_artifact_kind: Some(ArtifactKind::Full as i32),
            current_local_artifact_origin: Some(ArtifactOrigin::Suspend as i32),
            ..Default::default()
        };
        assert_eq!(resident(&info, &sandbox, upload), Some(Resident::Confirmed));
        info.current_local_artifact_id = None;
        assert_eq!(resident(&info, &sandbox, upload), None);
        info.lifecycle = Some(SandboxLifecycleState::Started as i32);
        assert_eq!(resident(&info, &sandbox, upload), Some(Resident::Confirmed));
        info.execution_generation = Some(6);
        assert_eq!(resident(&info, &sandbox, upload), None);
        info.execution_generation = Some(7);
        info.runtime_alive = false;
        assert_eq!(resident(&info, &sandbox, upload), None);
    }

    #[test]
    fn mismatched_suspend_pin_requires_a_live_identified_started_carrier() {
        use crate::controllers::sandbox::upload_priority::{Resident, resident};
        use pplx_space_sbx_mgr_client::proto::{
            ArtifactKind, ArtifactOrigin, SandboxInfo, SandboxLifecycleState,
        };
        use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
        let mut sandbox = sandbox_with_network_policy(None, 1, None, None);
        sandbox.lifecycle = "started".into();
        sandbox.active_node_id = Some(NodeId::new());
        sandbox.active_execution_generation = Some(7);
        sandbox.active_pod_uid = Some(PodUid::parse("pod-7").unwrap());
        let upload = pplx_space_snapshot_store::upload::SuspendUpload {
            id: SnapshotId::new(),
            local_artifact_id: Some(LocalArtifactId::new()),
            source_node_id: sandbox.active_node_id,
        };
        let pin = LocalArtifactId::new();
        let info = SandboxInfo {
            sandbox_id: sandbox.id.to_string(),
            runtime_alive: true,
            execution_generation: Some(7),
            pod_uid: Some("pod-7".into()),
            lifecycle: Some(SandboxLifecycleState::Paused as i32),
            current_local_artifact_id: Some(pin.to_string()),
            current_local_artifact_kind: Some(ArtifactKind::Full as i32),
            current_local_artifact_origin: Some(ArtifactOrigin::Suspend as i32),
            ..Default::default()
        };
        assert_eq!(
            resident(&info, &sandbox, upload),
            Some(Resident::CheckPin(pin, 7))
        );
        for refused in [
            SandboxInfo {
                runtime_alive: false,
                ..info.clone()
            },
            SandboxInfo {
                state_degraded: true,
                ..info.clone()
            },
            SandboxInfo {
                cleanup: Some(Default::default()),
                ..info.clone()
            },
            SandboxInfo {
                execution_generation: Some(8),
                ..info.clone()
            },
            SandboxInfo {
                pod_uid: Some("replacement".into()),
                ..info.clone()
            },
            SandboxInfo {
                current_local_artifact_id: None,
                ..info.clone()
            },
            SandboxInfo {
                current_local_artifact_kind: Some(ArtifactKind::Disk as i32),
                ..info.clone()
            },
            SandboxInfo {
                current_local_artifact_origin: Some(ArtifactOrigin::Stop as i32),
                ..info.clone()
            },
        ] {
            assert_eq!(resident(&refused, &sandbox, upload), None);
        }
        sandbox.lifecycle = "suspending".into();
        assert_eq!(resident(&info, &sandbox, upload), None);
        sandbox.lifecycle = "started".into();
        sandbox.active_pod_uid = None;
        assert_eq!(resident(&info, &sandbox, upload), None);
    }

    fn sandbox_with_network_policy(
        override_policy: Option<NetworkPolicyV1>,
        override_generation: i64,
        template_policy: Option<NetworkPolicyV1>,
        template_generation: Option<i64>,
    ) -> Sandbox {
        Sandbox {
            tenant_id: None,
            id: SandboxId::from_uuid(Uuid::nil()),
            name: None,
            user_id: UserId::from_uuid(Uuid::nil()),
            user_email: None,
            org_id: OrgId::from_uuid(Uuid::nil()),
            owner_source: SandboxOwnerSource::Local,
            upstream_issuer: None,
            upstream_org_id: None,
            upstream_subject_id: None,
            managed_by: "direct".to_string(),
            lifecycle: "running".to_string(),
            placement: "on_node".to_string(),
            active_node_id: Some(NodeId::from_uuid(Uuid::nil())),
            active_node_name: None,
            active_node_role: None,
            active_node_address: None,
            active_node_managed_by: None,
            active_execution_generation: None,
            active_pod_uid: None,
            active_activation_attempt_id: None,
            ecw_credential_epoch: pplx_space_sandbox_model::EcwCredentialEpoch::new(1)
                .expect("credential epoch is valid"),
            target_node_id: None,
            placement_changed_at: None,
            template_id: Some("base".to_string()),
            content_hash: None,
            release_tags: Vec::new(),
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_max_operations_per_sec: 1_000,
            disk_io_max_bandwidth_mib_per_sec: 100,
            env: Default::default(),
            metadata: Default::default(),
            auto_lifecycle: AutoLifecyclePolicy::disabled(),
            auto_lifecycle_state: AutoLifecycleRuntimeState::default(),
            network_policy: override_policy,
            network_policy_generation: override_generation,
            template_network_policy: template_policy,
            template_network_policy_generation: template_generation,
            next_auto_event_at: None,
            snapshots_enabled_desired: false,
            volume_encryption: false,
            command_ready_pending: false,
            last_used_at: None,
            last_access_at: None,
            last_command_at: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
            updated_at: time::OffsetDateTime::UNIX_EPOCH,
            activating_client_id: None,
        }
    }

    #[test]
    fn tracked_response_serves_owner_from_cluster_not_node_echo() {
        let sandbox = sandbox_with_network_policy(None, 0, None, None);
        let mut observed = observed_network_policy("cluster", 1);
        // A node echoing a divergent owner (the orphan-adoption artifact)
        // must not override the cluster's immutable birth fact.
        observed.sandbox_owner = Some("orphaned@local".to_string());

        let response = sandbox_to_cached_response(&sandbox, Some(&observed));

        assert_eq!(
            response.user.as_deref(),
            Some("user:00000000-0000-0000-0000-000000000000")
        );
    }

    fn observed_network_policy(source: &str, generation: i64) -> SandboxObservedState {
        SandboxObservedState {
            sandbox_id: SandboxId::from_uuid(Uuid::nil()),
            node_id: Some(NodeId::from_uuid(Uuid::nil())),
            template: None,
            status: None,
            version: ObservedSpacedVersion {
                spaced_version: None,
            },
            pid: None,
            namespace: None,
            uptime: None,
            sandbox_owner: None,
            image_hash: None,
            snapshots_enabled: false,
            disk_usage_bytes: None,
            pool_template: None,
            failure_reason: None,
            observed_created_at: None,
            observed_at: time::OffsetDateTime::UNIX_EPOCH,
            release_tags: Vec::new(),
            observed_network_policy: None,
            observed_network_policy_generation: Some(generation),
            observed_network_policy_source: Some(source.to_string()),
            observed_network_policy_authority: Some("cluster".to_string()),
            observed_network_policy_at: None,
            network_policy_conditions: Vec::new(),
        }
    }

    #[test]
    fn network_policy_status_compares_source_and_generation() {
        let sandbox = sandbox_with_network_policy(
            Some(NetworkPolicyV1::deny_all()),
            7,
            Some(NetworkPolicyV1::allow_all()),
            Some(7),
        );
        let observed = observed_network_policy("template", 7);

        let status = network_policy_status_for(Some(&sandbox), Some(&observed), None).unwrap();

        let stale = status
            .conditions
            .iter()
            .find(|condition| condition.condition_type == "Stale")
            .expect("source mismatch should be stale");
        assert_eq!(stale.status, "True");
        assert_eq!(
            stale.reason.as_deref(),
            Some("ObservedSourceOrGenerationDiffers")
        );
    }

    #[test]
    fn db_backed_response_is_sandbox_resource() {
        let sandbox = sandbox_with_network_policy(None, 1, None, None);

        let response = sandbox_to_response(&sandbox, None);

        assert_eq!(response.resource_type, SandboxResourceType::Sandbox);
    }

    #[test]
    fn db_backed_response_includes_content_hash() {
        let mut sandbox = sandbox_with_network_policy(None, 1, None, None);
        sandbox.content_hash = Some("sha256:db".to_string());

        let response = sandbox_to_response(&sandbox, None);

        assert_eq!(response.content_hash.as_deref(), Some("sha256:db"));
    }

    #[test]
    fn db_backed_response_includes_release_tags() {
        let mut sandbox = sandbox_with_network_policy(None, 1, None, None);
        sandbox.release_tags = vec!["latest".to_string(), "release-2026-05-28".to_string()];

        let response = sandbox_to_response(&sandbox, None);

        assert_eq!(response.release_tags, sandbox.release_tags);
    }

    #[test]
    fn observed_pool_response_is_pool_slot_resource() {
        let mut observed = observed_network_policy("template", 1);
        observed.pool_template = Some("seed".to_string());

        let response = observed_only_sandbox_response(&observed, None);

        assert_eq!(response.resource_type, SandboxResourceType::PoolSlot);
    }

    #[test]
    fn observed_only_response_uses_image_hash_as_content_hash() {
        let mut observed = observed_network_policy("template", 1);
        observed.image_hash = Some("sha256:observed".to_string());

        let response = observed_only_sandbox_response(&observed, None);

        assert_eq!(response.content_hash.as_deref(), Some("sha256:observed"));
    }

    #[test]
    fn observed_only_response_includes_release_tags() {
        let mut observed = observed_network_policy("template", 1);
        observed.release_tags = vec!["latest".to_string(), "stable".to_string()];

        let response = observed_only_sandbox_response(&observed, None);

        assert_eq!(response.release_tags, observed.release_tags);
    }

    #[test]
    fn observed_non_pool_response_is_observed_local_resource() {
        let mut observed = observed_network_policy("template", 1);
        observed.observed_created_at = Some("60".to_string());

        let response = observed_only_sandbox_response(&observed, None);

        assert_eq!(response.resource_type, SandboxResourceType::ObservedLocal);
        assert_eq!(
            response.created_at,
            time::OffsetDateTime::from_unix_timestamp(60).ok()
        );
    }

    #[test]
    fn space_api_bridge_route_token_uses_active_execution_identity() {
        {
            let mut env = pplx_space_test_env::TestEnv::default();
            env.set("SPACE_CLUSTER_ID", "unit-test");
            env.set(
                SPACE_API_ROUTE_ED25519_SIGNING_KEY_PATH_ENV,
                pplx_space_api_route::ed25519::test_signing_key_path()
                    .to_str()
                    .unwrap(),
            );
            env.set(
                SPACE_API_ROUTE_ED25519_SIGNING_KEY_ID_ENV,
                "unit-test-route-key",
            );
            env.set(SPACE_API_ROUTE_ED25519_ISSUER_ENV, "space-api");
            let authority =
                SpaceApiRouteEd25519Authority::load_required_from_environment(&env).unwrap();
            let active_node_id = NodeId::new();
            let mut sandbox = sandbox_with_network_policy(None, 1, None, None);
            sandbox.id = SandboxId::new();
            sandbox.org_id = OrgId::new();
            sandbox.active_node_id = Some(active_node_id);
            sandbox.active_node_managed_by = Some(NodeManagedBy::Kubernetes);
            sandbox.active_execution_generation = Some(42);
            sandbox.active_pod_uid = Some(PodUid::parse("pod-uid-42").unwrap());
            sandbox.active_activation_attempt_id = Some(SandboxActivationAttemptId::new());

            let token = crate::controllers::sandbox::spaced::space_api_bridge_route_token(
                Some(&authority),
                &sandbox,
            )
            .expect("token mint succeeds")
            .expect("route signing authority is configured");
            let claims = decode_unverified_space_api_route_ed25519_claims(&token)
                .expect("token claims decode");
            let identity = claims.route_identity;

            assert_eq!(identity.sandbox_id(), sandbox.id);
            assert_eq!(identity.current_node_id(), active_node_id);
            assert_eq!(identity.route_generation().get(), 42);
            assert_eq!(identity.execution_generation().get(), 42);
            assert_eq!(identity.pod_uid().map(PodUid::as_str), Some("pod-uid-42"));
            assert_eq!(
                Some(identity.activation_attempt_id()),
                sandbox.active_activation_attempt_id
            );
        };
    }
}

/// Opening a port that is not yet applied on a suspended sandbox's node
/// admits the access wake that reaching its runtime implies, once. Without a
/// node there is no runtime to reach, and nothing is admitted.
#[tokio::test(flavor = "current_thread")]
async fn opening_a_port_on_a_suspended_sandbox_admits_its_access_wake()
-> pplx_space_test_env::TestResult {
    use super::lifecycle::user_admission::{UserLifecycleRequest, recorded::admitted};
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let controller = SandboxController::new(crate::controllers::substrate::Substrate::from_direct(
        crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
    ));
    let node = NodeId::new();
    pplx_space_node_registration_store::direct::registry::register_node(
        &db.pool,
        node,
        &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
            address: Some("127.0.0.1"),
            role: pplx_space_node_model::NodeRole::Worker,
            managed_by: pplx_space_node_model::SubstrateKind::Space,
            state: Some("ready"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    for (active_node, expected) in [
        (
            Some(node),
            vec![UserLifecycleRequest::Action(
                super::lifecycle::SandboxAction::ImplicitWake(ExecutionActivityKind::Access),
            )],
        ),
        (None, vec![]),
    ] {
        let id = SandboxId::new();
        let create = pplx_space_sandbox_store::SandboxCreate {
            id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(
                pplx_space_db_test_fixtures::SEED_USER_ID,
            ),
            org_id: OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            managed_by: "space",
            template: "seed",
            content_hash: "hash-seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &pplx_space_sandbox_store::SandboxMetadata::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        };
        if let Some(node) = active_node {
            // A cold create placed on the node, which records only the active
            // node (`target_node_id` stays unset), then a Direct suspend's
            // stamp. The port open must read the active node: a check of the
            // target node would find none and refuse before admission.
            pplx_space_sandbox_store::insert_unplaced(&db.pool, &create, false, None, 0).await?;
            pplx_space_sandbox_store::create::record_created_placement(&db.pool, id, node).await?;
            if !pplx_space_sandbox_store::create::finalize_created(
                &db.pool,
                id,
                "started",
                "on_node",
                Some(node),
                true,
                None,
            )
            .await?
            {
                return Err("the placed create finalizes started".into());
            }
            if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
                &db.pool,
                id,
                pplx_space_sandbox_store::action_stamp::ActionStamp::Suspend,
            )
            .await?
            {
                return Err("the started row takes the suspend stamp".into());
            }
        } else {
            // Inserted `creating` and unplaced, as a create does, then
            // suspended by a Direct suspend's stamp.
            pplx_space_sandbox_store::insert_unplaced(&db.pool, &create, false, None, 0).await?;
            if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
                &db.pool,
                id,
                pplx_space_sandbox_store::action_stamp::ActionStamp::Suspend,
            )
            .await?
            {
                return Err("the creating row takes the suspend stamp".into());
            }
        }
        let sandbox = fetch_sandbox(&db.pool, id).await?.ok_or("seeded sandbox")?;

        let opened = controller
            .ensure_sandbox_port_exposure_applied(
                &Db::from(db.pool.clone()),
                &sandbox,
                3000,
                "native",
            )
            .await;

        assert!(
            opened.is_err(),
            "{active_node:?}: no runtime can be reached"
        );
        assert_eq!(admitted(id), expected, "{active_node:?}");
    }
    Ok(())
}
