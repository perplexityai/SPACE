use pplx_space_auto_lifecycle::{AutoLifecycleWakePolicy, AutoLifecycleWakeSource};
use pplx_space_content_digest::Digest;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{
    ArtifactComponentKind, ArtifactComponentMetadata, ExecutionMetadata,
};
use pplx_space_execution_spec::{ArtifactFormat, ArtifactVersion};
use pplx_space_template_manifest::TemplateManifest;
use rusqlite::params;

use pplx_space_template_mgr_store::node_dirty_refs::{
    enqueue_template_inventory, list_node_dirty_refs,
};

use super::*;

#[test]
fn local_policy_generations_advance_across_changes_and_template_recreation() {
    let conn = test_conn();
    let update = |policy: &NetworkPolicyV1| {
        update_template_settings_with_outbox(
            &conn,
            TemplateSettingsUpdate {
                template: "revision-test",
                default_auto_lifecycle: None,
                default_auto_lifecycle_authority: PolicyAuthority::Cluster,
                default_network_policy: Some(policy),
                default_network_policy_generation: 0,
                default_network_policy_authority: PolicyAuthority::Local,
                mark_dirty: false,
                network_policy_guarded: false,
            },
        )
        .unwrap();
        let settings = get_template_settings(&conn, "revision-test")
            .unwrap()
            .unwrap();
        let notifications = list_template_network_policy_notifications(&conn, 10).unwrap();
        assert_eq!(notifications.len(), 1);
        assert_eq!(
            notifications[0].generation,
            settings.default_network_policy_generation
        );
        settings.default_network_policy_generation
    };
    let first = update(&NetworkPolicyV1::allow_all());
    assert!(first > 0);
    assert_eq!(update(&NetworkPolicyV1::allow_all()), first);
    let second = update(&NetworkPolicyV1::deny_all());
    assert!(second > first);
    delete_template_local_state(&conn, "revision-test").unwrap();
    assert!(update(&NetworkPolicyV1::allow_all()) > second);
    let mut last = 0;
    for i in 0..64 {
        let name = format!("temporary-{i}");
        try_upsert_template_network_policy(
            &conn,
            &name,
            &NetworkPolicyV1::deny_all(),
            0,
            PolicyAuthority::Local,
        )
        .unwrap();
        last = get_template_settings(&conn, &name)
            .unwrap()
            .unwrap()
            .default_network_policy_generation;
        delete_template_local_state(&conn, &name).unwrap();
    }
    // The node-wide sequence is one row that outlives every deleted template:
    // the next local write takes the generation after the last one.
    assert_eq!(update(&NetworkPolicyV1::deny_all()), last + 1);
    assert_eq!(list_template_settings(&conn).unwrap().len(), 1);
}

/// A notification is acknowledged by the bytes it was stored with. Top-level
/// policy fields are additive, so this binary drops one a newer release wrote
/// when it decodes the policy, and an image-only rollback can leave that
/// release's settings and notification behind: acknowledging by a
/// re-serialized policy would never match, and the notification would be
/// resent on every pass.
#[test]
fn a_notification_is_acknowledged_by_its_persisted_policy_bytes() {
    let conn = test_conn();
    upsert_template_settings(&conn, "base", &AutoLifecyclePolicy::disabled()).unwrap();
    let mut newer = serde_json::to_value(NetworkPolicyV1::deny_all()).unwrap();
    newer
        .as_object_mut()
        .unwrap()
        .insert("added_later".to_string(), serde_json::Value::Bool(true));
    // A cluster-authority policy a newer release wrote, left by a rollback.
    assert_eq!(
        conn.raw()
            .execute(
                "UPDATE template_settings SET default_network_policy_json = ?1,
                 default_network_policy_generation = 1 WHERE template = 'base'",
                [newer.to_string()],
            )
            .unwrap(),
        1
    );
    assert_eq!(
        pplx_space_template_mgr_store::network_policy_notifications::enqueue(&conn, "base", &now())
            .unwrap(),
        1
    );
    let sent = list_template_network_policy_notifications(&conn, 10).unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].policy, NetworkPolicyV1::deny_all());
    assert_eq!(
        delete_template_network_policy_notifications(&conn, &sent).unwrap(),
        1
    );
}

#[test]
fn local_generation_triggers_cover_old_writers_without_recursion_or_cluster_rewrites() {
    for recursive in [false, true] {
        let conn = test_conn();
        conn.raw()
            .pragma_update(None, "recursive_triggers", recursive)
            .unwrap();
        let generation = || {
            get_template_settings(&conn, "base")
                .unwrap()
                .unwrap()
                .default_network_policy_generation
        };
        try_upsert_template_network_policy(
            &conn,
            "base",
            &NetworkPolicyV1::allow_all(),
            0,
            PolicyAuthority::Local,
        )
        .unwrap();
        let first = generation();
        assert!(first > 0);
        let enqueue_old_writer = || {
            conn.raw()
                .execute(
                    "INSERT INTO template_network_policy_notifications
                     (template, policy_json, generation, authority, requested_at, updated_at)
                 SELECT template, default_network_policy_json, 0, 'local', '0', '0'
                 FROM template_settings WHERE template = 'base'
                 ON CONFLICT(template) DO UPDATE SET policy_json = excluded.policy_json,
                     generation = excluded.generation, authority = excluded.authority",
                    [],
                )
                .unwrap();
            let notification = list_template_network_policy_notifications(&conn, 10)
                .unwrap()
                .remove(0);
            assert_eq!(notification.generation, generation());
            notification
        };
        let previous = enqueue_old_writer();
        try_upsert_template_network_policy(
            &conn,
            "base",
            &NetworkPolicyV1::deny_all(),
            0,
            PolicyAuthority::Local,
        )
        .unwrap();
        assert_eq!(generation(), first + 1);
        let current = enqueue_old_writer();
        assert_ne!(current.policy, previous.policy);
        conn.raw()
            .execute(
                "UPDATE template_network_policy_notifications SET policy_json = ?1, generation = 0",
                [serde_json::to_string(&previous.policy).unwrap()],
            )
            .unwrap();
        let repaired = list_template_network_policy_notifications(&conn, 10).unwrap();
        assert_eq!(repaired[0].policy, current.policy);
        assert_eq!(repaired[0].generation, current.generation);
        assert_eq!(
            delete_template_network_policy_notifications(&conn, &[previous]).unwrap(),
            0
        );
        upsert_template_settings(&conn, "base", &AutoLifecyclePolicy::disabled()).unwrap();
        assert_eq!(generation(), first + 1);
        delete_template_local_state(&conn, "base").unwrap();
        for requested in [50, 51] {
            try_upsert_template_network_policy(
                &conn,
                "base",
                &NetworkPolicyV1::allow_all(),
                requested,
                PolicyAuthority::Cluster,
            )
            .unwrap();
            assert_eq!(generation(), requested);
        }
        try_upsert_template_network_policy(
            &conn,
            "base",
            &NetworkPolicyV1::deny_all(),
            0,
            PolicyAuthority::Local,
        )
        .unwrap();
        assert_eq!(generation(), first + 2);
    }
}

fn upsert_test_build_with_execution(conn: &Connection, name: &str, content_hash: &str) {
    upsert_test_build_with_execution_in(
        conn,
        name,
        content_hash,
        crate::db::TemplateCachePartition::Legacy,
    );
}

/// A build with one kernel component in `partition`, bound to the partition's
/// environment when it has one.
fn upsert_test_build_with_execution_in(
    conn: &Connection,
    name: &str,
    content_hash: &str,
    partition: crate::db::TemplateCachePartition,
) {
    let mut execution = ExecutionMetadata::initial_firecracker(
        Arch::Aarch64,
        vec![ArtifactComponentMetadata {
            kind: ArtifactComponentKind::Kernel,
            role: None,
            version: Some(ArtifactVersion::parse("6.10.14").unwrap()),
            digest: Some(
                format!("sha256:{}", "a".repeat(64))
                    .parse::<Digest>()
                    .unwrap(),
            ),
            format: Some(ArtifactFormat::parse("vmlinux").unwrap()),
        }],
    );
    if let crate::db::TemplateCachePartition::Environment(environment) = partition {
        execution = execution.with_environment(environment);
    }
    let mut manifest = TemplateManifest {
        runtime: "fc".to_string(),
        arch: "aarch64".to_string(),
        ..Default::default()
    };
    manifest.set_execution_metadata(execution);
    let manifest_json = serde_json::to_string(&manifest).unwrap();
    upsert_build(
        conn,
        &BuildUpsert {
            name,
            content_hash,
            cache_partition: partition,
            build_date: "2026-06-12T00:00:00Z",
            manifest_json: &manifest_json,
            runtime: "fc",
            arch: "aarch64",
            artifact_size_bytes: 1,
            state: "ready",
        },
    )
    .unwrap();
}

#[test]
fn upsert_build_projects_execution_metadata_and_unspecified_role() {
    for bound in [false, true] {
        let conn = test_conn();
        let execution = ExecutionMetadata::initial_firecracker(
            Arch::Aarch64,
            vec![ArtifactComponentMetadata {
                kind: ArtifactComponentKind::Kernel,
                role: None,
                version: Some(ArtifactVersion::parse("6.10.14").unwrap()),
                digest: Some(
                    format!("sha256:{}", "a".repeat(64))
                        .parse::<Digest>()
                        .unwrap(),
                ),
                format: Some(ArtifactFormat::parse("vmlinux").unwrap()),
            }],
        );
        let execution = if bound {
            execution.with_environment(pplx_space_execution_spec::EnvironmentReference::new(
                Digest::sha256([1; 32]),
            ))
        } else {
            execution
        };
        let mut manifest = TemplateManifest {
            runtime: "fc".to_string(),
            arch: "aarch64".to_string(),
            ..Default::default()
        };
        manifest.set_execution_metadata(execution.clone());
        let manifest_json = serde_json::to_string(&manifest).unwrap();
        let cache_partition = pplx_space_execution_catalog::catalog::template_cache_partition(
            execution.environment(),
        );

        upsert_build(
            &conn,
            &BuildUpsert {
                name: "seed",
                content_hash: "sha256:build",
                cache_partition,
                build_date: "2026-06-12T00:00:00Z",
                manifest_json: &manifest_json,
                runtime: "fc",
                arch: "aarch64",
                artifact_size_bytes: 1,
                state: "ready",
            },
        )
        .unwrap();

        let projected: (String, String, String, String) = conn
            .raw()
            .query_row(
                "SELECT runtime_version, guest_os, state_format_name, state_format_version
             FROM template_builds WHERE name = 'seed' AND content_hash = 'sha256:build'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            projected,
            (
                "1.15.1".into(),
                "linux".into(),
                "firecracker-snapshot".into(),
                "9.0.0".into()
            )
        );
        let role_key: String = conn
            .raw()
            .query_row(
                "SELECT role_key FROM template_build_components
             WHERE name = 'seed' AND content_hash = 'sha256:build' AND kind = 'kernel'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(role_key, "");
        let stored_json = get_build(&conn, "seed", "sha256:build", cache_partition)
            .unwrap()
            .unwrap()
            .execution_metadata_json
            .unwrap();
        assert_eq!(
            serde_json::from_str::<ExecutionMetadata>(&stored_json).unwrap(),
            execution
        );
    }
}

/// Auto-lifecycle settings this binary can't decode fail the read and stay as
/// stored. A newer release can write a policy with an action or condition this
/// binary's closed enums lack, and an image-only rollback leaves it behind;
/// startup's `ensure_template_settings_for_builds` must not overwrite it.
#[test]
fn ensure_template_settings_preserves_unreadable_settings_rows() {
    let conn = test_conn();
    conn.raw()
        .execute(
            "INSERT INTO template_settings
         (template, default_auto_lifecycle_json, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?3)",
            params!["base", "not valid json", "now"],
        )
        .unwrap();

    let error = ensure_template_settings(&conn, "base").unwrap_err();
    assert!(matches!(
        error.raw(),
        rusqlite::Error::FromSqlConversionFailure(..)
    ));

    let stored_json: String = conn
        .raw()
        .query_row(
            "SELECT default_auto_lifecycle_json FROM template_settings WHERE template = ?1",
            params!["base"],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored_json, "not valid json");
}

#[test]
fn delete_build_removes_execution_component_rows() {
    let conn = test_conn();
    conn.raw()
        .pragma_update(None, "foreign_keys", false)
        .unwrap();
    upsert_test_build_with_execution(&conn, "base", "sha256:build");

    delete_build(
        &conn,
        "base",
        "sha256:build",
        crate::db::TemplateCachePartition::Legacy,
    )
    .unwrap();

    let component_count = component_count_for_test(
        &conn,
        "base",
        "sha256:build",
        crate::db::TemplateCachePartition::Legacy,
    );
    assert_eq!(component_count, 0);
}

#[test]
fn delete_template_local_state_removes_execution_component_rows() {
    let conn = test_conn();
    conn.raw()
        .pragma_update(None, "foreign_keys", false)
        .unwrap();
    upsert_test_build_with_execution(&conn, "base", "sha256:build-a");
    upsert_test_build_with_execution(&conn, "base", "sha256:build-b");

    delete_template_local_state(&conn, "base").unwrap();

    let component_count: usize = ["sha256:build-a", "sha256:build-b"]
        .into_iter()
        .map(|hash| {
            component_count_for_test(
                &conn,
                "base",
                hash,
                crate::db::TemplateCachePartition::Legacy,
            )
        })
        .sum();
    assert_eq!(component_count, 0);
}

#[test]
fn delete_template_local_state_removes_persisted_policy() {
    let conn = test_conn();
    upsert_template_settings(&conn, "base", &AutoLifecyclePolicy::disabled()).unwrap();

    assert!(get_template_settings(&conn, "base").unwrap().is_some());

    delete_template_local_state(&conn, "base").unwrap();

    assert!(get_template_settings(&conn, "base").unwrap().is_none());
}

#[test]
fn template_network_policy_defaults_to_deny_all() {
    let conn = test_conn();

    let policy = ensure_template_network_policy(&conn, "base").unwrap();

    assert_eq!(policy, NetworkPolicyV1::deny_all());
}

#[test]
fn template_network_policy_persists_by_template_name() {
    let conn = test_conn();
    try_upsert_template_network_policy(
        &conn,
        "base",
        &NetworkPolicyV1::deny_all(),
        7,
        PolicyAuthority::Cluster,
    )
    .unwrap();

    let policy = ensure_template_network_policy(&conn, "base").unwrap();

    assert_eq!(policy, NetworkPolicyV1::deny_all());
}

#[test]
fn template_network_policy_generations_are_monotonic() {
    let conn = test_conn();

    assert!(
        try_upsert_template_network_policy(
            &conn,
            "base",
            &NetworkPolicyV1::deny_all(),
            7,
            PolicyAuthority::Cluster
        )
        .unwrap()
    );
    assert!(
        !try_upsert_template_network_policy(
            &conn,
            "base",
            &NetworkPolicyV1::deny_all(),
            7,
            PolicyAuthority::Cluster
        )
        .unwrap()
    );
    assert!(matches!(
        try_upsert_template_network_policy(
            &conn,
            "base",
            &NetworkPolicyV1::allow_all(),
            7,
            PolicyAuthority::Cluster
        ),
        Err(TemplateNetworkPolicyUpsertError::GenerationConflict)
    ));
    assert!(
        !try_upsert_template_network_policy(
            &conn,
            "base",
            &NetworkPolicyV1::allow_all(),
            6,
            PolicyAuthority::Cluster
        )
        .unwrap()
    );
    assert!(
        try_upsert_template_network_policy(
            &conn,
            "base",
            &NetworkPolicyV1::allow_all(),
            8,
            PolicyAuthority::Cluster
        )
        .unwrap()
    );

    let settings = get_template_settings(&conn, "base").unwrap().unwrap();
    assert_eq!(
        settings.default_network_policy,
        NetworkPolicyV1::allow_all()
    );
    assert_eq!(settings.default_network_policy_generation, 8);
}

#[test]
fn idempotent_template_network_policy_update_does_not_enqueue_repair() {
    let conn = test_conn();

    let first = update_template_settings_with_outbox(
        &conn,
        TemplateSettingsUpdate {
            template: "base",
            default_auto_lifecycle: None,
            default_auto_lifecycle_authority: PolicyAuthority::Cluster,
            default_network_policy: Some(&NetworkPolicyV1::deny_all()),
            default_network_policy_generation: 7,
            default_network_policy_authority: PolicyAuthority::Cluster,
            mark_dirty: true,
            network_policy_guarded: false,
        },
    )
    .unwrap();
    assert_eq!(first.network_policy, TemplateNetworkPolicyUpdate::Apply);
    assert!(first.queued_dirty_ref);
    assert!(first.queued_sandbox_notification);

    delete_node_dirty_refs(&conn, &list_node_dirty_refs(&conn, 10).unwrap()).unwrap();
    delete_template_network_policy_notifications(
        &conn,
        &list_template_network_policy_notifications(&conn, 10).unwrap(),
    )
    .unwrap();

    let second = update_template_settings_with_outbox(
        &conn,
        TemplateSettingsUpdate {
            template: "base",
            default_auto_lifecycle: None,
            default_auto_lifecycle_authority: PolicyAuthority::Cluster,
            default_network_policy: Some(&NetworkPolicyV1::deny_all()),
            default_network_policy_generation: 7,
            default_network_policy_authority: PolicyAuthority::Cluster,
            mark_dirty: true,
            network_policy_guarded: false,
        },
    )
    .unwrap();
    assert_eq!(second.network_policy, TemplateNetworkPolicyUpdate::Skip);
    assert!(!second.queued_dirty_ref);
    assert!(!second.queued_sandbox_notification);
    assert!(list_node_dirty_refs(&conn, 10).unwrap().is_empty());
    assert!(
        list_template_network_policy_notifications(&conn, 10)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn acking_a_sent_dirty_ref_keeps_a_re_enqueue_made_during_the_send() {
    let conn = test_conn();
    assert!(enqueue_node_dirty_template_inventory(&conn, "base").unwrap());
    let sent = list_node_dirty_refs(&conn, 10).unwrap();

    // Same key and, usually, the same timestamp as the listed row.
    assert!(enqueue_node_dirty_template_inventory(&conn, "base").unwrap());
    assert_eq!(delete_node_dirty_refs(&conn, &sent).unwrap(), 0);

    let pending = list_node_dirty_refs(&conn, 10).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].element_kind, "template_inventory");
    assert_eq!(pending[0].element_value, "base");
    assert_eq!(delete_node_dirty_refs(&conn, &pending).unwrap(), 1);
    assert!(list_node_dirty_refs(&conn, 10).unwrap().is_empty());
}

#[test]
fn a_stale_dirty_ref_ack_cannot_delete_a_recreated_key() {
    let conn = test_conn();
    assert!(enqueue_node_dirty_template_inventory(&conn, "base").unwrap());
    let sent = list_node_dirty_refs(&conn, 10).unwrap();
    assert_eq!(delete_node_dirty_refs(&conn, &sent).unwrap(), 1);

    assert!(enqueue_node_dirty_template_inventory(&conn, "base").unwrap());
    assert_eq!(delete_node_dirty_refs(&conn, &sent).unwrap(), 0);
    assert_eq!(list_node_dirty_refs(&conn, 10).unwrap().len(), 1);
}

#[test]
fn a_same_timestamp_dirty_ref_write_invalidates_the_ack() {
    for recursive_triggers in [false, true] {
        let conn = test_conn();
        conn.raw()
            .pragma_update(None, "recursive_triggers", recursive_triggers)
            .unwrap();
        let requested_at = now();
        assert_eq!(
            enqueue_template_inventory(&conn, "base", &requested_at).unwrap(),
            1
        );
        let sent = list_node_dirty_refs(&conn, 10).unwrap();

        // An upsert within the same second rewrites both timestamps unchanged.
        enqueue_template_inventory(&conn, "base", &requested_at).unwrap();
        assert_eq!(
            delete_node_dirty_refs(&conn, &sent).unwrap(),
            0,
            "recursive_triggers={recursive_triggers}"
        );
        assert_eq!(list_node_dirty_refs(&conn, 10).unwrap().len(), 1);
    }
}

#[test]
fn template_settings_conflict_commits_auto_lifecycle_only() {
    let conn = test_conn();
    try_upsert_template_network_policy(
        &conn,
        "base",
        &NetworkPolicyV1::deny_all(),
        7,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    let auto_lifecycle = AutoLifecyclePolicy {
        wake: AutoLifecycleWakePolicy {
            on: vec![AutoLifecycleWakeSource::Access],
        },
        ..AutoLifecyclePolicy::disabled()
    };

    let outcome = update_template_settings_with_outbox(
        &conn,
        TemplateSettingsUpdate {
            template: "base",
            default_auto_lifecycle: Some(&auto_lifecycle),
            default_auto_lifecycle_authority: PolicyAuthority::Cluster,
            default_network_policy: Some(&NetworkPolicyV1::allow_all()),
            default_network_policy_generation: 7,
            default_network_policy_authority: PolicyAuthority::Cluster,
            mark_dirty: true,
            network_policy_guarded: false,
        },
    )
    .unwrap();

    assert_eq!(
        outcome.network_policy,
        TemplateNetworkPolicyUpdate::Conflict
    );
    assert!(!outcome.queued_dirty_ref);
    assert!(!outcome.queued_sandbox_notification);
    let settings = get_template_settings(&conn, "base").unwrap().unwrap();
    assert_eq!(settings.default_auto_lifecycle, auto_lifecycle);
    assert_eq!(settings.default_network_policy, NetworkPolicyV1::deny_all());
    assert_eq!(settings.default_network_policy_generation, 7);
    assert!(list_node_dirty_refs(&conn, 10).unwrap().is_empty());
    assert!(
        list_template_network_policy_notifications(&conn, 10)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn cluster_template_auto_lifecycle_does_not_override_local_authority() {
    let conn = test_conn();
    let local_policy = AutoLifecyclePolicy {
        wake: AutoLifecycleWakePolicy {
            on: vec![AutoLifecycleWakeSource::Access],
        },
        ..AutoLifecyclePolicy::disabled()
    };
    let cluster_policy = AutoLifecyclePolicy {
        wake: AutoLifecycleWakePolicy {
            on: vec![AutoLifecycleWakeSource::Command],
        },
        ..AutoLifecyclePolicy::disabled()
    };

    let local = update_template_settings_with_outbox(
        &conn,
        TemplateSettingsUpdate {
            template: "base",
            default_auto_lifecycle: Some(&local_policy),
            default_auto_lifecycle_authority: PolicyAuthority::Local,
            default_network_policy: None,
            default_network_policy_generation: 0,
            default_network_policy_authority: PolicyAuthority::Cluster,
            mark_dirty: true,
            network_policy_guarded: false,
        },
    )
    .unwrap();
    assert!(local.auto_lifecycle_applied);

    let cluster = update_template_settings_with_outbox(
        &conn,
        TemplateSettingsUpdate {
            template: "base",
            default_auto_lifecycle: Some(&cluster_policy),
            default_auto_lifecycle_authority: PolicyAuthority::Cluster,
            default_network_policy: None,
            default_network_policy_generation: 0,
            default_network_policy_authority: PolicyAuthority::Cluster,
            mark_dirty: true,
            network_policy_guarded: false,
        },
    )
    .unwrap();
    assert!(!cluster.auto_lifecycle_applied);

    let settings = get_template_settings(&conn, "base").unwrap().unwrap();
    assert_eq!(settings.default_auto_lifecycle, local_policy);
    assert_eq!(
        settings.default_auto_lifecycle_authority,
        PolicyAuthority::Local
    );
}

/// A stored default network policy this binary can't decode fails the read
/// rather than reading as no policy. Fields that restrict traffic live in
/// strict nested types, so an older binary can't decode a newer release's
/// policy that uses one, which an image-only rollback leaves behind; `v9`
/// stands in for it.
#[test]
fn broken_template_network_policy_fails_read() {
    let conn = test_conn();
    conn.raw().execute(
        "INSERT INTO template_settings
             (template, default_auto_lifecycle_json, default_network_policy_json, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?4)",
        params![
            "base",
            serde_json::to_string(&AutoLifecyclePolicy::disabled()).unwrap(),
            "{\"version\":\"v9\",\"egress\":{\"default_action\":\"deny\"}}",
            now(),
        ],
    )
    .unwrap();

    let error = ensure_template_network_policy(&conn, "base").unwrap_err();

    assert!(matches!(
        error.raw(),
        rusqlite::Error::FromSqlConversionFailure(..)
    ));
}

#[test]
fn ensure_template_network_policy_with_seed_preserves_existing_policy() {
    let conn = test_conn();
    try_upsert_template_network_policy(
        &conn,
        "base",
        &NetworkPolicyV1::deny_all(),
        7,
        PolicyAuthority::Cluster,
    )
    .unwrap();

    let (policy, generation, created) = ensure_template_network_policy_with_seed(
        &conn,
        "base",
        Some(&NetworkPolicyV1::allow_all()),
    )
    .unwrap();

    assert_eq!(policy, NetworkPolicyV1::deny_all());
    assert_eq!(generation, 7);
    assert!(!created);
}

#[test]
fn ensure_template_network_policy_with_seed_initializes_missing_policy() {
    let conn = test_conn();

    let (policy, generation, created) = ensure_template_network_policy_with_seed(
        &conn,
        "base",
        Some(&NetworkPolicyV1::allow_all()),
    )
    .unwrap();

    assert_eq!(policy, NetworkPolicyV1::allow_all());
    assert_eq!(generation, 0);
    assert!(created);

    let settings = get_template_settings(&conn, "base").unwrap().unwrap();
    assert_eq!(
        settings.default_network_policy,
        NetworkPolicyV1::allow_all()
    );
}

fn ready_build(name: &str, content_hash: &str, size: u64) -> BuildUpsert<'static> {
    // Static-lifetime strings via `Box::leak` so we can hand a
    // `BuildUpsert<'static>` out of a helper. Acceptable in
    // `#[cfg(test)]`; do not copy into production code.
    let n: &'static str = Box::leak(name.to_string().into_boxed_str());
    let h: &'static str = Box::leak(content_hash.to_string().into_boxed_str());
    let _ = size;
    BuildUpsert {
        name: n,
        content_hash: h,
        cache_partition: crate::db::TemplateCachePartition::Legacy,
        build_date: "2026-01-01T00:00:00Z",
        manifest_json: "{}",
        runtime: "fc",
        arch: "aarch64",
        artifact_size_bytes: size,
        state: "ready",
    }
}

/// Repeated upserts under one key replace the row in place, in either
/// partition: a build's size and components, a snapshot's hash and a tag's
/// pin, with the eviction guard still holding a `deleting` build. The other
/// partition's rows for the same name and digest stay as they were.
#[rstest::rstest]
#[case::legacy(crate::db::TemplateCachePartition::Legacy)]
#[case::environment(crate::db::TemplateCachePartition::Environment(
    pplx_space_execution_spec::EnvironmentReference::new(Digest::sha256([2; 32]))
))]
fn same_key_upserts_replace_in_place_in_each_partition(
    #[case] partition: crate::db::TemplateCachePartition,
) {
    use crate::db::TemplateCachePartition;
    let sibling = match partition {
        TemplateCachePartition::Legacy => TemplateCachePartition::Environment(
            pplx_space_execution_spec::EnvironmentReference::new(Digest::sha256([3; 32])),
        ),
        TemplateCachePartition::Environment(_) => TemplateCachePartition::Legacy,
    };
    let snapshot_key = |cache_partition| SnapshotKey {
        name: "seed",
        content_hash: "sha256:build",
        cache_partition,
        vcpu: 2,
        memory_mib: 2048,
    };
    let conn = test_conn();
    upsert_test_build_with_execution_in(&conn, "seed", "sha256:build", sibling);
    upsert_snapshot(&conn, snapshot_key(sibling), "sha256:sibling").unwrap();
    let build = |conn: &Connection, cache_partition: TemplateCachePartition| -> (u64, usize) {
        let size = get_build(conn, "seed", "sha256:build", cache_partition)
            .unwrap()
            .unwrap()
            .artifact_size_bytes;
        let components = component_count_for_test(conn, "seed", "sha256:build", cache_partition);
        (size, components)
    };
    // The replacement drops the component; an environment partition's row
    // still carries its binding.
    let replacement_manifest = match partition {
        TemplateCachePartition::Legacy => "{}".to_string(),
        TemplateCachePartition::Environment(environment) => {
            let mut manifest = TemplateManifest {
                runtime: "fc".to_string(),
                arch: "aarch64".to_string(),
                ..Default::default()
            };
            manifest.set_execution_metadata(
                ExecutionMetadata::initial_firecracker(Arch::Aarch64, vec![])
                    .with_environment(environment),
            );
            serde_json::to_string(&manifest).unwrap()
        }
    };
    let replace = |size| BuildUpsert {
        cache_partition: partition,
        manifest_json: &replacement_manifest,
        ..ready_build("seed", "sha256:build", size)
    };

    upsert_test_build_with_execution_in(&conn, "seed", "sha256:build", partition);
    assert_eq!(build(&conn, partition), (1, 1));
    upsert_build(&conn, &replace(200)).unwrap();
    assert_eq!(build(&conn, partition), (200, 0));
    upsert_test_build_with_execution_in(&conn, "seed", "sha256:build", partition);
    assert_eq!(build(&conn, partition), (1, 1));
    mark_build_deleting_for_test(&conn, "seed", "sha256:build", partition);
    upsert_build(&conn, &replace(300)).unwrap();
    assert_eq!(build(&conn, partition), (1, 1));
    assert!(
        pplx_space_template_mgr_store::eviction::reaper_reset_deleting_build_to_ready(
            &conn,
            "seed",
            "sha256:build",
            partition,
        )
        .unwrap(),
        "the refused upsert must leave the row deleting"
    );
    assert_eq!(build(&conn, sibling), (1, 1));

    upsert_snapshot(&conn, snapshot_key(partition), "sha256:first").unwrap();
    upsert_snapshot(&conn, snapshot_key(partition), "sha256:second").unwrap();
    let snapshots = |conn: &Connection, cache_partition| {
        list_snapshots(conn, "seed", "sha256:build", cache_partition)
            .unwrap()
            .into_iter()
            .map(|snapshot| snapshot.snapshot_hash)
            .collect::<Vec<_>>()
    };
    assert_eq!(snapshots(&conn, partition), ["sha256:second"]);
    assert_eq!(snapshots(&conn, sibling), ["sha256:sibling"]);

    let store =
        crate::pinned_digests::PinnedDigestsStore::new(crate::db::SharedConnection::new(conn));
    store
        .upsert_tag("seed", "latest", sibling, "sha256:sibling")
        .unwrap();
    store
        .upsert_tag("seed", "latest", partition, "sha256:first")
        .unwrap();
    store
        .upsert_tag("seed", "latest", partition, "sha256:build")
        .unwrap();
    let conn = store.conn();
    let conn = conn.lock().unwrap();
    // The hashes `seed`'s pins hold once the other partition's `latest` pin is
    // deleted, in a transaction rolled back after the read.
    let pins = |cache_partition: TemplateCachePartition| -> Vec<String> {
        let other = if cache_partition == partition {
            sibling
        } else {
            partition
        };
        let tx = Transaction::immediate(&conn).unwrap();
        pplx_space_template_mgr_store::pins::delete_tag_pin(&tx, "seed", "latest", &other.key())
            .unwrap();
        pplx_space_template_mgr_store::pins::list_pinned_hashes_for_template(&tx, "seed").unwrap()
    };
    assert_eq!(pins(partition), ["sha256:build"]);
    assert_eq!(pins(sibling), ["sha256:sibling"]);
}

/// Regression test: `upsert_build`'s ON CONFLICT path must NOT clobber
/// a `state='deleting'` row back to `'ready'`. That window
/// opens when eviction Phase 1 marks deleting, a concurrent
/// on-demand pull races in (since `resolve_template_build` now
/// returns NotFound and the `GetTemplate` handler falls
/// through to a fresh pull), and the pull's final upsert
/// would resurrect the doomed row. Eviction's Phase 3 then
/// DELETEs it, and the on-disk state is indeterminate.
///
/// With the WHERE guard, the upsert is a no-op when state is
/// 'deleting'. The caller's `resolve_template_build` then still
/// sees `state='deleting'` → NotFound, no resurrection.
#[test]
fn upsert_build_refuses_to_clobber_deleting_state() {
    let conn = test_conn();
    upsert_build(&conn, &ready_build("seed", "sha256:aa", 100)).unwrap();

    // Eviction Phase 1: flip to deleting.
    mark_build_deleting_for_test(
        &conn,
        "seed",
        "sha256:aa",
        crate::db::TemplateCachePartition::Legacy,
    );

    // Concurrent pull's final upsert tries to flip back to ready.
    upsert_build(&conn, &ready_build("seed", "sha256:aa", 200)).unwrap();

    let build = get_build(
        &conn,
        "seed",
        "sha256:aa",
        crate::db::TemplateCachePartition::Legacy,
    )
    .unwrap()
    .unwrap();
    // State must remain 'deleting' — the pull lost the race.
    assert_eq!(build.state, "deleting");

    // Size from the deleting-time state is also preserved (the
    // WHERE skipped the whole UPDATE, not just `state`).
    assert_eq!(
        build.artifact_size_bytes, 100,
        "ON CONFLICT WHERE skipped UPDATE entirely"
    );
}

/// `is_build_marked_deleting` returns true exactly when there's
/// a row in `state='deleting'`. Used by the pull path's
/// early-abort guard (`do_pull` refuses to write artifacts for
/// a build that's mid-eviction).
#[test]
fn is_build_marked_deleting_matches_state() {
    let conn = test_conn();
    upsert_build(&conn, &ready_build("seed", "sha256:aa", 100)).unwrap();

    assert!(!is_build_marked_deleting(&conn, "seed", "sha256:aa",).unwrap());

    mark_build_deleting_for_test(
        &conn,
        "seed",
        "sha256:aa",
        crate::db::TemplateCachePartition::Legacy,
    );
    assert!(is_build_marked_deleting(&conn, "seed", "sha256:aa",).unwrap());

    // Missing row → false (not an error).
    assert!(!is_build_marked_deleting(&conn, "seed", "sha256:does-not-exist",).unwrap());
}

/// `upsert_build` must seed `last_used_at = created_at` so a
/// freshly downloaded build sits at the correct LRU position
/// instead of pretending it was accessed at epoch zero.
#[test]
fn upsert_build_seeds_last_used_at_from_created_at() {
    let conn = test_conn();
    upsert_build(&conn, &ready_build("seed", "sha256:aa", 100)).unwrap();

    let [build] = list_eviction_candidates(&conn)
        .unwrap()
        .try_into()
        .unwrap_or_else(|_| panic!("one ready build"));
    let (created, last_used) = (build.created_at_secs, build.last_used_at_secs);
    assert_ne!(created, 0, "created_at must read as epoch seconds");
    assert_eq!(
        created, last_used,
        "fresh build should have last_used_at == created_at"
    );
}

/// `touch_build` advances `last_used_at` past an older value. The test
/// plants a known-old `last_used_at` (1000) with
/// `set_last_used_at_for_test` before the real `touch_build` call, so it
/// doesn't depend on wall-clock resolution.
#[test]
fn touch_build_updates_last_used_at() {
    let conn = test_conn();
    upsert_build(&conn, &ready_build("seed", "sha256:aa", 100)).unwrap();

    // Plant a known-old `last_used_at`, then touch.
    set_last_used_at_for_test(&conn, "seed", "sha256:aa", 1_000).unwrap();
    let before = last_used_at_for_test(
        &conn,
        "seed",
        "sha256:aa",
        crate::db::TemplateCachePartition::Legacy,
    );
    assert_eq!(before, 1_000);

    touch_build(
        &conn,
        "seed",
        "sha256:aa",
        crate::db::TemplateCachePartition::Legacy,
    )
    .unwrap();

    let after_secs = last_used_at_for_test(
        &conn,
        "seed",
        "sha256:aa",
        crate::db::TemplateCachePartition::Legacy,
    );
    assert!(
        after_secs > 1_000,
        "touch_build must advance last_used_at past the planted value (got {after_secs})"
    );
}

/// Touching a build that was never inserted is a no-op, not an
/// error. The GC loop reads from the same table, so a stale touch
/// on a just-evicted build has nothing to update — and that's
/// fine.
#[test]
fn touch_build_is_no_op_for_missing_row() {
    let conn = test_conn();

    touch_build(
        &conn,
        "seed",
        "sha256:does-not-exist",
        crate::db::TemplateCachePartition::Legacy,
    )
    .unwrap();
}

/// `list_eviction_candidates` returns timestamps as parsed u64
/// seconds (the planner doesn't know about the on-disk string
/// encoding) and the artifact_size_bytes round-trips intact.
#[test]
fn list_eviction_candidates_parses_timestamps_and_size() {
    let conn = test_conn();
    upsert_build(&conn, &ready_build("seed", "sha256:aa", 4_096)).unwrap();
    set_last_used_at_for_test(&conn, "seed", "sha256:aa", 12_345).unwrap();

    let rows = list_eviction_candidates(&conn).unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.name, "seed");
    assert_eq!(row.content_hash, "sha256:aa");
    assert_eq!(row.artifact_size_bytes, 4_096);
    assert!(
        row.created_at_secs > 0,
        "created_at_secs should parse to a non-zero unix timestamp"
    );
    assert_eq!(row.last_used_at_secs, 12_345);
}

/// Only `state = 'ready'` rows are eviction candidates. A
/// partially materialized build (e.g. mid-pull, mid-build) must
/// not be evictable — that would race the pull/build path and
/// delete bytes someone is in the middle of writing.
#[test]
fn list_eviction_candidates_excludes_non_ready_states() {
    let conn = test_conn();
    upsert_build(&conn, &ready_build("seed", "sha256:ready", 100)).unwrap();
    // Production records only `ready` builds today; a non-ready
    // `BuildUpsert.state` exercises the SQL filter, not the upsert path.
    upsert_build(
        &conn,
        &BuildUpsert {
            state: "building",
            ..ready_build("seed", "sha256:building", 200)
        },
    )
    .unwrap();

    let rows = list_eviction_candidates(&conn).unwrap();
    assert_eq!(rows.len(), 1, "non-ready rows must be filtered out");
    assert_eq!(rows[0].content_hash, "sha256:ready");
}

/// The pinned-keys query UNIONs both pin tables and dedupes a
/// digest pinned by both a tag and a release. The eviction
/// planner takes the result as its protected set; double-counting
/// would only waste CPU but undercounting would orphan a pin.
#[test]
fn list_pinned_build_keys_unions_tag_and_release_pins() {
    let conn = test_conn();
    let ts = now();
    let legacy = crate::db::TemplateCachePartition::Legacy.key();
    // Tag pin and release pin on the same digest (the common
    // "latest is also one of latest-N" case).
    pins::upsert_tag_pin(&conn, "seed", "latest", &legacy, "sha256:aa", &ts).unwrap();
    pins::upsert_release_pin(
        &conn,
        "seed",
        "sha256:aa",
        "rel-1",
        "2026-01-01T00:00:00Z",
        &ts,
    )
    .unwrap();
    // Distinct release pin for a different digest.
    pins::upsert_release_pin(
        &conn,
        "seed",
        "sha256:bb",
        "rel-2",
        "2026-02-01T00:00:00Z",
        &ts,
    )
    .unwrap();
    // Tag-only pin on a third digest, different template.
    pins::upsert_tag_pin(&conn, "code-runtime", "latest", &legacy, "sha256:cc", &ts).unwrap();

    let mut keys = list_pinned_build_keys(&conn).unwrap();
    keys.sort();
    assert_eq!(
        keys,
        vec![
            ("code-runtime".to_string(), "sha256:cc".to_string()),
            ("seed".to_string(), "sha256:aa".to_string()),
            ("seed".to_string(), "sha256:bb".to_string()),
        ],
    );
}

#[test]
fn list_template_snapshot_policies_only_returns_explicit_policy() {
    let conn = test_conn();
    upsert_template_settings(&conn, "base", &AutoLifecyclePolicy::disabled()).unwrap();

    assert!(list_template_snapshot_policies(&conn).unwrap().is_empty());

    update_template_snapshot_policy(&conn, "base", false, 2, 1024).unwrap();

    let rows = list_template_snapshot_policies(&conn).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].template, "base");
    assert!(!rows[0].ensure_base_snapshot);
    assert!(rows[0].base_snapshot_policy_set_at.is_some());
}

/// The cache partition a manifest's binding files its build in.
fn partition_of(manifest_json: &str) -> TemplateCachePartition {
    let manifest: TemplateManifest = serde_json::from_str(manifest_json).unwrap();
    pplx_space_execution_catalog::catalog::template_cache_partition(manifest.environment().unwrap())
}

/// A refill preserves Firecracker preference for mixed-runtime templates,
/// otherwise uses a pool-capable runtime, and records only the selected build.
/// Environment-bound Cloud Hypervisor builds sit in their environment's cache
/// partition and still fill pools.
#[test]
fn pool_refills_prefer_firecracker_and_admit_cloud_hypervisor() {
    let conn = test_conn();
    use pplx_space_execution_spec::guest_image::{
        GuestAgent, GuestDiskLayout, GuestImageContract, GuestNetwork, GuestReadiness,
    };
    let catalog =
        pplx_space_execution_catalog::catalog::CompiledEnvironment::for_architecture(Arch::X86_64)
            .unwrap();
    let windows = catalog
        .iter()
        .find(|entry| entry.name() == "ch-54.0-windows-uefi")
        .unwrap();
    for (template, hash, agent, date) in [
        (
            "windows",
            "sha256:agent",
            GuestAgent::Spaced,
            "2026-01-01T00:00:00Z",
        ),
        (
            "windows",
            "sha256:agentless",
            GuestAgent::Absent,
            "2026-02-01T00:00:00Z",
        ),
        (
            "agentless",
            "sha256:agentless",
            GuestAgent::Absent,
            "2026-02-01T00:00:00Z",
        ),
    ] {
        let readiness = if agent == GuestAgent::Spaced {
            GuestReadiness::Agent
        } else {
            GuestReadiness::TcpService {
                port: std::num::NonZeroU16::new(3389).unwrap(),
            }
        };
        let mut manifest = TemplateManifest {
            guest_image: Some(
                GuestImageContract::new(
                    GuestDiskLayout::OpaqueRawDisk,
                    readiness,
                    GuestNetwork::SlotDhcpV1,
                    agent,
                )
                .unwrap(),
            ),
            ..Default::default()
        };
        manifest.set_execution_metadata(windows.definition().execution_requirements().unwrap());
        let manifest_json = serde_json::to_string(&manifest).unwrap();
        upsert_build(
            &conn,
            &BuildUpsert {
                cache_partition: partition_of(&manifest_json),
                manifest_json: &manifest_json,
                runtime: "ch",
                arch: "x86_64",
                build_date: date,
                ..ready_build(template, hash, 1)
            },
        )
        .unwrap();
    }
    assert_eq!(
        crate::pool_manager::pool_refill_build(&conn, "windows")
            .unwrap()
            .unwrap()
            .content_hash,
        "sha256:agent"
    );
    assert!(matches!(
        crate::pool_manager::pool_refill_build(&conn, "agentless"),
        Err(crate::pool_manager::PoolError::NoPoolBuild)
    ));
    let cloud_hypervisor = pplx_space_execution_spec::RuntimeKind::CloudHypervisor.alias();
    let linux = catalog
        .iter()
        .find(|entry| entry.name() == "ch-54.0-linux-7.2.8")
        .unwrap();
    let mut ch_manifest = TemplateManifest::default();
    ch_manifest.set_execution_metadata(linux.definition().execution_requirements().unwrap());
    let ch_manifest = serde_json::to_string(&ch_manifest).unwrap();
    let upsert = |content_hash: &'static str, build_date, runtime, manifest_json| {
        upsert_build(
            &conn,
            &BuildUpsert {
                cache_partition: partition_of(manifest_json),
                build_date,
                runtime,
                manifest_json,
                arch: "x86_64",
                ..ready_build("seed", content_hash, 1)
            },
        )
        .unwrap();
        // Plant 1, not 0: `last_used_at_for_test` reads an unparseable value as 0.
        set_last_used_at_for_test(&conn, "seed", content_hash, 1).unwrap();
    };
    assert!(
        crate::pool_manager::pool_refill_build(&conn, "seed")
            .unwrap()
            .is_none()
    );
    upsert("sha256:gvisor", "2026-04-01T00:00:00Z", "gvisor", "{}");
    assert!(matches!(
        crate::pool_manager::pool_refill_build(&conn, "seed"),
        Err(crate::pool_manager::PoolError::NoPoolBuild)
    ));
    upsert(
        "sha256:unbound",
        "2026-05-01T00:00:00Z",
        cloud_hypervisor,
        "{}",
    );
    assert!(matches!(
        crate::pool_manager::pool_refill_build(&conn, "seed"),
        Err(crate::pool_manager::PoolError::NoPoolBuild)
    ));
    upsert(
        "sha256:ch",
        "2026-03-01T00:00:00Z",
        cloud_hypervisor,
        &ch_manifest,
    );
    let ch = crate::pool_manager::pool_refill_build(&conn, "seed")
        .unwrap()
        .unwrap();
    assert_eq!(ch.content_hash, "sha256:ch");
    assert_ne!(ch.cache_partition, TemplateCachePartition::Legacy);
    set_last_used_at_for_test(&conn, "seed", "sha256:ch", 1).unwrap();
    upsert("sha256:old", "2026-01-01T00:00:00Z", "fc", "{}");
    upsert("sha256:new", "2026-02-01T00:00:00Z", "fc", "{}");

    let build = crate::pool_manager::pool_refill_build(&conn, "seed")
        .unwrap()
        .unwrap();

    assert_eq!(build.content_hash, "sha256:new");
    let last_used = |content_hash: &str, cache_partition| {
        last_used_at_for_test(&conn, "seed", content_hash, cache_partition)
    };
    assert!(last_used("sha256:new", TemplateCachePartition::Legacy) > 1);
    assert_eq!(last_used("sha256:old", TemplateCachePartition::Legacy), 1);
    assert_eq!(last_used("sha256:ch", ch.cache_partition), 1);
}

/// A network policy update without an expected reference is refused and
/// writes nothing when it involves forward rules: over a stored default that
/// has them, or carrying them itself. The same updates with an expected
/// reference go through. The store takes rules; the service's decoder keeps
/// them out while Template Manager doesn't store them.
#[test]
fn an_unguarded_template_update_involving_forward_rules_is_refused() {
    let conn = test_conn();
    let rules = crate::service::tests::policy_with_egress_forward_rule();
    for (template, policy) in [("stored", &rules), ("plain", &NetworkPolicyV1::deny_all())] {
        try_upsert_template_network_policy(&conn, template, policy, 1, PolicyAuthority::Cluster)
            .unwrap();
    }
    let queued = list_template_network_policy_notifications(&conn, 100)
        .unwrap()
        .len();
    let update = |template: &str, policy: &NetworkPolicyV1, guarded: bool| {
        update_template_settings_with_outbox(
            &conn,
            TemplateSettingsUpdate {
                template,
                default_auto_lifecycle: None,
                default_auto_lifecycle_authority: PolicyAuthority::Cluster,
                default_network_policy: Some(policy),
                default_network_policy_generation: 2,
                default_network_policy_authority: PolicyAuthority::Cluster,
                mark_dirty: false,
                network_policy_guarded: guarded,
            },
        )
    };
    let updates = [
        ("stored", NetworkPolicyV1::allow_all()),
        ("plain", rules.clone()),
    ];

    for (template, policy) in &updates {
        assert!(
            matches!(
                update(template, policy, false),
                Err(TemplateSettingsUpdateError::RefusedUnguarded)
            ),
            "{template}"
        );
        assert_eq!(
            get_template_settings(&conn, template)
                .unwrap()
                .unwrap()
                .default_network_policy_generation,
            1,
            "{template}"
        );
    }
    assert_eq!(
        list_template_network_policy_notifications(&conn, 100)
            .unwrap()
            .len(),
        queued
    );
    for (template, policy) in &updates {
        assert!(
            matches!(
                update(template, policy, true).unwrap().network_policy,
                TemplateNetworkPolicyUpdate::Apply
            ),
            "{template}"
        );
    }
}
