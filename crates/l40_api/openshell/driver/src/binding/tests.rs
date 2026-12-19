use pplx_space_public_api::{SandboxLifecycleState, SandboxResources};
use time::OffsetDateTime;

use super::*;

fn binding(sandbox_id: &str) -> Binding {
    crate::test_support::binding(sandbox_id, "user-1")
}

fn sandbox(metadata: PublicSandboxMetadata, created_at_secs: i64) -> PublicSandbox {
    let created_at = OffsetDateTime::from_unix_timestamp(created_at_secs).unwrap();
    PublicSandbox {
        id: PublicSandboxId::new(),
        name: None,
        state: SandboxLifecycleState::Running,
        failure_code: None,
        conditions: Vec::new(),
        template: None,
        template_digest: None,
        resources: SandboxResources {
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
        },
        metadata,
        expires_at: None,
        idle_timeout: None,
        idle_action: None,
        created_at,
        updated_at: created_at,
    }
}

#[test]
fn sandbox_id_must_fit_a_metadata_value_and_an_idempotency_key() {
    OpenShellSandboxId::parse("sb-0123456789abcdef").unwrap();
    OpenShellSandboxId::parse(&"a".repeat(128)).unwrap();
    for rejected in ["", "has space", "new\nline", "caf\u{e9}", &"a".repeat(129)] {
        assert_eq!(
            OpenShellSandboxId::parse(rejected),
            Err(BindingError::InvalidSandboxId),
            "{rejected:?}"
        );
    }
}

#[test]
fn owner_must_name_someone() {
    assert_eq!(SandboxOwner::parse(" user-1 ").unwrap().as_str(), "user-1");
    for rejected in ["", "   ", "a\u{0}b", &"a".repeat(257)] {
        assert_eq!(
            SandboxOwner::parse(rejected),
            Err(BindingError::InvalidOwner),
            "{rejected:?}"
        );
    }
}

#[test]
fn binding_survives_a_round_trip_through_sandbox_metadata() {
    let binding = binding("sb-1");
    let metadata = binding.to_metadata();
    assert_eq!(
        metadata.get(OWNER_KEY),
        Some(&PublicSandboxMetadataValue::String("user-1".to_owned()))
    );
    assert_eq!(
        metadata.get(TEMPLATE_KEY),
        Some(&PublicSandboxMetadataValue::String(
            "seed:latest".to_owned()
        ))
    );
    assert_eq!(Binding::from_metadata(&metadata), Ok(Some(binding)));
}

#[test]
fn metadata_without_a_sandbox_id_belongs_to_another_caller() {
    let mut foreign = PublicSandboxMetadata::new();
    foreign.insert(
        "team".to_owned(),
        PublicSandboxMetadataValue::String("x".to_owned()),
    );
    assert_eq!(Binding::from_metadata(&foreign), Ok(None));
}

#[test]
fn metadata_with_a_sandbox_id_but_no_owner_is_malformed() {
    let mut metadata = binding("sb-1").to_metadata();
    metadata.remove(OWNER_KEY);
    assert_eq!(
        Binding::from_metadata(&metadata),
        Err(BindingError::MissingMetadata { key: OWNER_KEY })
    );
}

#[test]
fn listing_resolves_each_openshell_id_to_its_oldest_space_sandbox() {
    let newer = sandbox(binding("sb-1").to_metadata(), 200);
    let older = sandbox(binding("sb-1").to_metadata(), 100);
    let other = sandbox(binding("sb-2").to_metadata(), 300);
    let foreign = sandbox(PublicSandboxMetadata::new(), 50);
    let mut malformed = sandbox(binding("sb-3").to_metadata(), 60);
    malformed.metadata.remove(OWNER_KEY);

    let bound = bound_sandboxes(vec![
        newer,
        older.clone(),
        foreign,
        malformed,
        other.clone(),
    ]);

    let ids: Vec<_> = bound
        .iter()
        .map(|bound| (bound.binding.sandbox_id.as_str(), bound.sandbox.id))
        .collect();
    assert_eq!(ids, [("sb-1", older.id), ("sb-2", other.id)]);
}

#[test]
fn index_answers_in_both_directions_and_stays_consistent_when_rebound() {
    let first = PublicSandboxId::new();
    let second = PublicSandboxId::new();
    let mut index = BindingIndex::default();
    index.insert(binding("sb-1"), first);

    let sandbox_id = OpenShellSandboxId::parse("sb-1").unwrap();
    assert_eq!(index.by_openshell_id(&sandbox_id).unwrap().space_id, first);
    assert_eq!(
        index.by_space_id(first).unwrap().binding.sandbox_id,
        sandbox_id
    );

    // Rebinding the OpenShell ID leaves no entry for the old SPACE ID.
    index.insert(binding("sb-1"), second);
    assert_eq!(index.by_openshell_id(&sandbox_id).unwrap().space_id, second);
    assert!(index.by_space_id(first).is_none());

    // Binding another OpenShell ID to the same SPACE ID displaces the first.
    index.insert(binding("sb-2"), second);
    assert!(index.by_openshell_id(&sandbox_id).is_none());
    assert_eq!(
        index
            .by_space_id(second)
            .unwrap()
            .binding
            .sandbox_id
            .as_str(),
        "sb-2"
    );

    assert!(
        index
            .remove(&OpenShellSandboxId::parse("sb-2").unwrap())
            .is_some()
    );
    assert!(index.by_space_id(second).is_none());
}
