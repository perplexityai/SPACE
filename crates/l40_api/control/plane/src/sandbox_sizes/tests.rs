use pplx_space_public_api::SandboxResources;
use serde_json::json;

use super::{SandboxSizeCatalog, SandboxSizeError};

fn shape(vcpu: u32, memory_mib: u32) -> SandboxResources {
    SandboxResources {
        vcpu: Some(vcpu),
        memory_mib: Some(memory_mib),
        disk_mib: None,
    }
}

/// The reference catalog's shape: names and aliases both resolve, without
/// regard to case, to the same entry.
#[test]
fn names_and_aliases_resolve_case_insensitively() {
    let catalog = SandboxSizeCatalog::from_value(&json!({
        "tier-b": { "vcpu": 2, "memory_mib": 2048, "aliases": ["b"] },
        "tier-c": { "vcpu": 4, "memory_mib": 4096, "aliases": ["c"] },
    }));

    for requested in ["tier-b", "TIER-B", "b", "B"] {
        assert_eq!(
            catalog.resolve(requested, None).map(|size| &size.resources),
            Ok(&shape(2, 2048))
        );
    }
    assert_eq!(
        catalog.lookup("C").map(|size| size.name.as_str()),
        Ok("tier-c")
    );
    assert_eq!(
        catalog.resolve("d", None),
        Err(SandboxSizeError::NotOffered("d".to_owned()))
    );
}

/// flagd serves each nested entry as JSON text; without decoding it a
/// flagd-backed cluster would offer no sizes at all.
#[test]
fn an_entry_served_as_json_text_decodes() {
    let catalog = SandboxSizeCatalog::from_value(&json!({
        "tier-a": r#"{"vcpu": 1, "memory_mib": 1024, "aliases": ["a"]}"#,
    }));

    assert_eq!(
        catalog.resolve("A", None).map(|size| &size.resources),
        Ok(&shape(1, 1024))
    );
}

/// A bad entry is dropped on its own: an out-of-bounds shape, a misspelled
/// field and an alias that collides with another entry each leave the rest
/// of the catalog standing, and the entry that claimed a name first keeps it.
#[test]
fn invalid_entries_are_dropped_without_dropping_the_rest() {
    let catalog = SandboxSizeCatalog::from_value(&json!({
        "a-first": { "vcpu": 1, "memory_mib": 1024, "aliases": ["shared"] },
        "b-collides": { "vcpu": 2, "memory_mib": 2048, "aliases": ["shared"] },
        "c-too-big": { "vcpu": 64, "memory_mib": 262144 },
        "d-typo": { "vcpus": 1, "memory_mib": 1024 },
    }));

    assert_eq!(
        catalog.resolve("shared", None).map(|size| &size.resources),
        Ok(&shape(1, 1024))
    );
    for dropped in ["b-collides", "c-too-big", "d-typo"] {
        assert!(
            catalog.lookup(dropped).is_err(),
            "{dropped} should be dropped"
        );
    }
}

/// A size is the whole shape; merging it with explicit resources would make
/// the result depend on which one a reader looks at.
#[test]
fn a_size_with_resources_is_refused() {
    let catalog = SandboxSizeCatalog::from_value(&json!({
        "tier-a": { "vcpu": 1, "memory_mib": 1024 },
    }));

    assert_eq!(
        catalog.resolve("tier-a", Some(&shape(2, 4096))),
        Err(SandboxSizeError::CombinedWithResources)
    );
}
