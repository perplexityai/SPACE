use pplx_space_feature_flags::{
    AttributeValue, Attributes, FeatureFlagClient, SPACE_API_SANDBOX_SIZES_FLAG, Unresolved,
};
use pplx_space_public_api::SandboxResources;
use serde_json::json;

use super::{SandboxSizeCatalog, SandboxSizeError};

fn example_catalog() -> serde_json::Value {
    json!({
        "s": { "vcpu": 2, "memory_mib": 8192 },
        "m": { "vcpu": 4, "memory_mib": 16384 },
        "l": { "vcpu": 8, "memory_mib": 32768 },
        "xl": { "vcpu": 16, "memory_mib": 65536 },
    })
}

fn shape(vcpu: u32, memory_mib: u32, disk_mib: Option<u32>) -> SandboxResources {
    SandboxResources {
        vcpu: Some(vcpu),
        memory_mib: Some(memory_mib),
        disk_mib,
    }
}

#[test]
fn each_size_resolves_to_its_declared_shape() {
    let catalog = SandboxSizeCatalog::from_value(&example_catalog());

    assert_eq!(catalog.resolve("s"), Ok(shape(2, 8192, None)));
    assert_eq!(catalog.resolve("m"), Ok(shape(4, 16384, None)));
    assert_eq!(catalog.resolve("l"), Ok(shape(8, 32768, None)));
    assert_eq!(catalog.resolve("xl"), Ok(shape(16, 65536, None)));
}

#[test]
fn a_size_may_declare_disk() {
    let catalog = SandboxSizeCatalog::from_value(&json!({
        "m": { "vcpu": 4, "memory_mib": 16384, "disk_mib": 20480 },
    }));

    assert_eq!(catalog.resolve("m"), Ok(shape(4, 16384, Some(20480))));
}

/// flagd serves each nested entry as its JSON text.
#[test]
fn an_entry_served_as_json_text_resolves() {
    let catalog = SandboxSizeCatalog::from_value(&json!({
        "m": r#"{"vcpu":4,"memory_mib":16384}"#,
    }));

    assert_eq!(catalog.resolve("m"), Ok(shape(4, 16384, None)));
}

#[test]
fn an_unknown_size_lists_the_known_ones() {
    let catalog = SandboxSizeCatalog::from_value(&example_catalog());

    let error = catalog.resolve("xxl").unwrap_err();

    assert_eq!(
        error.to_string(),
        "is not a known sandbox size; known sizes: l, m, s, xl"
    );
}

#[test]
fn an_empty_or_non_object_catalog_offers_no_sizes() {
    for value in [json!({}), json!(null), json!([]), json!("s")] {
        assert_eq!(
            SandboxSizeCatalog::from_value(&value).resolve("s"),
            Err(SandboxSizeError::Disabled),
            "{value}"
        );
    }
}

/// An entry the raw-resource bounds or the entry shape refuse is left out;
/// the valid entries beside it still resolve.
#[test]
fn an_invalid_entry_is_ignored_and_the_rest_still_resolve() {
    let catalog = SandboxSizeCatalog::from_value(&json!({
        "m": { "vcpu": 4, "memory_mib": 16384 },
        "too-many-vcpus": { "vcpu": 33, "memory_mib": 16384 },
        "too-little-memory": { "vcpu": 1, "memory_mib": 511 },
        "too-much-disk": { "vcpu": 1, "memory_mib": 1024, "disk_mib": 131073 },
        "no-memory": { "vcpu": 4 },
        "unknown-field": { "vcpu": 4, "memory_mib": 16384, "memory_mb": 1 },
        "not-an-object": 4,
        "bad-text": "{",
    }));

    assert_eq!(catalog.resolve("m"), Ok(shape(4, 16384, None)));
    assert_eq!(
        catalog.resolve("too-many-vcpus"),
        Err(SandboxSizeError::Unknown {
            known: vec!["m".to_owned()]
        })
    );
}

#[test]
fn the_flag_supplies_the_catalog() {
    let flags =
        FeatureFlagClient::fixed_json([(SPACE_API_SANDBOX_SIZES_FLAG.key(), example_catalog())]);

    assert_eq!(
        SandboxSizeCatalog::from_flags(&flags).resolve("m"),
        Ok(shape(4, 16384, None))
    );
}

#[test]
fn an_unresolved_flag_offers_no_sizes() {
    for flags in [
        FeatureFlagClient::disabled(),
        FeatureFlagClient::fixed_json(std::iter::empty::<(&str, serde_json::Value)>()),
    ] {
        assert_eq!(
            SandboxSizeCatalog::from_flags(&flags).resolve("m"),
            Err(SandboxSizeError::Disabled)
        );
    }
}

/// A flag backend that serves the example catalog to one cluster's
/// `cluster_id` attribute and nothing to any other read, the way a flagd
/// targeting rule falls through to an empty default. It panics on any subject
/// but the constant one, so a read that changes the subject fails here.
struct OneClusterCatalog;

impl pplx_space_feature_flags::FeatureFlagProvider for OneClusterCatalog {
    fn state(&self) -> pplx_space_feature_flags::ProviderState {
        pplx_space_feature_flags::ProviderState::Ready
    }

    fn bool_value(&self, _: &str, _: &str, _: &Attributes) -> Result<bool, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn integer_value(&self, _: &str, _: &str, _: &Attributes) -> Result<i64, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn float_value(&self, _: &str, _: &str, _: &Attributes) -> Result<f64, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn string_value(&self, _: &str, _: &str, _: &Attributes) -> Result<String, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn json_value(
        &self,
        flag_key: &str,
        subject_key: &str,
        attributes: &Attributes,
    ) -> Result<serde_json::Value, Unresolved> {
        assert_eq!(flag_key, SPACE_API_SANDBOX_SIZES_FLAG.key());
        assert_eq!(subject_key, "space-cluster");
        match attributes.get("cluster_id") {
            Some(AttributeValue::String(cluster)) if cluster == "cluster-a" => {
                Ok(example_catalog())
            }
            _ => Ok(json!({})),
        }
    }
}

#[test]
fn the_catalog_is_targeted_by_cluster_id() {
    let flags = FeatureFlagClient::from_provider(OneClusterCatalog);
    let cluster = |id: &str| pplx_space_cluster_id::ClusterId::parse(id).unwrap();

    assert_eq!(
        SandboxSizeCatalog::from_flags_for_cluster(&flags, Some(&cluster("cluster-a")))
            .resolve("m"),
        Ok(shape(4, 16384, None))
    );
    for other in [Some(cluster("cluster-b")), None] {
        assert_eq!(
            SandboxSizeCatalog::from_flags_for_cluster(&flags, other.as_ref()).resolve("m"),
            Err(SandboxSizeError::Disabled),
            "{other:?}"
        );
    }
}
