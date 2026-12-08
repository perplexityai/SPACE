use super::*;

// The deterministic UUID derivation is wire-format for every
// template-as-parent send stream — pin the bytes so a refactor that
// accidentally bumps the namespace, changes the name format, or
// swaps to v3/v4 will fail the build instead of silently invalidating
// every prior stream.
#[test]
fn deterministic_uuid_for_seed_is_pinned() {
    let got = deterministic_template_received_uuid(
        "seed",
        "sha256:6dfaca783bd73dbb42fe5833b46e575a7c9555e56801e79cda7f01f573f2ebb1",
    );
    assert_eq!(
        got.to_string(),
        "7c824a00-83ad-518d-a954-053fab95bc5c",
        "if this assert fires, every existing template subvolume's \
             received_uuid is invalidated — DO NOT regenerate the pin without \
             a coordinated migration plan"
    );
}

/// A build in an environment's cache partition is stamped from its directory
/// name, `{content_hash}@{environment}`. Every node that installs it has to
/// arrive at the same bytes, as for the legacy pin above.
#[test]
fn deterministic_uuid_for_a_partitioned_build_is_pinned() {
    let got = deterministic_template_received_uuid(
        "seed",
        &format!(
            "sha256:6dfaca783bd73dbb42fe5833b46e575a7c9555e56801e79cda7f01f573f2ebb1@sha256:{}",
            "09".repeat(32)
        ),
    );
    assert_eq!(got.to_string(), "19f18f52-6ca4-5e7f-93bf-e4ba9d8a2118");
}

#[test]
fn deterministic_uuid_differs_per_content_hash() {
    let a = deterministic_template_received_uuid("seed", "sha256:aaaa");
    let b = deterministic_template_received_uuid("seed", "sha256:bbbb");
    assert_ne!(a, b, "different content_hash must produce different UUIDs");
}

#[test]
fn deterministic_uuid_differs_per_template_name() {
    let a = deterministic_template_received_uuid("seed", "sha256:abcd");
    let b = deterministic_template_received_uuid("app-runtime", "sha256:abcd");
    assert_ne!(a, b, "different template name must produce different UUIDs");
}

#[test]
fn deterministic_uuid_is_stable_across_calls() {
    let a = deterministic_template_received_uuid("seed", "sha256:abcd");
    let b = deterministic_template_received_uuid("seed", "sha256:abcd");
    assert_eq!(a, b, "same inputs must produce the same UUID");
}

#[test]
fn deterministic_uuid_is_v5() {
    let id = deterministic_template_received_uuid("seed", "sha256:abcd");
    assert_eq!(
        id.get_version_num(),
        5,
        "deterministic UUID must be v5 (SHA-1 of namespace || name)"
    );
}
