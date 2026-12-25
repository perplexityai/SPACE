use super::*;
use pplx_space_content_digest::Digest;
use pplx_space_template_model::TemplateName;

fn fixture_hash() -> ContentHash {
    ContentHash::new(Digest::sha256([0xab; 32]))
}

#[test]
fn key_layout_matches_on_disk_cache() {
    let template = TemplateName::parse("seed").unwrap();
    let hash = fixture_hash();
    assert_eq!(
        template_object_key("", &template, hash, TemplateArtifact::RootfsZstd),
        "templates/seed/sha256:abababababababababababababababababababababababababababababababab/rootfs.ext4.zst",
    );
    assert_eq!(
        template_object_key("", &template, hash, TemplateArtifact::Metadata),
        "templates/seed/sha256:abababababababababababababababababababababababababababababababab/metadata.json",
    );
    assert_eq!(
        template_object_key("", &template, hash, TemplateArtifact::Manifest),
        "templates/seed/sha256:abababababababababababababababababababababababababababababababab/manifest.json",
    );
}

#[test]
fn key_prefix_is_joined_with_single_slash() {
    let template = TemplateName::parse("seed").unwrap();
    let hash = fixture_hash();
    for prefix in ["clusters/abc", "/clusters/abc/", "clusters/abc/"] {
        let key = template_object_key(prefix, &template, hash, TemplateArtifact::RootfsZstd);
        assert!(
            key.starts_with("clusters/abc/templates/seed/sha256:"),
            "prefix={prefix} key={key}",
        );
        assert!(!key.contains("//"), "prefix={prefix} key={key}");
    }
}

/// Non-vacuous by construction: it enumerates the enum rather than a
/// hand-written copy of the constant, so a fourth `TemplateArtifact` fails
/// this test until it is either published or deliberately excluded here.
#[test]
fn every_template_artifact_is_published() {
    let published = TemplateArtifact::PUBLISHED;
    for artifact in [
        TemplateArtifact::RootfsZstd,
        TemplateArtifact::Metadata,
        TemplateArtifact::Manifest,
    ] {
        assert!(
            published.contains(&artifact),
            "{artifact:?} is not in TemplateArtifact::PUBLISHED; a publisher that \
                 iterates the constant would silently reproduce an incomplete build",
        );
    }
    assert_eq!(published.len(), 3, "PUBLISHED gained or lost an entry");
}

/// The manifest describes the other artifacts, so it must be written after
/// them — see the constant's own docs.
#[test]
fn the_manifest_is_published_last() {
    assert_eq!(
        TemplateArtifact::PUBLISHED.last(),
        Some(&TemplateArtifact::Manifest),
    );
}

#[test]
fn template_prefix_is_the_key_without_the_file_name() {
    let template = TemplateName::parse("seed").unwrap();
    let hash = fixture_hash();
    for prefix in ["", "clusters/abc", "/clusters/abc/"] {
        let dir = template_object_prefix(prefix, &template, hash);
        assert!(!dir.ends_with('/'), "prefix={prefix} dir={dir}");
        for artifact in [
            TemplateArtifact::RootfsZstd,
            TemplateArtifact::Metadata,
            TemplateArtifact::Manifest,
        ] {
            assert_eq!(
                template_object_key(prefix, &template, hash, artifact),
                format!("{dir}/{}", artifact.file_name()),
                "prefix={prefix} artifact={artifact:?}",
            );
        }
    }
}

/// The durable URI shape for S3-backed template releases.
/// Pinned as text because the value is durable state read back by
/// template-manager, not something a producer may re-spell at will.
#[test]
fn storage_uri_renders_real_s3_without_endpoint_or_path_style() {
    let template = TemplateName::parse("seed").unwrap();
    let uri = StorageUri {
        bucket: "example-template-artifacts".to_string(),
        key_prefix: template_object_prefix("", &template, fixture_hash()),
        region: "us-east-1".to_string(),
        endpoint: None,
        path_style: false,
    };

    assert_eq!(
        uri.to_string(),
        "s3://example-template-artifacts/templates/seed/sha256:abababababababababababababababababababababababababababababababab?region=us-east-1",
    );
}

#[test]
fn snapshot_key_layout_uses_named_artifacts() {
    let id = "01234567-89ab-7def-8123-456789abcdef";
    let snap = "019253ab-cdef-7000-8123-000000000001";
    let shard = snapshot_shard(id);
    assert_eq!(
        snapshot_object_key("", id, snap, SnapshotArtifact::Rootfs),
        format!("suspend_snapshots/{shard:02x}/{id}/{snap}/rootfs"),
    );
    assert_eq!(
        snapshot_object_key("", id, snap, SnapshotArtifact::Memory),
        format!("suspend_snapshots/{shard:02x}/{id}/{snap}/memfile"),
    );
    assert_eq!(
        snapshot_object_key("", id, snap, SnapshotArtifact::VmState),
        format!("suspend_snapshots/{shard:02x}/{id}/{snap}/binfile"),
    );
    assert_eq!(
        snapshot_object_key("", id, snap, SnapshotArtifact::Metadata),
        format!("suspend_snapshots/{shard:02x}/{id}/{snap}/metadata.json"),
    );
}

#[test]
fn snapshot_key_prefix_is_joined_with_single_slash() {
    let id = "abc123";
    let snap = "snap-1";
    let shard = snapshot_shard(id);
    let expected = format!("clusters/xyz/suspend_snapshots/{shard:02x}/{id}/{snap}/memfile");
    for prefix in ["clusters/xyz", "/clusters/xyz/", "clusters/xyz/"] {
        let key = snapshot_object_key(prefix, id, snap, SnapshotArtifact::Memory);
        assert_eq!(key, expected, "prefix={prefix}");
        assert!(!key.contains("//"), "prefix={prefix} key={key}");
    }
}

#[test]
fn snapshot_key_parser_round_trips_the_canonical_layout() {
    let id = "01234567-89ab-7def-8123-456789abcdef";
    let snap = "019253ab-cdef-7000-8123-000000000001";
    let key = snapshot_object_key("clusters/xyz", id, snap, SnapshotArtifact::RootfsBtrfsSend);

    assert_eq!(
        parse_snapshot_object_key(&key),
        Some(SnapshotObjectKeyParts {
            sandbox_id: id,
            snapshot_id: snap,
            file_name: SnapshotArtifact::RootfsBtrfsSend.file_name(),
        })
    );

    let wrong_shard = key.replacen(&format!("/{:02x}/", snapshot_shard(id)), "/ff/", 1);
    assert_eq!(parse_snapshot_object_key(&wrong_shard), None);
    assert_eq!(parse_snapshot_object_key(&format!("{key}/extra")), None);
}

#[test]
fn a_snapshot_attempt_and_what_is_below_it_are_inside_the_snapshot_tree() {
    let sandbox = "019e3e2d-7038-7c40-b8fa-b226d6a702c3";
    let snapshot = "019e3e2e-1111-7222-8333-444455556666";
    for start in ["", "clusters/c", "/clusters/c/"] {
        let attempt = snapshot_attempt_key_prefix(start, sandbox, snapshot);
        assert!(is_inside_snapshot_tree(&attempt), "{attempt}");
        // A copy for a fork lives below the attempt it was copied from.
        let fork = format!("{attempt}/fork/{sandbox}/019e3e2f-aaaa-7bbb-8ccc-ddddeeeeffff");
        assert!(is_inside_snapshot_tree(&fork), "{fork}");
        let file = snapshot_object_key(start, sandbox, snapshot, SnapshotArtifact::Memory);
        assert!(is_inside_snapshot_tree(&file), "{file}");
    }
    for inside in [
        // The literal form, so that a change of the segment name or of the
        // shard fails here. 0x27 is the shard of this sandbox.
        "clusters/c/suspend_snapshots/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap",
        "suspend_snapshots/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap/",
        "suspend_snapshots//27//019e3e2d-7038-7c40-b8fa-b226d6a702c3//snap",
        // An attempt that was written before the shard, and a fork copy
        // below it.
        "clusters/c/suspend_snapshots/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap",
        "suspend_snapshots/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap/fork/other/snap-2",
        // A first segment that is not two hex digits is a sandbox.
        "suspend_snapshots/2g/snap",
        "suspend_snapshots/abc/snap",
        "suspend_snapshots/a/snap",
        // Only the last segment of the tree counts.
        "suspend_snapshots/27/suspend_snapshots/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap",
    ] {
        assert!(is_inside_snapshot_tree(inside), "{inside:?}");
    }
}

#[test]
fn a_prefix_that_does_not_name_one_snapshot_attempt_is_outside() {
    for outside in [
        "",
        "/",
        "clusters/c",
        // The tree itself and one shard of it.
        "suspend_snapshots",
        "clusters/c/suspend_snapshots",
        "clusters/c/suspend_snapshots/",
        "clusters/c/suspend_snapshots/27",
        "clusters/c/suspend_snapshots/27/",
        "clusters/c/suspend_snapshots//27",
        // The directory of one sandbox: it holds every attempt of the
        // sandbox. With its shard, and in the layout before the shard.
        "clusters/c/suspend_snapshots/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3",
        "clusters/c/suspend_snapshots/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/",
        "clusters/c/suspend_snapshots/019e3e2d-7038-7c40-b8fa-b226d6a702c3",
        // Two hex digits are always a shard. One that is not the shard of
        // the sandbox is refused, and is not read as a sandbox of the
        // layout before the shard.
        "clusters/c/suspend_snapshots/28/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap",
        "clusters/c/suspend_snapshots/28/019e3e2d-7038-7c40-b8fa-b226d6a702c3",
        "clusters/c/suspend_snapshots/aa/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap",
        "clusters/c/suspend_snapshots/AA/019e3e2d-7038-7c40-b8fa-b226d6a702c3",
        // The shard of the attempt (0x09) in place of the sandbox's.
        "suspend_snapshots/09/019e3e2d-7038-7c40-b8fa-b226d6a702c3/019e3e2e-1111-7222-8333-444455556666",
        // The last segment of the tree counts, not the first.
        "suspend_snapshots/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/suspend_snapshots",
        "suspend_snapshots/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/suspend_snapshots/27",
        "suspend_snapshots/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap/suspend_snapshots/other",
        // A sibling tree, with each of its parents.
        "clusters/c/volumes",
        "clusters/c/volumes/6f1c2b9e-3d4a-4c5b-8e7f-90a1b2c3d4e5",
        "clusters/c/volumes/6f1c2b9e-3d4a-4c5b-8e7f-90a1b2c3d4e5/31",
        "clusters/c/volumes/6f1c2b9e-3d4a-4c5b-8e7f-90a1b2c3d4e5/31/01234567-89ab-7def-8123-456789abcdef/layers",
        "clusters/c/templates/seed/sha256:abab",
        // The name of the tree inside a longer segment, or in other letters.
        "clusters/c/suspend_snapshots_old/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap",
        "clusters/c/my_suspend_snapshots/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap",
        "clusters/c/Suspend_Snapshots/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap",
        "clusters/c/suspend_snapshot/27/019e3e2d-7038-7c40-b8fa-b226d6a702c3/snap",
    ] {
        assert!(!is_inside_snapshot_tree(outside), "{outside:?}");
    }
}

#[test]
fn the_shard_of_a_snapshot_attempt_is_the_lower_case_shard_of_its_sandbox() {
    // The second shard has a letter, so that its case can differ.
    for (sandbox, own) in [
        ("019e3e2d-7038-7c40-b8fa-b226d6a702c3", 0x27),
        ("sandbox-1", 0x2e),
    ] {
        assert_eq!(snapshot_shard(sandbox), own, "{sandbox}");
        for shard in 0..=u8::MAX {
            let lower = format!("suspend_snapshots/{shard:02x}/{sandbox}/snap");
            assert_eq!(is_inside_snapshot_tree(&lower), shard == own, "{lower}");
            let upper = format!("suspend_snapshots/{shard:02X}/{sandbox}/snap");
            assert_eq!(
                is_inside_snapshot_tree(&upper),
                shard == own && upper == lower,
                "{upper}"
            );
            // Without an attempt no shard is enough.
            let no_attempt = format!("suspend_snapshots/{shard:02x}/{sandbox}");
            assert!(!is_inside_snapshot_tree(&no_attempt), "{no_attempt}");
        }
    }
}

#[test]
fn snapshot_keys_for_distinct_attempts_never_collide() {
    // Two attempts on the same sandbox land under distinct nested
    // directories, so the second never overwrites the first at the byte
    // level. This is the structural invariant the immutable-snapshot
    // design relies on for the read-during-upload race.
    let id = "019253ab-cdef-7000-8123-000000000000";
    let snap_a = "019253ab-cdef-7000-8123-000000000001";
    let snap_b = "019253ab-cdef-7000-8123-000000000002";
    for artifact in [
        SnapshotArtifact::Rootfs,
        SnapshotArtifact::Memory,
        SnapshotArtifact::VmState,
        SnapshotArtifact::Metadata,
    ] {
        let key_a = snapshot_object_key("", id, snap_a, artifact);
        let key_b = snapshot_object_key("", id, snap_b, artifact);
        assert_ne!(key_a, key_b);
    }
}

#[test]
fn snapshot_shard_is_in_range_and_distributes_uuid_ids() {
    // All shards must be < SNAPSHOT_SHARD_COUNT.
    for i in 0..1024 {
        let id = format!("019e3e2d-7038-7c40-b8fa-{i:012x}");
        assert!((snapshot_shard(&id) as u32) < SNAPSHOT_SHARD_COUNT);
    }

    // Uniform-enough: across 4096 synthetic UUIDv7-shaped ids the
    // hottest shard should not exceed 3× the mean. This catches
    // hashing accidents (e.g. only-the-first-byte sensitivity) while
    // staying well above the natural variance of FNV-1a.
    let mut counts = [0u32; SNAPSHOT_SHARD_COUNT as usize];
    for i in 0..4096_u32 {
        let id = format!("019e3e2d-7038-7c40-b8fa-{i:012x}");
        counts[snapshot_shard(&id) as usize] += 1;
    }
    let mean = 4096 / SNAPSHOT_SHARD_COUNT;
    let max = counts.iter().copied().max().unwrap();
    assert!(max < mean * 3, "shard distribution skewed: {counts:?}");
}

#[test]
fn snapshot_shard_handles_short_ids() {
    // Non-UUID identifiers used in tests and CLI examples must still
    // hash; the fn is total over arbitrary strings.
    assert!((snapshot_shard("sbx-1") as u32) < SNAPSHOT_SHARD_COUNT);
    assert!((snapshot_shard("") as u32) < SNAPSHOT_SHARD_COUNT);
    // Deterministic across calls.
    assert_eq!(snapshot_shard("hello"), snapshot_shard("hello"));
}

#[test]
fn twin_metadata_key_is_beside_the_shared_one_and_round_trips() {
    use pplx_space_execution_spec::EnvironmentReference;
    let template = TemplateName::parse("seed").unwrap();
    let hash = fixture_hash();
    let environment = EnvironmentReference::new(Digest::sha256([0xcd; 32]));
    let shared = template_object_key("p/", &template, hash, TemplateArtifact::Metadata);
    let twin = template_environment_metadata_key("p/", &template, hash, environment);
    assert_eq!(
        twin,
        "p/templates/seed/sha256:abababababababababababababababababababababababababababababababab/environments/sha256:cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd/metadata.json",
    );
    assert_ne!(twin, shared);

    let relative = template_environment_metadata_relative_key(environment);
    assert_eq!(
        template_environment_metadata_environment(&relative),
        Some(environment)
    );
    assert_eq!(
        template_metadata_relative_keys(Some(environment)),
        vec![relative.clone(), "metadata.json".to_string()]
    );
    assert_eq!(
        template_metadata_relative_keys(None),
        vec!["metadata.json".to_string()]
    );

    for other in [
        "metadata.json".to_string(),
        relative.replace("metadata.json", "manifest.json"),
        format!("{relative}/extra"),
        format!("/{relative}"),
        relative.replace("environments/", "environment/"),
        relative.replace("sha256:", ""),
        relative.replace("cdcd", "CDCD"),
        relative.replace("sha256:", "SHA256:"),
        "environments/not-a-digest/metadata.json".to_string(),
    ] {
        assert_eq!(
            template_environment_metadata_environment(&other),
            None,
            "{other}"
        );
    }
}
