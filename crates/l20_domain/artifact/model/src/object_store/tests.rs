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

const LAYER_ORG: &str = "6f1c2b9e-3d4a-4c5b-8e7f-90a1b2c3d4e5";
const LAYER_VOLUME: &str = "01234567-89ab-7def-8123-456789abcdef";
const LAYER_ID: &str = "019e3e2d-7038-7c40-b8fa-b226d6a702c3";
const LAYER_KEY: &str = "volumes/6f1c2b9e-3d4a-4c5b-8e7f-90a1b2c3d4e5/31/01234567-89ab-7def-8123-456789abcdef/layers/019e3e2d-7038-7c40-b8fa-b226d6a702c3";

fn id(text: &str) -> Uuid {
    Uuid::try_parse(text).unwrap()
}

/// The key of three UUIDs, each one wrapped in the type of its place.
fn layer_key_of(key_prefix: &str, org: Uuid, volume: Uuid, layer: Uuid) -> String {
    volume_layer_object_key(
        key_prefix,
        OrgId::from_uuid(org),
        VolumeId::from_uuid(volume),
        VolumeLayerId::from_uuid(layer),
    )
}

fn fixture_layer_key(key_prefix: &str) -> String {
    layer_key_of(key_prefix, id(LAYER_ORG), id(LAYER_VOLUME), id(LAYER_ID))
}

/// Identifiers from a fixed seed (SplitMix64), so a failure names the same
/// values on each run.
struct Ids(u64);

impl Ids {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn next_id(&mut self) -> Uuid {
        Uuid::from_u64_pair(self.next_u64(), self.next_u64())
    }

    fn next_ids(&mut self) -> (OrgId, VolumeId, VolumeLayerId) {
        (
            OrgId::from_uuid(self.next_id()),
            VolumeId::from_uuid(self.next_id()),
            VolumeLayerId::from_uuid(self.next_id()),
        )
    }
}

#[test]
fn volume_layer_identifiers_keep_the_uuid_and_write_the_form_of_the_key() {
    let upper = LAYER_VOLUME.to_uppercase();
    let volume_id = VolumeId::from_uuid(id(&upper));
    assert_eq!(volume_id.as_uuid(), id(LAYER_VOLUME));
    assert_eq!(volume_id.to_string(), LAYER_VOLUME);
    assert_eq!(
        format!("{volume_id:?}"),
        format!("VolumeId({LAYER_VOLUME})")
    );
    assert_eq!(volume_id, VolumeId::from_uuid(id(LAYER_VOLUME)));
    assert_ne!(volume_id, VolumeId::from_uuid(id(LAYER_ID)));

    let upper = LAYER_ID.to_uppercase();
    let layer_id = VolumeLayerId::from_uuid(id(&upper));
    assert_eq!(layer_id.as_uuid(), id(LAYER_ID));
    assert_eq!(layer_id.to_string(), LAYER_ID);
    assert_eq!(
        format!("{layer_id:?}"),
        format!("VolumeLayerId({LAYER_ID})")
    );
    assert_eq!(layer_id, VolumeLayerId::from_uuid(id(LAYER_ID)));
    assert_ne!(layer_id, VolumeLayerId::from_uuid(id(LAYER_VOLUME)));

    // The written forms are the segments of the key, and the organization
    // is written in the same form.
    let org_id = OrgId::from_uuid(id(LAYER_ORG));
    assert_eq!(
        volume_layer_object_key("", org_id, volume_id, layer_id),
        format!("volumes/{org_id}/31/{volume_id}/layers/{layer_id}"),
    );
}

#[test]
fn volume_layer_key_layout_is_org_shard_volume_layer() {
    // The whole key is written out, shard included, so a change of the
    // layout or of the shard function fails here and not only in a compare
    // of the function with itself.
    assert_eq!(fixture_layer_key(""), LAYER_KEY);
    assert_eq!(
        layer_key_of(
            "",
            id("019e3e2d-7038-7c40-b8fa-b226d6a702c3"),
            id("6f1c2b9e-3d4a-4c5b-8e7f-90a1b2c3d4e5"),
            id("01234567-89ab-7def-8123-456789abcdef"),
        ),
        "volumes/019e3e2d-7038-7c40-b8fa-b226d6a702c3/08/6f1c2b9e-3d4a-4c5b-8e7f-90a1b2c3d4e5/layers/01234567-89ab-7def-8123-456789abcdef",
    );
}

#[test]
fn volume_layer_key_prefix_is_joined_with_single_slash() {
    let expected = format!("clusters/xyz/{LAYER_KEY}");
    for prefix in [
        "clusters/xyz",
        "/clusters/xyz/",
        "clusters/xyz/",
        "//clusters/xyz",
    ] {
        assert_eq!(fixture_layer_key(prefix), expected, "prefix={prefix}");
    }
    for prefix in ["", "/", "//"] {
        assert_eq!(fixture_layer_key(prefix), LAYER_KEY, "prefix={prefix:?}");
    }
}

#[test]
fn volume_layer_key_writes_an_identifier_in_one_form() {
    // An identifier that was read from text in another form gives the same
    // key as the hyphenated lowercase form.
    for (org, volume, layer) in [
        (
            LAYER_ORG.to_uppercase(),
            LAYER_VOLUME.to_uppercase(),
            LAYER_ID.to_uppercase(),
        ),
        (
            LAYER_ORG.replace('-', ""),
            LAYER_VOLUME.replace('-', ""),
            LAYER_ID.replace('-', ""),
        ),
        (
            format!("{{{LAYER_ORG}}}"),
            format!("urn:uuid:{LAYER_VOLUME}"),
            format!("{{{LAYER_ID}}}"),
        ),
    ] {
        assert_eq!(
            layer_key_of("", id(&org), id(&volume), id(&layer)),
            LAYER_KEY,
        );
    }
}

#[test]
fn volume_layer_shard_is_the_snapshot_shard_of_the_volume_alone() {
    let mut ids = Ids(1);
    let mut seen = [false; SNAPSHOT_SHARD_COUNT as usize];
    for _ in 0..2_000 {
        let (org_id, volume_id, layer_id) = ids.next_ids();
        let key = volume_layer_object_key("", org_id, volume_id, layer_id);
        let shard = snapshot_shard(&volume_id.to_string());
        assert_eq!(
            key,
            format!("volumes/{org_id}/{shard:02x}/{volume_id}/layers/{layer_id}"),
        );
        seen[usize::from(shard)] = true;

        // Another organization and another layer keep the shard of the
        // volume.
        let (other_org, _, other_layer) = ids.next_ids();
        let other = volume_layer_object_key("", other_org, volume_id, other_layer);
        assert_eq!(other.split('/').nth(2), key.split('/').nth(2));
    }
    // 2,000 volumes reach each of the 64 shards.
    assert!(seen.iter().all(|shard| *shard), "{seen:?}");
}

#[test]
fn volume_layer_keys_of_distinct_identifiers_never_collide() {
    let mut ids = Ids(2);
    let mut keys = std::collections::HashSet::new();
    for _ in 0..500 {
        let (org, volume, layer) = (ids.next_id(), ids.next_id(), ids.next_id());
        let other = ids.next_id();
        // The four keys differ in one UUID each; a key with two UUIDs in
        // each other's place is one more. The types stop such a call, so
        // the UUIDs are wrapped here in the type of the place they take.
        for key in [
            layer_key_of("", org, volume, layer),
            layer_key_of("", other, volume, layer),
            layer_key_of("", org, other, layer),
            layer_key_of("", org, volume, other),
            layer_key_of("", volume, org, layer),
            layer_key_of("", org, layer, volume),
            layer_key_of("", layer, volume, org),
        ] {
            assert!(keys.insert(key.clone()), "{key} was made twice");
        }
    }
    assert_eq!(keys.len(), 3_500);
}

#[test]
fn volume_layer_key_parser_round_trips_each_key() {
    let mut ids = Ids(3);
    for round in 0..2_000 {
        let (org_id, volume_id, layer_id) = ids.next_ids();
        let (given, key_prefix) = [
            ("", ""),
            ("p", "p"),
            ("/clusters/xyz/", "clusters/xyz"),
            ("a//b", "a//b"),
            ("volumes", "volumes"),
        ][round % 5];
        let key = volume_layer_object_key(given, org_id, volume_id, layer_id);
        let parts = parse_volume_layer_object_key(&key);
        assert_eq!(
            parts,
            Some(VolumeLayerKeyParts {
                key_prefix,
                org_id,
                volume_id,
                layer_id,
            }),
            "{key}",
        );
        let parts = parts.unwrap();
        assert_eq!(
            volume_layer_object_key(
                parts.key_prefix,
                parts.org_id,
                parts.volume_id,
                parts.layer_id
            ),
            key,
        );
    }
}

#[test]
fn volume_layer_key_parser_takes_a_key_under_a_prefix_that_holds_a_layer_key() {
    // The identifiers are those of the last five segments, also when the
    // prefix is itself a key of a layer.
    let org_id = OrgId::from_uuid(id(LAYER_VOLUME));
    let volume_id = VolumeId::from_uuid(id(LAYER_ID));
    let layer_id = VolumeLayerId::from_uuid(id(LAYER_ORG));
    let key = volume_layer_object_key(LAYER_KEY, org_id, volume_id, layer_id);
    assert_eq!(
        parse_volume_layer_object_key(&key),
        Some(VolumeLayerKeyParts {
            key_prefix: LAYER_KEY,
            org_id,
            volume_id,
            layer_id,
        }),
    );
}

#[test]
fn volume_layer_key_parser_refuses_each_other_shard() {
    assert!(parse_volume_layer_object_key(LAYER_KEY).is_some());
    let mut refused = 0;
    for shard in 0..=0xff_u32 {
        let key = LAYER_KEY.replacen("/31/", &format!("/{shard:02x}/"), 1);
        if shard == 0x31 {
            assert_eq!(key, LAYER_KEY);
            continue;
        }
        assert_eq!(parse_volume_layer_object_key(&key), None, "{key}");
        refused += 1;
    }
    assert_eq!(refused, 255);
    for shard in ["", "1", "031", "3 1", "0x31", "3l"] {
        let key = LAYER_KEY.replacen("/31/", &format!("/{shard}/"), 1);
        assert_ne!(key, LAYER_KEY);
        assert_eq!(parse_volume_layer_object_key(&key), None, "{key}");
    }
}

#[test]
fn volume_layer_key_parser_refuses_an_identifier_in_another_form() {
    for text in [LAYER_ORG, LAYER_VOLUME, LAYER_ID] {
        for other in [
            text.to_uppercase(),
            text.replacen('a', "A", 1),
            text.replace('-', ""),
            format!("{{{text}}}"),
            format!("urn:uuid:{text}"),
            format!(" {text}"),
            format!("{text} "),
            format!("{text}0"),
            text.chars().skip(1).collect(),
            text.replacen('-', "_", 1),
            text.replacen('0', "g", 1),
            String::new(),
        ] {
            let key = LAYER_KEY.replacen(text, &other, 1);
            assert_ne!(key, LAYER_KEY, "{other:?}");
            assert_eq!(parse_volume_layer_object_key(&key), None, "{key}");
        }
    }
}

#[test]
fn volume_layer_key_parser_refuses_a_key_of_another_shape() {
    for key in [
        String::new(),
        "/".to_string(),
        "volumes".to_string(),
        LAYER_ID.to_string(),
        // A slash or a segment too many.
        format!("/{LAYER_KEY}"),
        format!("//{LAYER_KEY}"),
        format!("p//{LAYER_KEY}"),
        format!("/p/{LAYER_KEY}"),
        format!("{LAYER_KEY}/"),
        format!("{LAYER_KEY}/extra"),
        format!("{LAYER_KEY}.index"),
        LAYER_KEY.replacen("/layers/", "/layers//", 1),
        LAYER_KEY.replacen("/layers/", "/layers/x/", 1),
        LAYER_KEY.replacen("/31/", "/31/31/", 1),
        // A segment too few.
        LAYER_KEY.replacen("volumes/", "", 1),
        LAYER_KEY.replacen("/31/", "/", 1),
        LAYER_KEY.replacen("/layers/", "/", 1),
        LAYER_KEY.replacen(&format!("/{LAYER_ID}"), "", 1),
        LAYER_KEY.replacen(&format!("{LAYER_ORG}/"), "", 1),
        // A segment with another name.
        LAYER_KEY.replacen("volumes/", "volume/", 1),
        LAYER_KEY.replacen("volumes/", "Volumes/", 1),
        LAYER_KEY.replacen("volumes/", "xvolumes/", 1),
        LAYER_KEY.replacen("volumes/", "suspend_snapshots/", 1),
        LAYER_KEY.replacen("/layers/", "/layer/", 1),
        LAYER_KEY.replacen("/layers/", "/LAYERS/", 1),
        LAYER_KEY.replacen("/layers/", "/layersx/", 1),
        // The organization and the volume in each other's place: the shard
        // is that of another identifier (0x08 is not 0x31).
        format!("volumes/{LAYER_VOLUME}/31/{LAYER_ORG}/layers/{LAYER_ID}"),
        LAYER_KEY.replace('/', "\\"),
        LAYER_KEY.to_uppercase(),
    ] {
        assert_ne!(key, LAYER_KEY);
        assert_eq!(parse_volume_layer_object_key(&key), None, "{key:?}");
    }
}

#[test]
fn volume_layer_key_is_not_a_snapshot_key_and_a_snapshot_key_is_no_layer_key() {
    assert_eq!(parse_snapshot_object_key(LAYER_KEY), None);
    let snapshot = snapshot_object_key("", LAYER_VOLUME, LAYER_ID, SnapshotArtifact::Memory);
    assert_eq!(parse_volume_layer_object_key(&snapshot), None);
}
