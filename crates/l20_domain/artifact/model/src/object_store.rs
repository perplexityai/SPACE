//! Object-key derivation and tunables for template and snapshot artifacts,
//! and the object keys of the stored layers of a volume.
//!
//! Builder/template-manager (templates) and sandbox-manager (snapshots) use
//! the helpers here so they agree on object keys without coordination. Keys
//! are a pure function of the artifact identifier plus an optional key
//! prefix; nothing about the key flows on the wire. The key of a volume's
//! stored layer has its layout here for the same reason: it is a pure
//! function of the identifiers of the organization, the volume and the
//! layer plus the key prefix ([`volume_layer_object_key`]).
//!
//! Also re-exports [`StorageUri`] from `pplx-space-storage-uri` — the
//! self-describing connection-string format used by
//! `ClusterApi.RegisterTemplateRelease` / `FindTemplateRelease`. The
//! cluster service validates inserts against this parser, so consumers
//! (template-manager, etc.) can decode every bit they need from the URI
//! alone, without object-store env vars.
//!
//! # Examples
//!
//! ```rust
//! # use pplx_space_artifact_model::*;
//! # use pplx_space_template_model::TemplateName;
//! # use pplx_space_content_digest::{ContentHash, Digest};
//! let template = TemplateName::parse("seed")?;
//! let hash = ContentHash::new(Digest::sha256([0xab; 32]));
//! let key = template_object_key("", &template, hash, TemplateArtifact::RootfsZstd);
//! assert!(key.starts_with("templates/seed/sha256:"));
//! assert!(key.ends_with("/rootfs.ext4.zst"));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::str::FromStr;

use pplx_space_accounts::OrgId;
use pplx_space_content_digest::ContentHash;
use pplx_space_template_model::TemplateName;
use uuid::Uuid;

/// Number of prefix shards under `suspend_snapshots/` in object storage.
///
/// S3 auto-partitions a bucket per key prefix and rate-limits each
/// partition independently (~3,500 PUT/s). A single shared prefix
/// (`suspend_snapshots/<sandbox_id>/`) throttles a node-wide drain into one
/// partition; sharding the prefix into `<shard>/<sandbox_id>/` lets S3 grant
/// each shard its own request budget, multiplying the per-second PUT
/// ceiling. 64 shards is comfortable headroom over the worst-case ~6.4K
/// parts a single 400-sandbox node-drain produces.
pub const SNAPSHOT_SHARD_COUNT: u32 = 64;
const SUSPEND_SNAPSHOT_KEY_SEGMENT: &str = "suspend_snapshots";

/// Returns the prefix shard for a sandbox's suspend-snapshot artifacts.
///
/// Deterministic and stable across Rust versions: the FNV-1a 64-bit hash
/// is a published algorithm with fixed constants, so the shard a given
/// `sandbox_id` lands in never changes. That means the storage URI written
/// into `snapshot_storage_locations` is reconstructible from the
/// `sandbox_id` alone, which simplifies operator scripts that need to find
/// artifacts without going through cluster-api.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_artifact_model::{snapshot_shard, SNAPSHOT_SHARD_COUNT};
/// let s = snapshot_shard("019e3e2d-7038-7c40-b8fa-b226d6a702c3");
/// assert!((s as u32) < SNAPSHOT_SHARD_COUNT);
/// // Stable: same input always lands in the same shard.
/// assert_eq!(s, snapshot_shard("019e3e2d-7038-7c40-b8fa-b226d6a702c3"));
/// ```
pub fn snapshot_shard(sandbox_id: &str) -> u8 {
    // FNV-1a 64-bit. Constants are part of the published spec, so this is
    // version- and platform-stable.
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut h = OFFSET;
    for b in sandbox_id.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(PRIME);
    }
    (h % u64::from(SNAPSHOT_SHARD_COUNT)) as u8
}

/// Identifies one artifact of a template build.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum TemplateArtifact {
    /// zstd-compressed root filesystem transfer artifact (`rootfs.ext4.zst`).
    RootfsZstd,
    /// Builder-emitted metadata document (`metadata.json`).
    Metadata,
    /// Template-manager manifest document (`manifest.json`).
    Manifest,
}

impl TemplateArtifact {
    /// Every artifact a published build consists of, in an order safe to write
    /// them in.
    ///
    /// `Manifest` goes last because it is the only one that describes the
    /// others: a puller reads `manifest.json` first and then fetches exactly the
    /// files it declares, so a manifest that lands before its siblings names
    /// objects that are not there yet. Writing it last means a partially written
    /// build has no manifest at all, which every reader treats as "not present"
    /// rather than as a build it can act on.
    ///
    /// This is the set both the builder's upload and the deploy-phase
    /// template-publish copy work from, so gaining a fourth artifact is one
    /// edit rather than three.
    pub const PUBLISHED: [Self; 3] = [Self::Metadata, Self::RootfsZstd, Self::Manifest];

    /// Returns the file name component as it appears under the build directory.
    pub const fn file_name(self) -> &'static str {
        match self {
            Self::RootfsZstd => "rootfs.ext4.zst",
            Self::Metadata => "metadata.json",
            Self::Manifest => "manifest.json",
        }
    }
}

/// Returns the object-store key for one file of a template build.
///
/// The layout mirrors the on-node cache:
/// `<key_prefix>/templates/<template>/<content_hash>/<file>`. The key prefix is
/// joined verbatim — pass `""` to omit it. The function is total: validated
/// `TemplateName` and `ContentHash` values are guaranteed to produce a safe
/// path.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_artifact_model::*;
/// # use pplx_space_template_model::TemplateName;
/// # use pplx_space_content_digest::{ContentHash, Digest};
/// let template = TemplateName::parse("seed")?;
/// let hash = ContentHash::new(Digest::sha256([0xab; 32]));
/// let key = template_object_key("", &template, hash, TemplateArtifact::RootfsZstd);
/// assert_eq!(
///     key,
///     "templates/seed/sha256:abababababababababababababababababababababababababababababababab/rootfs.ext4.zst",
/// );
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn template_object_key(
    key_prefix: &str,
    template: &TemplateName,
    content_hash: ContentHash,
    artifact: TemplateArtifact,
) -> String {
    format!(
        "{prefix}/{file}",
        prefix = template_object_prefix(key_prefix, template, content_hash),
        file = artifact.file_name(),
    )
}

/// Returns the directory key holding every file of a template build —
/// [`template_object_key`] without the trailing file name, and never with a
/// trailing slash.
///
/// This is the value that goes into a [`StorageUri`]'s `key_prefix`: a release's
/// storage location addresses the build directory, and consumers append the
/// artifact file names themselves.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_artifact_model::*;
/// # use pplx_space_template_model::TemplateName;
/// # use pplx_space_content_digest::{ContentHash, Digest};
/// let template = TemplateName::parse("seed")?;
/// let hash = ContentHash::new(Digest::sha256([0xab; 32]));
/// let prefix = template_object_prefix("", &template, hash);
/// assert_eq!(
///     prefix,
///     "templates/seed/sha256:abababababababababababababababababababababababababababababababab",
/// );
/// assert_eq!(
///     template_object_key("", &template, hash, TemplateArtifact::Manifest),
///     format!("{prefix}/manifest.json"),
/// );
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn template_object_prefix(
    key_prefix: &str,
    template: &TemplateName,
    content_hash: ContentHash,
) -> String {
    let trimmed = key_prefix.trim_matches('/');
    let body = format!(
        "templates/{template}/{hash}",
        template = template.as_str(),
        hash = content_hash,
    );
    if trimmed.is_empty() {
        body
    } else {
        format!("{trimmed}/{body}")
    }
}

/// Directory, under a build's [`template_object_prefix`], holding the
/// per-environment metadata of the build's twins.
pub const TEMPLATE_ENVIRONMENTS_DIR: &str = "environments";

/// The build-relative keys of a release's `metadata.json`, in the order a
/// reader tries them: for a release bound to `environment`, its own
/// `environments/<environment>/metadata.json` first, then the shared one.
///
/// A twin of a release has the same template name and rootfs digest, and so
/// the same build directory and artifacts, but its own execution metadata,
/// bound to another environment. It's written under the environment key so
/// the original's shared `metadata.json` is never rewritten. A release whose
/// environment has no key of its own, such as every original, reads the
/// shared one. With no environment, only the shared key is read, as before
/// twins.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_artifact_model::*;
/// # use pplx_space_content_digest::Digest;
/// # use pplx_space_execution_spec::EnvironmentReference;
/// assert_eq!(template_metadata_relative_keys(None), vec!["metadata.json".to_string()]);
/// let environment = EnvironmentReference::new(Digest::sha256([0xcd; 32]));
/// assert_eq!(
///     template_metadata_relative_keys(Some(environment)),
///     vec![format!("environments/{environment}/metadata.json"), "metadata.json".to_string()],
/// );
/// ```
pub fn template_metadata_relative_keys(
    environment: Option<pplx_space_execution_spec::EnvironmentReference>,
) -> Vec<String> {
    let shared = TemplateArtifact::Metadata.file_name().to_string();
    match environment {
        Some(environment) => vec![
            template_environment_metadata_relative_key(environment),
            shared,
        ],
        None => vec![shared],
    }
}

/// The build-relative key of the `metadata.json` of a twin bound to
/// `environment`: `environments/<environment>/metadata.json`.
pub fn template_environment_metadata_relative_key(
    environment: pplx_space_execution_spec::EnvironmentReference,
) -> String {
    format!(
        "{TEMPLATE_ENVIRONMENTS_DIR}/{environment}/{file}",
        file = TemplateArtifact::Metadata.file_name(),
    )
}

/// The environment a build-relative key written by
/// [`template_environment_metadata_relative_key`] names; `None` for any other
/// key, including one whose environment segment isn't an environment
/// reference in its canonical spelling.
pub fn template_environment_metadata_environment(
    relative_key: &str,
) -> Option<pplx_space_execution_spec::EnvironmentReference> {
    let rest = relative_key
        .strip_prefix(TEMPLATE_ENVIRONMENTS_DIR)?
        .strip_prefix('/')?;
    let (environment, file) = rest.split_once('/')?;
    if file != TemplateArtifact::Metadata.file_name() {
        return None;
    }
    // The parser accepts only the canonical spelling, the one a writer
    // produces: lowercase hex of the exact length after a known algorithm.
    environment.parse().ok()
}

/// The object-store key of the `metadata.json` of a twin bound to
/// `environment`: [`template_object_prefix`] joined with
/// [`template_environment_metadata_relative_key`]. It names a twin's own
/// metadata; the original release's stays at
/// [`template_object_key`]`(.., TemplateArtifact::Metadata)`. Credential
/// Manager treats the key as part of the release, which is immutable once
/// published, and it refuses writes to it then: a twin, registered after its
/// original, needs its own write path. Readers exchange for it like any
/// release object.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_artifact_model::*;
/// # use pplx_space_content_digest::{ContentHash, Digest};
/// # use pplx_space_template_model::TemplateName;
/// # use pplx_space_execution_spec::EnvironmentReference;
/// let template = TemplateName::parse("seed")?;
/// let hash = ContentHash::new(Digest::sha256([0xab; 32]));
/// let environment = EnvironmentReference::new(Digest::sha256([0xcd; 32]));
/// assert_eq!(
///     template_environment_metadata_key("p", &template, hash, environment),
///     format!(
///         "{}/environments/{environment}/metadata.json",
///         template_object_prefix("p", &template, hash),
///     ),
/// );
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn template_environment_metadata_key(
    key_prefix: &str,
    template: &TemplateName,
    content_hash: ContentHash,
    environment: pplx_space_execution_spec::EnvironmentReference,
) -> String {
    format!(
        "{prefix}/{relative}",
        prefix = template_object_prefix(key_prefix, template, content_hash),
        relative = template_environment_metadata_relative_key(environment),
    )
}

/// Identifies one artifact of a Firecracker microVM snapshot.
///
/// The rootfs slot has two distinct shapes today:
///
/// - [`Rootfs`](Self::Rootfs) — the historical full-image artifact
///   (`rootfs` on the wire, copied directly from the post-FC-freeze
///   `rootfs.ext4` file). The restore path for this format must remain
///   compatible with previously uploaded snapshots.
/// - [`RootfsBtrfsSend`](Self::RootfsBtrfsSend) — a `btrfs send -p
///   <template_subvol> <instance_ro_snap>` stream
///   (`rootfs.btrfs-send` on the wire). Restores by piping the
///   downloaded stream through `btrfs receive` into a subvolume
///   snapshot of the local template. Per-request opt-in via
///   `SuspendSnapshotFormat::BtrfsSend`.
///
/// A given snapshot upload has *exactly one* of the two rootfs
/// variants in its artifact set — never both — selected by the codec
/// the caller asked for at suspend time and recorded on the sidecar
/// as `rootfs_diff_format`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
pub enum SnapshotArtifact {
    /// Full root filesystem image (`rootfs`).
    Rootfs,
    /// Incremental `btrfs send -p` stream (`rootfs.btrfs-send`).
    RootfsBtrfsSend,
    /// Guest memory snapshot (`memfile`).
    Memory,
    /// Firecracker VM state — CPU registers and device state (`binfile`).
    VmState,
    /// BYOK encrypted snapshot volume (`snapshot.luks`): a sealed
    /// btrfs(compress-force=zstd)-over-LUKS2 image holding *both* the
    /// Firecracker vmstate and the guest memory file, compressed-then-encrypted
    /// at t0. Replaces the separate [`Memory`](Self::Memory) +
    /// [`VmState`](Self::VmState) artifacts for an encrypted suspend.
    EncryptedSnapshotVolume,
    /// BYOK encrypted rootfs delta (`cow.luks`): the dm-crypt COW backing file
    /// holding every guest write since template clone, already a LUKS2
    /// container. Replaces the plaintext rootfs artifact for an encrypted
    /// suspend; restore re-attaches it under the dm-snapshot origin.
    EncryptedRootfsCow,
    /// Optional snapshot metadata document (`metadata.json`).
    Metadata,
}

impl SnapshotArtifact {
    /// Returns the file name component as it appears under the snapshot
    /// directory. Parsing reverses it.
    ///
    /// ```rust
    /// # use pplx_space_artifact_model::SnapshotArtifact;
    /// let artifact: SnapshotArtifact = "rootfs.btrfs-send".parse()?;
    /// assert_eq!(artifact.file_name(), "rootfs.btrfs-send");
    /// assert!("../rootfs".parse::<SnapshotArtifact>().is_err());
    /// # Ok::<(), pplx_space_artifact_model::SnapshotArtifactParseError>(())
    /// ```
    pub const fn file_name(self) -> &'static str {
        match self {
            Self::Rootfs => "rootfs",
            Self::RootfsBtrfsSend => "rootfs.btrfs-send",
            Self::Memory => "memfile",
            Self::VmState => "binfile",
            Self::EncryptedSnapshotVolume => "snapshot.luks",
            Self::EncryptedRootfsCow => "cow.luks",
            Self::Metadata => "metadata.json",
        }
    }
}

impl std::fmt::Display for SnapshotArtifact {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.file_name())
    }
}

/// Error returned when a string is not a snapshot artifact file name.
#[derive(Debug, Clone, Eq, PartialEq, thiserror::Error)]
#[error("unknown snapshot artifact file name: {0:?}")]
pub struct SnapshotArtifactParseError(String);

impl FromStr for SnapshotArtifact {
    type Err = SnapshotArtifactParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "rootfs" => Ok(Self::Rootfs),
            "rootfs.btrfs-send" => Ok(Self::RootfsBtrfsSend),
            "memfile" => Ok(Self::Memory),
            "binfile" => Ok(Self::VmState),
            "snapshot.luks" => Ok(Self::EncryptedSnapshotVolume),
            "cow.luks" => Ok(Self::EncryptedRootfsCow),
            "metadata.json" => Ok(Self::Metadata),
            other => Err(SnapshotArtifactParseError(other.to_owned())),
        }
    }
}

/// Returns the object-store key for one artifact of a sandbox suspend
/// snapshot.
///
/// Layout: `<key_prefix>/suspend_snapshots/<shard>/<sandbox_id>/<snapshot_id>/<file>`,
/// where `<shard>` is the two-hex-digit value from [`snapshot_shard`]. See
/// [`SNAPSHOT_SHARD_COUNT`] for the sharding rationale.
///
/// Every suspend attempt allocates a fresh `snapshot_id` (UUIDv7) and writes
/// its artifacts under that nested directory; suspends never share or
/// overwrite each other's bytes. Restore-side readers select the latest
/// `state='ready'` snapshot row and pull from the URI stored on that row, so
/// an in-flight upload is invisible until its row flips to `ready`.
///
/// The key prefix is joined verbatim — pass `""` to omit it. Inputs are taken
/// as strings; the caller is responsible for ensuring `sandbox_id` and
/// `snapshot_id` are valid identifiers (validated UUID newtypes at the
/// boundary) before calling.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_artifact_model::*;
/// let key = snapshot_object_key("", "abc123", "snap-1", SnapshotArtifact::Memory);
/// // The shard is a deterministic function of sandbox_id (not snapshot_id),
/// // so every attempt for a given sandbox lands in the same shard.
/// let expected_shard = snapshot_shard("abc123");
/// assert_eq!(
///     key,
///     format!("suspend_snapshots/{expected_shard:02x}/abc123/snap-1/memfile"),
/// );
/// ```
pub fn snapshot_object_key(
    key_prefix: &str,
    sandbox_id: &str,
    snapshot_id: &str,
    artifact: SnapshotArtifact,
) -> String {
    let body = format!(
        "{}/{file}",
        snapshot_attempt_key_prefix("", sandbox_id, snapshot_id),
        file = artifact.file_name()
    );
    let trimmed = key_prefix.trim_matches('/');
    if trimmed.is_empty() {
        body
    } else {
        format!("{trimmed}/{body}")
    }
}

/// Returns the object-key directory shared by every artifact in one immutable
/// suspend-snapshot attempt.
pub fn snapshot_attempt_key_prefix(
    key_prefix: &str,
    sandbox_id: &str,
    snapshot_id: &str,
) -> String {
    let shard = snapshot_shard(sandbox_id);
    let body = format!("{SUSPEND_SNAPSHOT_KEY_SEGMENT}/{shard:02x}/{sandbox_id}/{snapshot_id}");
    let trimmed = key_prefix.trim_matches('/');
    if trimmed.is_empty() {
        body
    } else {
        format!("{trimmed}/{body}")
    }
}

/// Says whether `key_prefix` is the directory of one suspend-snapshot attempt,
/// or a directory below one.
///
/// The segments after the last `suspend_snapshots` segment decide it. They
/// must start in one of two ways:
///
/// - `<shard>/<sandbox_id>/<snapshot_id>`, the layout that
///   [`snapshot_attempt_key_prefix`] writes. A first segment of two hex
///   digits is always read as a shard, and it must be the shard that
///   [`snapshot_shard`] gives for the sandbox.
/// - `<sandbox_id>/<snapshot_id>`, the layout of an attempt that was written
///   before the shard.
///
/// More segments may follow: the copy of a fork lives below the attempt it
/// was copied from. Every other prefix is outside: one with no
/// `suspend_snapshots` segment, the tree itself, one shard of it, and the
/// directory of one sandbox in either layout, which holds every attempt of
/// that sandbox. Empty segments do not count, and the identifiers are not
/// parsed.
///
/// A cleanup that deletes every object under a stored prefix asks this first.
/// A stored prefix that is wrong in shape then cannot reach the snapshots of
/// several attempts, or an object outside the snapshot tree. A prefix that
/// names the wrong attempt still passes.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_artifact_model::*;
/// let attempt = snapshot_attempt_key_prefix("clusters/c", "abc123", "snap-1");
/// assert!(is_inside_snapshot_tree(&attempt));
/// assert!(is_inside_snapshot_tree("clusters/c/suspend_snapshots/abc123/snap-1"));
/// // The directory of the sandbox holds all of its attempts.
/// let sandbox = attempt.strip_suffix("/snap-1").unwrap();
/// assert!(!is_inside_snapshot_tree(sandbox));
/// assert!(!is_inside_snapshot_tree("clusters/c/suspend_snapshots/abc123"));
/// assert!(!is_inside_snapshot_tree("clusters/c/suspend_snapshots"));
/// assert!(!is_inside_snapshot_tree("clusters/c/templates/seed"));
/// ```
pub fn is_inside_snapshot_tree(key_prefix: &str) -> bool {
    let segments: Vec<_> = key_prefix
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    let Some(marker) = segments
        .iter()
        .rposition(|segment| *segment == SUSPEND_SNAPSHOT_KEY_SEGMENT)
    else {
        return false;
    };
    match segments.get(marker + 1..) {
        Some([shard, sandbox_id, _snapshot_id, ..]) if is_shard_segment(shard) => {
            *shard == format!("{:02x}", snapshot_shard(sandbox_id))
        }
        Some([sandbox_id, _snapshot_id, ..]) => !is_shard_segment(sandbox_id),
        _ => false,
    }
}

/// Says whether `segment` has the form of a shard directory: two hex digits.
fn is_shard_segment(segment: &str) -> bool {
    segment.len() == 2 && segment.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// Borrowed components of an artifact key produced by
/// [`snapshot_object_key`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SnapshotObjectKeyParts<'a> {
    pub sandbox_id: &'a str,
    pub snapshot_id: &'a str,
    pub file_name: &'a str,
}

/// Recognizes the canonical suspend-snapshot artifact layout inside an
/// optional caller prefix. The shard is verified against the sandbox ID so a
/// merely similar path is not treated as an immutable attempt key.
pub fn parse_snapshot_object_key(object_key: &str) -> Option<SnapshotObjectKeyParts<'_>> {
    let segments: Vec<_> = object_key
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    let index = segments
        .iter()
        .rposition(|segment| *segment == SUSPEND_SNAPSHOT_KEY_SEGMENT)?;
    let [shard, sandbox_id, snapshot_id, file_name] = segments.get(index + 1..)? else {
        return None;
    };
    if *shard != format!("{:02x}", snapshot_shard(sandbox_id)) {
        return None;
    }
    Some(SnapshotObjectKeyParts {
        sandbox_id,
        snapshot_id,
        file_name,
    })
}

const VOLUME_KEY_SEGMENT: &str = "volumes";
const VOLUME_LAYER_KEY_SEGMENT: &str = "layers";

/// Identifier of a volume, as [`volume_layer_object_key`] writes it.
///
/// The organization, the volume and the layer are three UUIDs of one key.
/// Each has a type of its own ([`OrgId`], `VolumeId`, [`VolumeLayerId`]), so
/// a call that names two of them in each other's place does not compile.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_artifact_model::*;
/// # use uuid::Uuid;
/// let value = Uuid::try_parse("01234567-89AB-7DEF-8123-456789ABCDEF")?;
/// let volume_id = VolumeId::from_uuid(value);
/// assert_eq!(volume_id.as_uuid(), value);
/// assert_eq!(volume_id.to_string(), "01234567-89ab-7def-8123-456789abcdef");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct VolumeId(Uuid);

impl VolumeId {
    /// Wraps the UUID of a volume.
    pub const fn from_uuid(value: Uuid) -> Self {
        Self(value)
    }

    /// Returns the UUID of the volume.
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

/// Writes the hyphenated lowercase form, the form inside an object key.
impl std::fmt::Display for VolumeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.as_hyphenated())
    }
}

/// Identifier of one stored layer of a volume, as
/// [`volume_layer_object_key`] writes it. See [`VolumeId`] for why it is a
/// type of its own.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_artifact_model::*;
/// # use uuid::Uuid;
/// let value = Uuid::try_parse("019E3E2D-7038-7C40-B8FA-B226D6A702C3")?;
/// let layer_id = VolumeLayerId::from_uuid(value);
/// assert_eq!(layer_id.as_uuid(), value);
/// assert_eq!(layer_id.to_string(), "019e3e2d-7038-7c40-b8fa-b226d6a702c3");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct VolumeLayerId(Uuid);

impl VolumeLayerId {
    /// Wraps the UUID of a layer.
    pub const fn from_uuid(value: Uuid) -> Self {
        Self(value)
    }

    /// Returns the UUID of the layer.
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

/// Writes the hyphenated lowercase form, the form inside an object key.
impl std::fmt::Display for VolumeLayerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.as_hyphenated())
    }
}

/// Returns the object-store key of one stored layer of a volume.
///
/// Layout: `<key_prefix>/volumes/<org_id>/<shard>/<volume_id>/layers/<layer_id>`.
/// Each identifier is written in the hyphenated lowercase form, and `<shard>`
/// is the two-hex-digit value of [`snapshot_shard`] over that form of
/// `volume_id`, so each organization has its own [`SNAPSHOT_SHARD_COUNT`]
/// prefixes and a script can rebuild a key from the three identifiers alone.
///
/// - `org_id` comes first: one prefix holds the layers of one organization.
/// - `volume_id` is the volume that wrote the layer. A volume that was made
///   from another one reads that volume's layers under that volume's
///   identifier and writes its own layers under its own.
/// - `layer_id` names the layer. One key holds one layer, and the bytes
///   under a key do not change once they are written.
///
/// The key prefix is joined as [`snapshot_object_key`] joins it: slashes at
/// its two ends are dropped, and `""` gives a key with no prefix. The
/// function is total, as an identifier has one written form with no slash in
/// it, and distinct identifiers give distinct keys. The three identifiers
/// have three types, so a call with two of them in each other's place does
/// not compile.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_accounts::OrgId;
/// # use pplx_space_artifact_model::*;
/// # use uuid::Uuid;
/// let org_id = OrgId::from_uuid(Uuid::try_parse("6f1c2b9e-3d4a-4c5b-8e7f-90a1b2c3d4e5")?);
/// let volume_id =
///     VolumeId::from_uuid(Uuid::try_parse("01234567-89ab-7def-8123-456789abcdef")?);
/// let layer_id =
///     VolumeLayerId::from_uuid(Uuid::try_parse("019e3e2d-7038-7c40-b8fa-b226d6a702c3")?);
/// assert_eq!(
///     volume_layer_object_key("", org_id, volume_id, layer_id),
///     "volumes/6f1c2b9e-3d4a-4c5b-8e7f-90a1b2c3d4e5/31/01234567-89ab-7def-8123-456789abcdef/layers/019e3e2d-7038-7c40-b8fa-b226d6a702c3",
/// );
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn volume_layer_object_key(
    key_prefix: &str,
    org_id: OrgId,
    volume_id: VolumeId,
    layer_id: VolumeLayerId,
) -> String {
    let mut buffer = Uuid::encode_buffer();
    let volume = volume_id
        .as_uuid()
        .as_hyphenated()
        .encode_lower(&mut buffer);
    let shard = snapshot_shard(volume);
    let body = format!(
        "{VOLUME_KEY_SEGMENT}/{org}/{shard:02x}/{volume}/{VOLUME_LAYER_KEY_SEGMENT}/{layer}",
        org = org_id.as_uuid().as_hyphenated(),
        layer = layer_id.as_uuid().as_hyphenated(),
    );
    let trimmed = key_prefix.trim_matches('/');
    if trimmed.is_empty() {
        body
    } else {
        format!("{trimmed}/{body}")
    }
}

/// The first example is the call as it is meant, and it compiles. Each of the
/// three that follow has two identifiers in each other's place, and the
/// compiler refuses it: the organization and the volume, the volume and the
/// layer, the organization and the layer.
///
/// ```rust
/// # use pplx_space_accounts::OrgId;
/// # use pplx_space_artifact_model::*;
/// # use uuid::Uuid;
/// let org_id = OrgId::from_uuid(Uuid::nil());
/// let volume_id = VolumeId::from_uuid(Uuid::nil());
/// let layer_id = VolumeLayerId::from_uuid(Uuid::nil());
/// let _key: String = volume_layer_object_key("", org_id, volume_id, layer_id);
/// ```
///
/// ```compile_fail,E0308
/// # use pplx_space_accounts::OrgId;
/// # use pplx_space_artifact_model::*;
/// # use uuid::Uuid;
/// let org_id = OrgId::from_uuid(Uuid::nil());
/// let volume_id = VolumeId::from_uuid(Uuid::nil());
/// let layer_id = VolumeLayerId::from_uuid(Uuid::nil());
/// let _key: String = volume_layer_object_key("", volume_id, org_id, layer_id);
/// ```
///
/// ```compile_fail,E0308
/// # use pplx_space_accounts::OrgId;
/// # use pplx_space_artifact_model::*;
/// # use uuid::Uuid;
/// let org_id = OrgId::from_uuid(Uuid::nil());
/// let volume_id = VolumeId::from_uuid(Uuid::nil());
/// let layer_id = VolumeLayerId::from_uuid(Uuid::nil());
/// let _key: String = volume_layer_object_key("", org_id, layer_id, volume_id);
/// ```
///
/// ```compile_fail,E0308
/// # use pplx_space_accounts::OrgId;
/// # use pplx_space_artifact_model::*;
/// # use uuid::Uuid;
/// let org_id = OrgId::from_uuid(Uuid::nil());
/// let volume_id = VolumeId::from_uuid(Uuid::nil());
/// let layer_id = VolumeLayerId::from_uuid(Uuid::nil());
/// let _key: String = volume_layer_object_key("", layer_id, volume_id, org_id);
/// ```
#[cfg(doctest)]
const _SWAPPED_VOLUME_LAYER_IDENTIFIERS_DO_NOT_COMPILE: () = ();

/// Components of a key produced by [`volume_layer_object_key`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct VolumeLayerKeyParts<'a> {
    /// The key prefix, with no slash at its two ends; `""` for a key that
    /// has none.
    pub key_prefix: &'a str,
    pub org_id: OrgId,
    pub volume_id: VolumeId,
    pub layer_id: VolumeLayerId,
}

/// Recognizes a key that [`volume_layer_object_key`] produces, and no other
/// string.
///
/// `Some(parts)` means that `volume_layer_object_key` gives exactly
/// `object_key` back for `parts`. A key is refused when an identifier is not
/// in the hyphenated lowercase form, when the shard is not the shard of the
/// volume, when a segment is missing, added or renamed, and when the key
/// prefix has a slash at one of its ends. `parts.key_prefix` has no slash at
/// its two ends, so a caller with a set key prefix compares it with that
/// prefix after `trim_matches('/')`: a set prefix `"/a/"` comes back as `"a"`.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_accounts::OrgId;
/// # use pplx_space_artifact_model::*;
/// # use uuid::Uuid;
/// let org_id = OrgId::from_uuid(Uuid::try_parse("6f1c2b9e-3d4a-4c5b-8e7f-90a1b2c3d4e5")?);
/// let volume_id =
///     VolumeId::from_uuid(Uuid::try_parse("01234567-89ab-7def-8123-456789abcdef")?);
/// let layer_id =
///     VolumeLayerId::from_uuid(Uuid::try_parse("019e3e2d-7038-7c40-b8fa-b226d6a702c3")?);
/// let key = volume_layer_object_key("clusters/xyz", org_id, volume_id, layer_id);
/// assert_eq!(
///     parse_volume_layer_object_key(&key),
///     Some(VolumeLayerKeyParts {
///         key_prefix: "clusters/xyz",
///         org_id,
///         volume_id,
///         layer_id,
///     }),
/// );
/// assert_eq!(parse_volume_layer_object_key(&key.to_uppercase()), None);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn parse_volume_layer_object_key(object_key: &str) -> Option<VolumeLayerKeyParts<'_>> {
    let mut segments = object_key.rsplit('/');
    let layer_id = VolumeLayerId::from_uuid(Uuid::try_parse(segments.next()?).ok()?);
    let _layers = segments.next()?;
    let volume_id = VolumeId::from_uuid(Uuid::try_parse(segments.next()?).ok()?);
    let _shard = segments.next()?;
    let org_id = OrgId::from_uuid(Uuid::try_parse(segments.next()?).ok()?);
    // The identifiers are read by their place only. The compare with the key
    // that they give is the whole test: it holds the two segment names, the
    // shard and the one written form of an identifier.
    let body = volume_layer_object_key("", org_id, volume_id, layer_id);
    let before = object_key.strip_suffix(body.as_str())?;
    let key_prefix = if before.is_empty() {
        before
    } else {
        before.strip_suffix('/')?
    };
    if key_prefix != key_prefix.trim_matches('/') || key_prefix.is_empty() != before.is_empty() {
        return None;
    }
    Some(VolumeLayerKeyParts {
        key_prefix,
        org_id,
        volume_id,
        layer_id,
    })
}

pub use pplx_space_storage_uri::{ExactStorageUri, StorageUri, StorageUriParseError};

#[cfg(test)]
mod tests;
