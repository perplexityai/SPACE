use super::*;

use pplx_space_page_cache as page_cache;
use pplx_space_sandbox_model::sandbox_storage::MAX_SANDBOX_ROOTFS_BYTES;
use rustix::fs::OFlags;

/// RAII guard that removes a key from the importing_templates set on drop.
pub(super) struct ImportGuard {
    pub(super) set: Arc<Mutex<std::collections::HashSet<String>>>,
    pub(super) key: String,
}

impl Drop for ImportGuard {
    fn drop(&mut self) {
        if let Ok(mut importing) = self.set.lock() {
            importing.remove(&self.key);
        }
    }
}

type PoolSandboxListFn = dyn Fn(
        pplx_space_sbx_mgr_client::GrpcRetryPolicy,
        pplx_space_sbx_mgr_client::ListSelection,
    ) -> futures_util::future::BoxFuture<'static, Vec<sbx_proto::SandboxListElement>>
    + Send
    + Sync;

/// Lists the node's sandboxes, as selected, for the pool counts
/// `ListTemplates` and `PoolStatus` report.
#[derive(Clone)]
pub(super) struct PoolSandboxLister(Arc<PoolSandboxListFn>);

impl PoolSandboxLister {
    pub(super) fn new(
        list: impl Fn(
            pplx_space_sbx_mgr_client::GrpcRetryPolicy,
            pplx_space_sbx_mgr_client::ListSelection,
        )
            -> futures_util::future::BoxFuture<'static, Vec<sbx_proto::SandboxListElement>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self(Arc::new(list))
    }

    /// Pages through sandbox-manager. An unreachable or failing
    /// sandbox-manager reads as no sandboxes, so the counts report zero
    /// instead of failing the reply.
    pub(super) fn sandbox_manager() -> Self {
        Self::new(|retry_policy, selection| {
            Box::pin(async move {
                let Ok(mut client) =
                    pplx_space_sbx_mgr_client::connect_with_retry_policy(retry_policy).await
                else {
                    return Vec::new();
                };
                pplx_space_sbx_mgr_client::list_sandboxes(&mut client, selection)
                    .await
                    .unwrap_or_default()
            })
        })
    }
}

impl TemplateManagerService {
    /// The sandboxes pool counts are computed from, or none when the caller
    /// asked to omit the counts. Only pool members can count, so only they are
    /// asked for; a sandbox-manager that ignores the filter returns every
    /// sandbox, which the callers' own classification still counts correctly.
    pub(super) async fn pool_count_sandboxes(
        &self,
        omit_sandbox_counts: bool,
    ) -> Vec<sbx_proto::SandboxListElement> {
        if omit_sandbox_counts {
            return Vec::new();
        }
        (self.pool_sandbox_lister.0)(
            self.sbx_connect_retry_policy,
            pplx_space_sbx_mgr_client::ListSelection::PoolMembers,
        )
        .await
    }
}

pub(super) fn content_hash_algorithm(hash: &str) -> Result<HashAlg, Status> {
    hash.parse::<Digest>()
        .map(Digest::algorithm)
        .map_err(|error| Status::invalid_argument(format!("invalid content hash: {error}")))
}

pub(super) async fn compute_template_file_hash(
    path: PathBuf,
    algorithm: HashAlg,
    context: &'static str,
    read_mode: TemplateReadMode,
) -> Result<String, Status> {
    let display_path = path.display().to_string();
    tokio::task::spawn_blocking(move || compute_content_hash(&display_path, algorithm, read_mode))
        .await
        .map_err(|e| Status::internal(format!("spawn_blocking: {e}")))?
        .map_err(|e| Status::internal(format!("{context} {}: {e}", path.display())))
}

/// Hash a file using the requested algorithm, including its canonical prefix.
pub(super) fn compute_content_hash(
    rootfs_path: &str,
    algorithm: HashAlg,
    read_mode: TemplateReadMode,
) -> std::io::Result<String> {
    let file = std::fs::File::open(rootfs_path)?;
    hash_open_file(Path::new(rootfs_path), file, algorithm, read_mode, u64::MAX)
        .map(|digest| digest.to_string())
}

fn hash_open_file(
    path: &Path,
    input: std::fs::File,
    algorithm: HashAlg,
    read_mode: TemplateReadMode,
    limit: u64,
) -> io::Result<Digest> {
    use std::io::Read;

    let mut file = read_mode.reader(input)?.take(limit);
    let mut hasher = crate::content_hash::ContentHasher::new(algorithm);
    let mut buf = vec![0u8; 512 * 1024]; // 512KB read buffer
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let bytes = buf.get(..n).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "read byte count exceeded content hash buffer",
            )
        })?;
        hasher.update(bytes);
    }

    page_cache::advise_dontneed(file.get_ref().file(), path, "hash template file input");
    Ok(hasher.finish())
}

/// Compute a hash of snapshot.base + vmstate.base in a snapshot dir.
pub(super) fn compute_snapshot_hash(snap_dir: &str) -> std::io::Result<String> {
    use sha2::Digest;
    use std::io::Read;

    let mut hasher = sha2::Sha256::new();

    for name in ["snapshot.base", "vmstate.base"] {
        let path = format!("{snap_dir}/{name}");
        let mut file = std::fs::File::open(&path)?;
        let len = file.metadata()?.len();
        hasher.update(name.as_bytes());
        hasher.update(len.to_le_bytes());

        let mut buf = vec![0u8; 512 * 1024];
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            let bytes = buf.get(..n).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "read byte count exceeded snapshot hash buffer",
                )
            })?;
            hasher.update(bytes);
        }
    }

    let result = hasher.finalize();
    Ok(result.iter().map(|b| format!("{b:02x}")).collect())
}

/// Which cache partition a `GetTemplate` request's environment selects
/// its build from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PartitionChoice {
    /// No environment: the legacy build first, then any other.
    Any,
    /// `TemplateRef.environment`: that partition's build first, then the
    /// legacy one, then any other.
    Prefer(crate::db::TemplateCachePartition),
    /// `GetTemplateRequest.environment_required`: only a build bound to that
    /// partition, for an exact digest.
    Require(crate::db::TemplateCachePartition),
}

impl PartitionChoice {
    /// The partition a pull must land its build in, if any.
    pub(super) const fn required(self) -> Option<crate::db::TemplateCachePartition> {
        match self {
            Self::Require(partition) => Some(partition),
            Self::Any | Self::Prefer(_) => None,
        }
    }
}

/// The build a `GetTemplate` request selects: a name plus an optional exact
/// hash, from the partition `partition` chooses.
#[derive(Clone)]
pub(super) struct TemplateSelection {
    pub(super) name: String,
    pub(super) content_hash: String,
    pub(super) partition: PartitionChoice,
}

// Bind a cached result to a file version, not just the catalog key. Replacing
// a partition's build or updating the file in place requires a new check.
#[derive(Clone, Eq, Hash, PartialEq)]
struct RootfsVersion {
    path: PathBuf,
    expected: Digest,
    readonly_subvolume: Option<Uuid>,
    device: u64,
    inode: u64,
    size: u64,
    changed: (i64, i64),
    modified: (i64, i64),
}

impl RootfsVersion {
    // A plain directory or a failed probe permits sharing an in-flight read
    // only. File timestamps alone cannot establish immutability.
    fn readonly_subvolume(path: &Path, device: u64) -> Option<Uuid> {
        let directory = open_without_blocking(path.parent()?, OFlags::DIRECTORY).ok()?;
        if directory.metadata().ok()?.dev() != device
            || !pplx_space_btrfs::fd::is_readonly(&directory).ok()?
        {
            return None;
        }
        pplx_space_btrfs::fd::info(&directory).ok()?.1.uuid
    }

    fn new(path: PathBuf, expected: Digest, metadata: &std::fs::Metadata) -> Result<Self, Status> {
        if !metadata.is_file() {
            return Err(Status::failed_precondition(
                "template rootfs is not a regular file",
            ));
        }
        // No sandbox can use a larger rootfs, so never queue a read of one.
        if metadata.len() > MAX_SANDBOX_ROOTFS_BYTES {
            return Err(Status::failed_precondition(
                "template rootfs exceeds the sandbox rootfs size limit",
            ));
        }
        Ok(Self {
            readonly_subvolume: Self::readonly_subvolume(&path, metadata.dev()),
            path,
            expected,
            device: metadata.dev(),
            inode: metadata.ino(),
            size: metadata.len(),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
        })
    }

    fn check(&self, metadata: &std::fs::Metadata) -> Result<(), Status> {
        if *self != Self::new(self.path.clone(), self.expected, metadata)? {
            return Err(Status::unavailable(
                "template rootfs changed during verification",
            ));
        }
        Ok(())
    }
}

type RootfsCheck = Arc<tokio::sync::Mutex<Option<bool>>>;

/// Lets a test count lookups and reads, and hold a read before its open.
#[cfg(test)]
#[derive(Default)]
pub(super) struct RootfsReadProbe {
    /// Lookups that reached the check of their file version.
    pub(super) joined: tokio::sync::watch::Sender<usize>,
    /// Reads that hold a permit and are about to open the file.
    pub(super) started: tokio::sync::watch::Sender<usize>,
    /// Held for writing, keeps started reads from opening the file.
    pub(super) gate: tokio::sync::RwLock<()>,
}

pub(super) struct RootfsVerifier {
    checks: Mutex<HashMap<RootfsVersion, RootfsCheck>>,
    reads: Arc<Semaphore>,
    #[cfg(test)]
    pub(super) probe: RootfsReadProbe,
}

impl RootfsVerifier {
    pub(super) fn new() -> Self {
        Self {
            checks: Mutex::new(HashMap::new()),
            // Bound cold reads separately from GC so recovery can still progress.
            reads: Arc::new(Semaphore::new(2)),
            #[cfg(test)]
            probe: RootfsReadProbe::default(),
        }
    }

    fn check_for(&self, version: &RootfsVersion) -> Result<RootfsCheck, Status> {
        const MAX_VERSIONS: usize = 1024;
        let mut checks = self
            .checks
            .lock()
            .map_err(|_| Status::internal("rootfs verifier poisoned"))?;
        if let Some(check) = checks.get(version) {
            return Ok(check.clone());
        }
        if checks.len() >= MAX_VERSIONS {
            // Never evict a check with an owner or waiters.
            let idle = checks
                .iter()
                .find(|(_, check)| Arc::strong_count(check) == 1)
                .map(|(version, _)| version.clone())
                .ok_or_else(|| Status::resource_exhausted("too many rootfs checks in flight"))?;
            checks.remove(&idle);
        }
        let check = RootfsCheck::default();
        checks.insert(version.clone(), check.clone());
        Ok(check)
    }

    async fn verify(
        self: &Arc<Self>,
        version: RootfsVersion,
        read_mode: TemplateReadMode,
    ) -> Result<(), Status> {
        let check = self.check_for(&version)?;
        #[cfg(test)]
        self.probe.joined.send_modify(|lookups| *lookups += 1);
        let mut result = check.lock_owned().await;
        let matches = if let Some(matches) = *result {
            drop(result);
            tokio::task::spawn_blocking(move || {
                version.check(&std::fs::symlink_metadata(&version.path).map_err(rootfs_io_error)?)
            })
            .await
            .map_err(|_| Status::internal("rootfs identity check failed"))??;
            matches
        } else {
            let permit = self
                .reads
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Status::unavailable("rootfs verifier closed"))?;
            let verifier = self.clone();
            tokio::task::spawn_blocking(move || {
                // The read owns both guards even if the initiating RPC is cancelled.
                let _permit = permit;
                #[cfg(test)]
                {
                    verifier.probe.started.send_modify(|reads| *reads += 1);
                    drop(verifier.probe.gate.blocking_read());
                }
                let file = open_without_blocking(&version.path, OFlags::empty())
                    .map_err(rootfs_io_error)?;
                version.check(&file.metadata().map_err(rootfs_io_error)?)?;
                let digest = hash_open_file(
                    &version.path,
                    file,
                    version.expected.algorithm(),
                    read_mode,
                    version.size,
                )
                .map_err(rootfs_io_error)?;
                version
                    .check(&std::fs::symlink_metadata(&version.path).map_err(rootfs_io_error)?)?;
                let matches = digest == version.expected;
                // Waiters already hold their own references to this flight.
                // A later lookup must retry after a failure or on a mutable file.
                if !matches || version.readonly_subvolume.is_none() {
                    verifier
                        .checks
                        .lock()
                        .map_err(|_| Status::internal("rootfs verifier poisoned"))?
                        .remove(&version);
                }
                *result = Some(matches);
                Ok::<_, Status>(matches)
            })
            .await
            .map_err(|_| Status::internal("rootfs verification task failed"))??
        };
        if !matches {
            return Err(Status::data_loss("template rootfs digest mismatch"));
        }
        Ok(())
    }
}

// The path can change between a check and an open. Never wait on what it
// names by then, such as a FIFO with no writer, and never follow a link
// there. The caller checks the opened file.
fn open_without_blocking(path: &Path, kind: OFlags) -> io::Result<std::fs::File> {
    let flags = kind | OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    Ok(rustix::fs::open(path, flags, rustix::fs::Mode::empty())?.into())
}

fn rootfs_io_error(_: io::Error) -> Status {
    Status::unavailable("cannot read template rootfs")
}

/// Builds a `GetTemplateResponse` from a local SQLite lookup. Returns
/// `Status::not_found` when the build row isn't there. Used both for
/// the initial lookup in [`TemplateManagerService::get_template`] and
/// for the re-lookup after an auto-pull from the configured volume.
pub(super) async fn build_get_template_response(
    service: &TemplateManagerService,
    selection: TemplateSelection,
    snapshot_selector: Option<(u32, u32)>,
    policy_snapshot_memory_mib: Option<u32>,
) -> Result<crate::proto::GetTemplateResponse, Status> {
    let template_root = service.artifact_store.root.clone();
    let db = service.db.clone();
    let read_mode = service.template_read_mode(&selection.name);
    let (response, version) = tokio::task::spawn_blocking(move || {
        let conn = db
            .lock()
            .map_err(|e| Status::internal(format!("db mutex poisoned: {e}")))?;

        let build = TemplateManagerService::resolve_selected_build(
            &conn,
            &selection.name,
            &selection.content_hash,
            selection.partition,
        )?;
        let name = build.name.clone();
        let content_hash = build.content_hash.clone();
        let partition = build.cache_partition;

        let snapshots = crate::db::list_snapshots(&conn, &name, &content_hash, partition)
            .map_err(|e| Status::internal(format!("db list_snapshots: {e}")))?;

        let settings = crate::db::get_template_settings(&conn, &name)
            .map_err(|e| Status::internal(format!("db get_template_settings: {e}")))?;
        let snapshot_key = |vcpu, memory_mib| crate::db::SnapshotKey {
            name: &name,
            content_hash: &content_hash,
            cache_partition: partition,
            vcpu,
            memory_mib,
        };
        let matched_snapshot = if let Some((vcpu, memory_mib)) = snapshot_selector {
            crate::db::get_snapshot(&conn, snapshot_key(vcpu, memory_mib))
                .map_err(|e| Status::internal(format!("db get_snapshot: {e}")))?
        } else if let Some(settings) = settings
            .as_ref()
            .filter(|settings| settings.base_snapshot_policy_set_at.is_some())
        {
            let vcpu = settings.snapshot_vcpu;
            let memory_mib = policy_snapshot_memory_mib.unwrap_or(settings.snapshot_memory_mib);
            crate::db::get_snapshot(&conn, snapshot_key(vcpu, memory_mib))
                .map_err(|e| Status::internal(format!("db get_snapshot: {e}")))?
        } else {
            snapshots.first().map(|s| crate::db::SnapshotRow {
                name: s.name.clone(),
                content_hash: s.content_hash.clone(),
                cache_partition: s.cache_partition,
                vcpu: s.vcpu,
                memory_mib: s.memory_mib,
                snapshot_hash: s.snapshot_hash.clone(),
                built_at: s.built_at.clone(),
            })
        };

        let template_dir_path =
            build_artifacts_dir(&template_root, &name, &content_hash, partition)
                .to_string_lossy()
                .into_owned();
        let snapshot_result = matched_snapshot.as_ref().map(|snap| {
            (
                snapshot_artifacts_dir(
                    &template_root,
                    &name,
                    &content_hash,
                    partition,
                    snap.vcpu,
                    snap.memory_mib,
                )
                .to_string_lossy()
                .into_owned(),
                snap.snapshot_hash.clone(),
                snap.vcpu,
                snap.memory_mib,
            )
        });

        let available_snapshots: Vec<crate::proto::SnapshotInfo> = snapshots
            .into_iter()
            .map(|s| crate::proto::SnapshotInfo {
                vcpu: s.vcpu,
                memory_mib: s.memory_mib,
                snapshot_hash: s.snapshot_hash,
            })
            .collect();
        let default_auto_lifecycle = crate::db::ensure_template_settings(&conn, &name)
            .map_err(|e| Status::internal(format!("db ensure_template_settings: {e}")))?;
        let default_network_policy = crate::db::ensure_template_network_policy(&conn, &name)
            .map_err(|e| Status::internal(format!("db ensure_template_settings: {e}")))?;
        let default_network_policy_generation = settings
            .as_ref()
            .map(|settings| settings.default_network_policy_generation)
            .unwrap_or(0);
        let default_network_policy_authority = settings
            .as_ref()
            .map(|settings| settings.default_network_policy_authority)
            .unwrap_or(crate::db::PolicyAuthority::Cluster);
        let default_auto_lifecycle_authority = settings
            .as_ref()
            .map(|settings| settings.default_auto_lifecycle_authority)
            .unwrap_or(crate::db::PolicyAuthority::Cluster);
        drop(conn);
        let network_policy_ref = crate::db::template_network_policy_ref(
            &name,
            &default_network_policy,
            default_network_policy_generation,
            default_network_policy_authority,
        )
        .map(|reference| reference.to_string())
        .unwrap_or_default();
        let environment = build.environment();

        crate::rootfs_cache::verify_rootfs_from_metadata(&template_dir_path).map_err(|error| {
            Status::failed_precondition(format!(
                "template rootfs is unavailable for {name}@{content_hash}: {error}"
            ))
        })?;

        // Authorized releases and exact offline requests supply the expected
        // digest. A local name-only lookup can only check catalog consistency.
        let expected = if selection.content_hash.is_empty() {
            &content_hash
        } else {
            &selection.content_hash
        };
        let digest = expected
            .parse::<pplx_space_content_digest::ContentHash>()
            .map_err(|_| Status::data_loss("invalid template rootfs digest"))?
            .digest();
        let path = Path::new(&template_dir_path).join(TEMPLATE_ROOTFS_FILE);
        let metadata = std::fs::symlink_metadata(&path).map_err(rootfs_io_error)?;
        let version = RootfsVersion::new(path, digest, &metadata)?;
        let response = crate::proto::GetTemplateResponse {
            authorized_org_id: None,
            template: Some(crate::proto::TemplateRef {
                name: build.name,
                content_hash: Some(build.content_hash),
                tag: None,
                environment: environment.map(|environment| environment.to_string()),
            }),
            build_date: build.build_date,
            artifact_size_bytes: build.artifact_size_bytes,
            state: build.state,
            runtime: build.runtime,
            arch: build.arch,
            manifest_json: build.manifest_json,
            template_dir: template_dir_path,
            snapshot_dir: snapshot_result.as_ref().map(|(dir, _, _, _)| dir.clone()),
            snapshot_hash: snapshot_result.as_ref().map(|(_, hash, _, _)| hash.clone()),
            snapshot_vcpu: snapshot_result.as_ref().map(|(_, _, vcpu, _)| *vcpu),
            snapshot_memory_mib: snapshot_result
                .as_ref()
                .map(|(_, _, _, memory_mib)| *memory_mib),
            available_snapshots,
            default_auto_lifecycle: Some(common_policy_to_proto(&default_auto_lifecycle)),
            network_policy: Some(common_network_policy_to_proto(&default_network_policy)),
            network_policy_generation: default_network_policy_generation,
            network_policy_authority: default_network_policy_authority.as_proto_i32(),
            auto_lifecycle_authority: default_auto_lifecycle_authority.as_proto_i32(),
            // Set by the `cached_only` lookup once its checks pass.
            cached_only: false,
            network_policy_ref,
        };
        Ok::<_, Status>((response, version))
    })
    .await
    .map_err(|e| Status::internal(format!("spawn_blocking: {e}")))??;
    service.rootfs_verifier.verify(version, read_mode).await?;
    Ok(response)
}

/// Renders a "what was the request shape" hint for `not_found` errors,
/// disambiguating between hash-only / tag-only / "no selector" cases.
pub(super) fn describe_lookup(req_hash: &str, req_tag: &str) -> String {
    if !req_hash.is_empty() {
        format!("content_hash={req_hash}")
    } else if !req_tag.is_empty() {
        format!("tag={req_tag}")
    } else {
        "tag=latest (default)".to_string()
    }
}

pub(super) fn get_template_metric_tags(name: &str, req_hash: &str, req_tag: &str) -> Vec<String> {
    // The `GetTemplate` cache-hit/miss path is always caller-driven; the
    // prefetch loop never goes through this code, so the trigger is
    // hard-coded to `on_demand` here.
    crate::metrics::request_tags(
        name,
        req_hash,
        req_tag,
        crate::volume::PullTrigger::OnDemand.as_tag(),
    )
}

pub(super) fn record_fetch_error(name: &str, req_hash: &str, req_tag: &str, reason: &'static str) {
    crate::metrics::fetch_error(name, req_hash, req_tag, reason);
}
