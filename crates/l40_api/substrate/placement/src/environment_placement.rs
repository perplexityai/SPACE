//! The environment requirement gate on placement.
//!
//! Work is *bound* when its record names an execution environment: the
//! template build's `execution_metadata.environment` for a create or a pool
//! adoption or a pull (a holder's own build's, else its release's; for a
//! pull candidate that holds nothing, the release's, else the one every
//! bound holder agrees on), and the checkpoint's for a restore. The gate asks of each
//! candidate node whether its snapshot is evidence
//! (`pplx_space_node_status_store::environment_evidence`) that lists the
//! work's environment in `usable_environment_refs`, and if not, why not
//! (`pplx_space_node_status_store::environment_refusal`). Unbound work carries
//! no environment and is never refused.
//!
//! [`EnvironmentPlacementGate`] picks what the answer does:
//!
//! * off: nothing. Each candidate statement takes the mode as a bound
//!   parameter, and with it off each clause the gate adds is either TRUE or
//!   reduces to the check it extends, so placement is exactly the gate's
//!   absence.
//! * shadow: placement is exactly off's, and each candidate the gate would
//!   refuse is counted (`environment_placement.would_refuse`, by path and
//!   reason) and logged.
//! * on: bound work goes only to a node with evidence listing its
//!   environment, E0 included (or, on Direct create and warm-pool placement for
//!   a pinned custom guest kernel in an environment that allows one, listing
//!   the environment as known and policy-allowed while another usable
//!   environment certifies the same managed runtime release digest and
//!   `node_artifact_components` records the custom kernel; Direct restore still
//!   requires `usable_environment_refs`). For bound work that match replaces
//!   the state-format major-version comparison, the legacy runtime and guest
//!   projections and, for a create or a pool adoption, the bound environment's
//!   stock kernel check; pinned custom guest kernels and every other recorded
//!   component are still checked.
//!
//! On Kubernetes, kube-scheduler picks the node, so the gate reaches placement
//! through the pod instead: `pod_environment` records the work's environment
//! on the pod in shadow and on, and on adds a required node affinity on the
//! label node-ctl writes for it. Kubernetes refuses on at startup while
//! resume-time runtime upgrades are on
//! ([`EnvironmentPlacementGate::check_kubernetes_support`]).
//!
//! The gate reads only what nodes publish. It doesn't apply the cluster's
//! execution policy, and it doesn't exclude a node that lags a narrowing
//! policy change.

use std::fmt;
use std::str::FromStr;

use crate::metrics::environment_placement::EnvironmentPlacementPath;
use pplx_space_accounts::NodeId;
use pplx_space_env_vars::Environment;
#[cfg(feature = "kubernetes")]
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_status_store::EnvironmentRefusal;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
#[cfg(feature = "kubernetes")]
use pplx_space_sandbox_pod::PodEnvironment;

#[cfg(test)]
mod tests;

/// What placement does with a node's environment evidence for bound work.
///
/// Set by [`Self::ENV`]. Placement runs in each process that creates or
/// restores sandboxes, the API and the cluster controller, so both read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EnvironmentPlacementGate {
    /// Today's placement; the gate isn't evaluated.
    #[default]
    Off,
    /// Today's placement, counting and logging what on would refuse.
    Shadow,
    /// Bound work goes only to nodes with evidence they can run it.
    On,
}

impl EnvironmentPlacementGate {
    /// `off`, `shadow` or `on`; unset is `off`. Anything else fails startup
    /// rather than guessing which placement the operator meant.
    pub const ENV: &'static str = "SPACE_ENVIRONMENT_PLACEMENT_GATE";

    pub const ALL: [Self; 3] = [Self::Off, Self::Shadow, Self::On];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Shadow => "shadow",
            Self::On => "on",
        }
    }

    /// Whether candidates the gate refuses are left out.
    pub const fn refuses(self) -> bool {
        matches!(self, Self::On)
    }

    /// Whether placement reads the work's binding for the gate: while the gate
    /// is off, the release and holder reads that exist only for it are
    /// skipped. The candidate statements still compute each candidate's
    /// refusal, which off ignores.
    pub const fn evaluates(self) -> bool {
        matches!(self, Self::Shadow | Self::On)
    }

    /// Whether each refusal the statements report is counted and logged.
    /// Only shadow sees any: on leaves the refused candidates out.
    pub const fn records_refusals(self) -> bool {
        matches!(self, Self::Shadow)
    }

    /// Whether the Kubernetes substrate supports this mode alongside
    /// `runtime_upgrade` (the gap table in `pplx-space-substrate-kubernetes`'s
    /// `lib.rs`). `off` and
    /// `shadow` always are, since shadow places as off. `on` is, unless
    /// resume-time runtime upgrades are on too: a runtime-upgrade
    /// activation's pod requires the recorded environment rather than the
    /// upgrade's target, so the requirement would claim enforcement the
    /// worker doesn't provide. With upgrades off no activation upgrades, so
    /// every pod's requirement is the environment it boots. That's the only
    /// path this check knows: a later one that boots a pod in an environment
    /// other than the one it requires has to refuse `on` here too.
    pub fn check_kubernetes_support(
        self,
        runtime_upgrade: pplx_space_substrate::runtime_upgrade::RuntimeUpgradeAtActivation,
    ) -> Result<(), pplx_space_substrate::SubstrateError> {
        match self {
            Self::Off | Self::Shadow => Ok(()),
            Self::On if !runtime_upgrade.is_enabled() => Ok(()),
            Self::On => Err(pplx_space_substrate::SubstrateError::Unsupported {
                message: format!(
                    "{}=on isn't supported on the Kubernetes substrate while {} is on: \
                     runtime-upgrade pods don't yet require the upgrade's target environment; \
                     turn resume-time upgrades off or use shadow",
                    Self::ENV,
                    pplx_space_substrate::runtime_upgrade::RuntimeUpgradeAtActivation::ENV,
                ),
            }),
        }
    }

    pub fn from_environment(
        env: &dyn Environment,
    ) -> Result<Self, EnvironmentPlacementGateParseError> {
        match env.var(Self::ENV) {
            Ok(value) => value.parse(),
            Err(std::env::VarError::NotPresent) => Ok(Self::default()),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err(EnvironmentPlacementGateParseError::NotUnicode)
            }
        }
    }
}

impl fmt::Display for EnvironmentPlacementGate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for EnvironmentPlacementGate {
    type Err = EnvironmentPlacementGateParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let normalized = value.trim().to_ascii_lowercase();
        Self::ALL
            .into_iter()
            .find(|gate| gate.as_str() == normalized)
            .ok_or_else(|| EnvironmentPlacementGateParseError::Unknown(value.to_string()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EnvironmentPlacementGateParseError {
    #[error(
        "{env} must be `off`, `shadow` or `on`, not {0:?}",
        env = EnvironmentPlacementGate::ENV
    )]
    Unknown(String),
    #[error("{env} is not valid Unicode", env = EnvironmentPlacementGate::ENV)]
    NotUnicode,
}

/// The reason label shadow counts a restore refused only for want of
/// cold-boot evidence under. A node lists an environment as usable when it
/// can cold boot it, which a restore doesn't need, so these are the restores
/// `on` holds back that the node itself might have loaded.
pub const RESTORE_NOT_COLD_BOOTABLE: &str = "restore_not_cold_bootable";

/// The label shadow counts `refusal` on `path` under: the refusal's own wire
/// value, except [`RESTORE_NOT_COLD_BOOTABLE`] for a restore candidate whose
/// evidence doesn't list the checkpoint's environment.
pub fn refusal_label(path: EnvironmentPlacementPath, refusal: EnvironmentRefusal) -> &'static str {
    match (path, refusal) {
        (
            EnvironmentPlacementPath::RestoreSource | EnvironmentPlacementPath::RestoreRemote,
            EnvironmentRefusal::EnvironmentNotUsable,
        ) => RESTORE_NOT_COLD_BOOTABLE,
        _ => refusal.as_str(),
    }
}

/// Count and log, in shadow mode, the candidates `path`'s statement returned
/// that the gate would refuse, each with its refusal wire value: one counter
/// increment and one log line per label for the statement, not per node.
/// Returns what it recorded, as (label, node). Off and on record nothing; on
/// has left refused candidates out of the statement. Recording never fails a
/// placement, so shadow places exactly as off.
pub fn record_refusals<'a>(
    gate: EnvironmentPlacementGate,
    path: EnvironmentPlacementPath,
    candidates: impl IntoIterator<Item = (NodeId, Option<&'a str>)>,
) -> Vec<(&'static str, NodeId)> {
    if !gate.records_refusals() {
        return Vec::new();
    }
    let mut refused: Vec<(&'static str, Vec<NodeId>)> = Vec::new();
    for (node_id, refusal) in candidates {
        let Some(refusal) = refusal else {
            continue;
        };
        match refusal.parse::<EnvironmentRefusal>() {
            Ok(refusal) => {
                let label = refusal_label(path, refusal);
                match refused.iter_mut().find(|(each, _)| *each == label) {
                    Some((_, nodes)) => nodes.push(node_id),
                    None => refused.push((label, vec![node_id])),
                }
            }
            Err(error) => tracing::warn!(
                node_id = %node_id,
                path = path.as_str(),
                %error,
                "environment placement gate returned an unknown refusal"
            ),
        }
    }
    let mut recorded = Vec::new();
    for (label, nodes) in refused {
        crate::metrics::environment_placement::would_refuse(path, label, nodes.len());
        tracing::info!(
            path = path.as_str(),
            reason = label,
            count = nodes.len(),
            nodes = ?nodes,
            "environment placement gate would refuse these candidates"
        );
        recorded.extend(nodes.into_iter().map(|node| (label, node)));
    }
    recorded
}

/// Where placement reads the binding of the build it places when a
/// candidate's own inventory row names none.
///
/// A content hash names rootfs bytes, not an environment: nodes can cache one
/// hash bound to different environments ("Template caches per environment" in
/// `docs/execution-environments.md`). A candidate holding the build is gated
/// by its own row's binding: node-ctl publishes the legacy-partition build
/// when there is one, which is the one a create with no environment
/// preference resolves. The release records at most one binding, which
/// stands in for a row that names none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindingScope {
    /// The release's binding only, for candidates that hold the build.
    Release,
    /// The release's binding, else the one every holder whose row names a
    /// binding reports, when they all agree. For a pull candidate that holds
    /// no row of the build: the build a pull fetches is the one those nodes
    /// fetched. A row bound to a twin's environment doesn't count: it's the
    /// twin's build, which shares the template and hash.
    ReleaseOrHolders,
}

/// The environment work from `template` at `content_hash` runs under `gate`,
/// read from `scope`.
///
/// `None` when nothing in `scope` records a binding for the build, when
/// holders disagree, when the work names no build, and while the gate is off,
/// which skips the reads. In shadow a failed read is logged and reads as
/// `None`, so shadow places exactly as off; on, it fails the placement rather
/// than place bound work as unbound.
///
/// The release is the original one for `template` at `content_hash`. The
/// direct substrate's worker boots the build a create without an environment
/// preference resolves, the legacy partition's, so its placement reads the
/// original's binding. A Kubernetes pod reads `resolved_work_environment`
/// with the gate `on` and this otherwise, and `pool_pod_environment` a
/// chosen release.
pub async fn work_environment(
    gate: EnvironmentPlacementGate,
    db: &Db,
    template: &str,
    content_hash: Option<&str>,
    scope: BindingScope,
) -> Result<Option<String>, DbError> {
    gated_work_environment(
        gate,
        db,
        BuildRelease::Original,
        template,
        content_hash,
        scope,
    )
    .await
}

trait StoreHandle {
    fn reborrow(&mut self) -> impl Executor<'_>;
}

impl StoreHandle for &Db {
    fn reborrow(&mut self) -> impl Executor<'_> {
        *self
    }
}

impl StoreHandle for Tx<'_> {
    fn reborrow(&mut self) -> impl Executor<'_> {
        self
    }
}

/// The kernel component digest the original release of `template` at
/// `content_hash` records in `execution_metadata`, read under `gate`.
pub async fn work_kernel_digest(
    gate: EnvironmentPlacementGate,
    db: &Db,
    template: &str,
    content_hash: Option<&str>,
) -> Result<Option<String>, DbError> {
    let Some(content_hash) = content_hash.filter(|_| gate.evaluates()) else {
        return Ok(None);
    };
    let mut handle = db;
    match original_release_kernel_digest(&mut handle, template, content_hash).await {
        Err(error) if !gate.refuses() => {
            tracing::warn!(template, content_hash, %error, "shadow couldn't read kernel digest");
            Ok(None)
        }
        result => result,
    }
}

/// [`work_environment`] inside an open `REPEATABLE READ` snapshot `tx`.
pub async fn snapshot_original_work_environment(
    tx: &mut Tx<'_>,
    template: &str,
    content_hash: &str,
    scope: BindingScope,
) -> Result<Option<String>, DbError> {
    build_binding(tx, BuildRelease::Original, template, content_hash, scope).await
}

/// [`work_kernel_digest`] inside an open `REPEATABLE READ` snapshot `tx`.
pub async fn snapshot_original_work_kernel_digest(
    tx: &mut Tx<'_>,
    template: &str,
    content_hash: &str,
) -> Result<Option<String>, DbError> {
    original_release_kernel_digest(tx, template, content_hash).await
}

async fn original_release_kernel_digest(
    db: &mut impl StoreHandle,
    template: &str,
    content_hash: &str,
) -> Result<Option<String>, DbError> {
    let Some(id) = pplx_space_template_release_store::lookup::original_release_id(
        db.reborrow(),
        template,
        content_hash,
    )
    .await?
    else {
        return Ok(None);
    };
    let Some(subject) =
        pplx_space_template_release_store::release_subject(db.reborrow(), id).await?
    else {
        return Ok(None);
    };
    Ok(subject.execution_metadata.and_then(|meta| {
        meta.get("components")?
            .as_array()?
            .iter()
            .find(|c| c.get("kind").and_then(|k| k.as_str()) == Some("kernel"))?
            .get("digest")?
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase)
    }))
}

/// [`work_environment`] for the release a create of `template` at
/// `content_hash` resolves (`pplx_space_template_release_store::resolved_release_sql`),
/// else the original. A Kubernetes pod boots the environment its pod
/// requires, so its binding follows the create's resolution.
#[cfg(feature = "kubernetes")]
pub async fn resolved_work_environment(
    gate: EnvironmentPlacementGate,
    db: &Db,
    template: &str,
    content_hash: Option<&str>,
    scope: BindingScope,
) -> Result<Option<String>, DbError> {
    gated_work_environment(
        gate,
        db,
        BuildRelease::Resolved,
        template,
        content_hash,
        scope,
    )
    .await
}

/// Which release of a build records its binding.
#[derive(Debug, Clone, Copy)]
enum BuildRelease {
    /// The original release of the template and hash.
    Original,
    /// The release a create of the template and hash resolves
    /// (`pplx_space_template_release_store::resolved_release_sql`), else the
    /// original.
    #[cfg(feature = "kubernetes")]
    Resolved,
    /// A chosen release, the original or a twin.
    #[cfg(feature = "kubernetes")]
    Id(uuid::Uuid),
}

async fn gated_work_environment(
    gate: EnvironmentPlacementGate,
    db: &Db,
    release: BuildRelease,
    template: &str,
    content_hash: Option<&str>,
    scope: BindingScope,
) -> Result<Option<String>, DbError> {
    let Some(content_hash) = content_hash.filter(|_| gate.evaluates()) else {
        return Ok(None);
    };
    let mut handle = db;
    match build_binding(&mut handle, release, template, content_hash, scope).await {
        Err(error) if !gate.refuses() => {
            tracing::warn!(
                template,
                content_hash,
                %error,
                "environment placement gate couldn't read the build's environment; shadow \
                 places as off"
            );
            Ok(None)
        }
        result => result,
    }
}

async fn build_binding(
    db: &mut impl StoreHandle,
    release: BuildRelease,
    template: &str,
    content_hash: &str,
    scope: BindingScope,
) -> Result<Option<String>, DbError> {
    let release = match release {
        BuildRelease::Original => {
            pplx_space_template_release_store::lookup::original_release_environment(
                db.reborrow(),
                template,
                content_hash,
            )
            .await?
        }
        #[cfg(feature = "kubernetes")]
        BuildRelease::Resolved => {
            match pplx_space_template_release_store::resolved_release(
                db.reborrow(),
                template,
                content_hash,
                pplx_space_execution_catalog::catalog::initial_environment_reference(),
            )
            .await?
            {
                Some((_, environment)) => environment,
                None => {
                    pplx_space_template_release_store::lookup::original_release_environment(
                        db.reborrow(),
                        template,
                        content_hash,
                    )
                    .await?
                }
            }
        }
        #[cfg(feature = "kubernetes")]
        BuildRelease::Id(release_id) => {
            pplx_space_template_release_store::lookup::release_environment_by_id(
                db.reborrow(),
                release_id,
            )
            .await?
        }
    };
    match (release, scope) {
        (Some(environment), _) => Ok(Some(environment)),
        (None, BindingScope::Release) => Ok(None),
        (None, BindingScope::ReleaseOrHolders) => {
            // A twin's build shares the template and hash, so its holders'
            // binding is the twin's, not this release's.
            let twins = pplx_space_template_release_store::lookup::bound_release_environments(
                db.reborrow(),
                template,
                content_hash,
                pplx_space_execution_catalog::catalog::initial_environment_reference(),
            )
            .await?;
            // Holders that disagree give no binding: one hash can be cached
            // bound to several environments. Both digest spellings match
            // because a tag on a legacy unprefixed release reports that
            // spelling while the digest's holders record the `sha256:` one.
            pplx_space_node_template_inventory_store::agreed_build_environment(
                db.reborrow(),
                template,
                content_hash,
                &twins,
            )
            .await
        }
    }
}

/// Reading the environment some work is bound to failed.
#[derive(Debug, thiserror::Error)]
pub enum BoundEnvironmentError {
    #[error("{subject} is bound to an invalid environment {value:?}")]
    Invalid {
        subject: String,
        value: String,
        #[source]
        source: pplx_space_content_digest::DigestParseError,
    },
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Parse the environment `subject` records as its binding. A record that
/// names one the control plane can't parse fails, rather than placing as
/// unbound work.
#[cfg(feature = "kubernetes")]
pub(crate) fn parse_bound_environment(
    subject: impl fmt::Display,
    value: String,
) -> Result<EnvironmentReference, BoundEnvironmentError> {
    value
        .parse()
        .map_err(|source| BoundEnvironmentError::Invalid {
            subject: subject.to_string(),
            value,
            source,
        })
}

/// The environment a pod running `reference` renders under `gate`: recorded
/// while the gate evaluates, and required while it's on.
#[cfg(feature = "kubernetes")]
pub fn pod_environment(
    gate: EnvironmentPlacementGate,
    reference: EnvironmentReference,
) -> Option<PodEnvironment> {
    gate.evaluates().then_some(PodEnvironment {
        reference,
        required: gate.refuses(),
    })
}

/// The environment a pod of work whose record names `value` renders under
/// `gate` ([`pod_environment`]); `None` for unbound work. A binding that
/// doesn't parse fails with the gate on, rather than place bound work as
/// unbound. In shadow it's logged and reads as unbound, so shadow places
/// exactly as off, as [`work_environment`] does for a failed read.
#[cfg(feature = "kubernetes")]
pub fn bound_pod_environment(
    gate: EnvironmentPlacementGate,
    subject: impl fmt::Display,
    value: Option<String>,
) -> Result<Option<PodEnvironment>, BoundEnvironmentError> {
    let Some(value) = value else {
        return Ok(None);
    };
    match parse_bound_environment(subject, value) {
        Ok(reference) => Ok(pod_environment(gate, reference)),
        Err(error) if !gate.refuses() => {
            tracing::warn!(
                %error,
                "environment placement gate couldn't parse the work's environment; shadow \
                 places as off"
            );
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// The environment a warm-pool pod of the pool's release `release_id`, of
/// `template` at `content_hash`, renders under `gate`
/// ([`work_environment`] read from that release, [`bound_pod_environment`]); `None` while
/// the gate is off or for unbound work. The pool's own release records the
/// binding, so a pool of a twin runs under the twin's environment.
#[cfg(feature = "kubernetes")]
pub async fn pool_pod_environment(
    gate: EnvironmentPlacementGate,
    db: &Db,
    release_id: uuid::Uuid,
    template: &str,
    content_hash: &str,
) -> Result<Option<PodEnvironment>, BoundEnvironmentError> {
    // A pod may land on any node, so no candidate's own inventory row can
    // gate it: the build's holders have to agree.
    let value = gated_work_environment(
        gate,
        db,
        BuildRelease::Id(release_id),
        template,
        Some(content_hash),
        BindingScope::ReleaseOrHolders,
    )
    .await?;
    bound_pod_environment(gate, format_args!("template {template}"), value)
}
