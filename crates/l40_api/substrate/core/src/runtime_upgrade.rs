//! The runtime upgrade decided when a sandbox is resumed or started.
//!
//! When a stopped sandbox starts or a suspended one resumes, the control plane
//! compares the environment it last ran under with the cluster's environment
//! policy (`pplx_space_runtime_environment_policy_store`) and the certified
//! edges in the environment catalog (`runtime_environments`), and picks one of
//! [`RuntimePlan`]'s outcomes:
//!
//! * the environment still executes, so the sandbox starts or restores as
//!   recorded;
//! * a memory edge reaches the cluster default, so a suspended sandbox
//!   restores normally and the node's restore-consumer selection loads the
//!   checkpoint under the default;
//! * the operator selected this exact deprecated source and allowed default,
//!   and a certified disk edge permits an ordinary restore without memory;
//! * under the broad policy an upgrade edge reaches the default, so the node runs its runtime upgrade
//!   (`UpgradeRuntime`) instead: a fenced cold boot of the disk under the
//!   default that keeps files, loses memory and records the default as the
//!   sandbox's consumer without rewriting the checkpoint's producer. A
//!   suspended sandbox's memory is discarded by this operation only under a block;
//! * nothing reaches the default, or only an upgrade edge reaches it from an
//!   environment no operator blocked for a suspended sandbox, so the sandbox
//!   is stranded and the activation is refused until an operator acts.
//!
//! A stopped sandbox on a `deprecated` environment is upgraded as well when an
//! edge allows it: a cold start loses nothing a plain start would keep. A
//! suspended one on a `deprecated` environment restores as recorded unless its
//! memory is retired or the operator selected that exact restore pair. With no
//! cluster default the policy narrows nothing, and every activation proceeds
//! as recorded.
//!
//! Shipped disabled behind [`RuntimeUpgradeAtActivation`]. The decision only
//! chooses what to ask the node for; the node re-checks the edge against its
//! compiled catalog and enforces its applied execution policy regardless.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use pplx_space_execution_spec::{
    ArtifactComponentKind, EnvironmentReference, INITIAL_FIRECRACKER_RUNTIME_VERSION,
    INITIAL_FIRECRACKER_STATE_FORMAT_VERSION, RuntimeKind,
};
use pplx_space_runtime_environment_policy_store::{
    RuntimeEnvironmentPolicy, RuntimeEnvironmentPolicyRecord, RuntimeEnvironmentState,
};
use pplx_space_sandbox_model::SandboxId;

#[cfg(test)]
mod tests;

/// Whether resume and start decide a runtime upgrade.
///
/// The API and cluster controller read the same settings. An explicit
/// restore pair takes precedence over the broad switch. Neither setting
/// overrides mandatory memory retirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RuntimeUpgradeAtActivation {
    #[default]
    Disabled,
    Enabled,
    /// Allow a cold restore from just this deprecated source to this default.
    RestoreOnly {
        from: EnvironmentReference,
        to: EnvironmentReference,
    },
}

impl RuntimeUpgradeAtActivation {
    /// `1`, `true`, `yes`, `on` or `enabled`, in any case, turns the decision
    /// on; unset or anything else keeps it off.
    pub const ENV: &'static str = "SPACE_RUNTIME_UPGRADE_AT_ACTIVATION_ENABLED";

    /// Explicit consent to discard RAM for one certified source,target pair.
    /// Leave the broad activation switch off during a restore-only rollout.
    pub const RESTORE_PAIR_ENV: &'static str = "SPACE_RUNTIME_UPGRADE_RESTORE_PAIR";

    pub fn from_enabled(enabled: bool) -> Self {
        if enabled {
            Self::Enabled
        } else {
            Self::Disabled
        }
    }

    pub fn from_env() -> Self {
        Self::from_settings(
            std::env::var(Self::RESTORE_PAIR_ENV),
            pplx_space_env_vars::env_flag_var(Self::ENV, false),
        )
    }

    fn from_settings(pair: Result<String, std::env::VarError>, broad: bool) -> Self {
        match pair {
            Ok(pair) => Self::restore_pair(&pair),
            Err(std::env::VarError::NotPresent) => Self::from_enabled(broad),
            Err(std::env::VarError::NotUnicode(_)) => Self::Disabled,
        }
    }

    fn restore_pair(raw: &str) -> Self {
        let Some((from, to)) = raw.split_once(',') else {
            return Self::Disabled;
        };
        let (from, to) = (from.trim(), to.trim());
        if !from.starts_with("sha256:") || !to.starts_with("sha256:") {
            return Self::Disabled;
        }
        match (from.parse(), to.parse()) {
            (Ok(from), Ok(to)) if from != to => Self::RestoreOnly { from, to },
            _ => Self::Disabled,
        }
    }

    pub fn enables(self, activation: UpgradeActivation) -> bool {
        self == Self::Enabled
            || (matches!(self, Self::RestoreOnly { .. })
                && activation == UpgradeActivation::Restore)
    }

    /// Only the broad mode may initiate a separate runtime upgrade.
    pub fn is_enabled(self) -> bool {
        self == Self::Enabled
    }
}

/// The activation being decided.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum UpgradeActivation {
    /// A stopped sandbox starts: its last execution's environment is the one
    /// it would boot under.
    Start,
    /// A suspended sandbox resumes: its checkpoint's producer is the one that
    /// would load it.
    Restore,
}

impl UpgradeActivation {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Restore => "restore",
        }
    }
}

/// The one spelling a runtime name has inside the decision: its
/// [`RuntimeKind`] identifier (`firecracker`), which execution metadata and
/// the catalog use. The legacy identity columns a node publishes
/// (`sandbox_observed_states.runtime`, `snapshots.runtime`) hold the kind's
/// alias (`fc`) instead, so comparing them as written never matches. Every
/// runtime name read into a [`RecordedExecution`] or a [`CatalogEnvironment`]
/// passes through here. A name no [`RuntimeKind`] knows is kept as written,
/// so it matches only the same spelling.
pub fn canonical_runtime(name: String) -> String {
    RuntimeKind::parse(&name).map_or(name, |kind| kind.as_str().to_owned())
}

/// An execution as the control plane recorded it: the binding, when the
/// record has one, and the legacy identity columns otherwise.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RecordedExecution {
    /// `execution_metadata.environment`, unparsed.
    pub environment: Option<String>,
    /// Set when `execution_metadata` is malformed, so [`attribute`] fails closed.
    pub malformed: bool,
    /// In its [`canonical_runtime`] spelling.
    pub runtime: Option<String>,
    pub runtime_version: Option<String>,
    /// The version of the record's kernel component.
    pub kernel_version: Option<String>,
    pub state_format_name: Option<String>,
    pub state_format_version: Option<String>,
}

impl RecordedExecution {
    /// The execution a stored record describes: its `execution_metadata`
    /// document and the legacy identity columns beside it. Read leniently for
    /// absent optional fields: an explicit string `environment` binding is
    /// preserved independently of `components`, while non-object metadata, a
    /// non-string `environment`, or malformed component entries set
    /// `malformed` so unbound [`attribute`] fails closed.
    pub fn from_record(
        execution_metadata: Option<&serde_json::Value>,
        runtime: Option<String>,
        runtime_version: Option<String>,
        state_format_name: Option<String>,
        state_format_version: Option<String>,
    ) -> Self {
        let (environment, kernel_version, malformed) = match execution_metadata {
            None => (None, None, false),
            Some(metadata) => parse_execution_metadata(metadata),
        };
        Self {
            environment,
            malformed,
            // The node publishes the legacy column under the runtime's alias
            // (`fc`), the catalog under its identifier.
            runtime: runtime.map(canonical_runtime),
            runtime_version,
            kernel_version,
            state_format_name,
            state_format_version,
        }
    }
}

fn parse_execution_metadata(
    metadata: &serde_json::Value,
) -> (Option<String>, Option<String>, bool) {
    let Some(object) = metadata.as_object() else {
        return (None, None, true);
    };
    let environment = match object.get("environment") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(v)) => Some(v.clone()),
        Some(_) => return (None, None, true),
    };
    match parse_kernel_version(object) {
        Ok(kernel_version) => (environment, kernel_version, false),
        Err(()) => (environment, None, true),
    }
}

fn parse_kernel_version(
    object: &serde_json::Map<String, serde_json::Value>,
) -> Result<Option<String>, ()> {
    let mut kernel_version = None;
    let mut seen_kernel = false;
    match object.get("components") {
        None | Some(serde_json::Value::Null) => {}
        Some(serde_json::Value::Array(components)) => {
            for component in components {
                let obj = component.as_object().ok_or(())?;
                let kind = obj
                    .get("kind")
                    .and_then(serde_json::Value::as_str)
                    .ok_or(())?;
                if kind == ArtifactComponentKind::Kernel.as_str() {
                    if std::mem::replace(&mut seen_kernel, true) {
                        return Err(());
                    }
                    kernel_version = match obj.get("version") {
                        None | Some(serde_json::Value::Null) => None,
                        Some(serde_json::Value::String(v)) if !v.is_empty() => Some(v.clone()),
                        Some(_) => return Err(()),
                    };
                }
            }
        }
        Some(_) => return Err(()),
    }
    Ok(kernel_version)
}

/// One row of the environment catalog, `runtime_environments`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogEnvironment {
    pub reference: EnvironmentReference,
    /// In its [`canonical_runtime`] spelling.
    pub runtime: String,
    pub runtime_version: String,
    pub kernel_version: String,
    pub state_format_name: String,
    pub state_format_version: String,
    /// Environments this one can be cold-boot upgraded to.
    pub upgrade_edges: BTreeSet<EnvironmentReference>,
    /// Upgrade edges whose target also loads this one's checkpoints.
    pub memory_edges: BTreeSet<EnvironmentReference>,
}

impl CatalogEnvironment {
    /// The environment a catalog row stores, its references parsed. The
    /// first reference that doesn't parse, the row's own or an edge's, is the
    /// error, with its text.
    pub fn from_row(
        row: pplx_space_runtime_environment_catalog_store::CatalogEnvironmentRow,
    ) -> Result<Self, InvalidCatalogReference> {
        let parse = |value: String| {
            value
                .parse()
                .map_err(|source| InvalidCatalogReference { value, source })
        };
        Ok(Self {
            reference: parse(row.environment_ref)?,
            runtime: canonical_runtime(row.runtime),
            runtime_version: row.runtime_version,
            kernel_version: row.kernel_version,
            state_format_name: row.state_format_name,
            state_format_version: row.state_format_version,
            upgrade_edges: row
                .upgrade_edges
                .into_iter()
                .map(parse)
                .collect::<Result<_, _>>()?,
            memory_edges: row
                .memory_edges
                .into_iter()
                .map(parse)
                .collect::<Result<_, _>>()?,
        })
    }
}

/// A catalog row holds a reference that doesn't parse.
#[derive(Debug, thiserror::Error)]
#[error("runtime_environments holds an invalid reference {value:?}: {source}")]
pub struct InvalidCatalogReference {
    pub value: String,
    #[source]
    pub source: pplx_space_content_digest::DigestParseError,
}

/// The environment `recorded` ran under, as far as the control plane can tell
/// without the node's boot-component digests.
///
/// A bound record names its environment. An unbound one is attributed as
/// narrowly as the control plane can approach node-manager, which applies an
/// environment's eligibility to unbound work only when that work matches the
/// environment's definition exactly, boot-component digests included, and
/// runs any other unbound record as a historical contract while the cluster
/// permits legacy unbound work. The catalog carries no digests, so an unbound
/// record counts only when it carries every identity field and they match
/// exactly one catalog environment. A record that matches here but not on the
/// node fails closed there: the node's upgrade finds no certified edge from
/// it and refuses before the fence. A record from before
/// execution metadata, with no runtime or state-format version, counts as the
/// stock E0 identity (Firecracker 1.15.1 with format 9.0.0, the
/// `INITIAL_FIRECRACKER_*` constants) only when `legacy_unbound_allowed` is
/// `Some(false)`, where node-manager admits such a checkpoint only as E0; a
/// kernel the record names must match too, and none is assumed. Everything
/// else is attributed to nothing: the activation proceeds as recorded and the
/// node decides, as it would without this module.
pub fn attribute(
    recorded: &RecordedExecution,
    catalog: &[CatalogEnvironment],
    legacy_unbound_allowed: Option<bool>,
) -> Option<EnvironmentReference> {
    if let Some(environment) = &recorded.environment {
        return environment.parse().ok();
    }
    if recorded.malformed {
        return None;
    }
    if let (
        Some(runtime),
        Some(runtime_version),
        Some(kernel_version),
        Some(state_format_name),
        Some(state_format_version),
    ) = (
        &recorded.runtime,
        &recorded.runtime_version,
        &recorded.kernel_version,
        &recorded.state_format_name,
        &recorded.state_format_version,
    ) {
        return only_match(catalog, |environment| {
            &environment.runtime == runtime
                && &environment.runtime_version == runtime_version
                && &environment.kernel_version == kernel_version
                && &environment.state_format_name == state_format_name
                && &environment.state_format_version == state_format_version
        });
    }
    let pre_metadata =
        recorded.runtime_version.is_none() && recorded.state_format_version.is_none();
    if !pre_metadata || legacy_unbound_allowed != Some(false) {
        return None;
    }
    let agrees =
        |recorded: Option<&str>, catalog: &str| recorded.is_none_or(|value| value == catalog);
    only_match(catalog, |environment| {
        environment.runtime_version == INITIAL_FIRECRACKER_RUNTIME_VERSION
            && environment.state_format_version == INITIAL_FIRECRACKER_STATE_FORMAT_VERSION
            && agrees(recorded.runtime.as_deref(), &environment.runtime)
            && agrees(
                recorded.kernel_version.as_deref(),
                &environment.kernel_version,
            )
            && agrees(
                recorded.state_format_name.as_deref(),
                &environment.state_format_name,
            )
    })
}

/// The one catalog environment `matches` accepts, if exactly one does.
fn only_match(
    catalog: &[CatalogEnvironment],
    matches: impl Fn(&CatalogEnvironment) -> bool,
) -> Option<EnvironmentReference> {
    let mut found = catalog.iter().filter(|environment| matches(environment));
    let first = found.next()?;
    found.next().is_none().then_some(first.reference)
}

/// Why an environment's sandboxes are moved off it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum UpgradeCause {
    /// The environment is `blocked`.
    Blocked,
    /// The environment has no state while the cluster has a default, so no
    /// node executes it. Only stopped sandboxes move: nothing an operator
    /// wrote names the environment, so nothing consents to losing a
    /// suspended sandbox's memory.
    Unlisted,
    /// The environment is `deprecated`; only stopped sandboxes move.
    Deprecated,
    /// The environment is `deprecated` or `blocked` and an operator retired its
    /// checkpoint memory, so suspended sandboxes drop their memory at restore
    /// time instead of resuming on it.
    MemoryRetired,
}

impl UpgradeCause {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Blocked => "blocked",
            Self::Unlisted => "unlisted",
            Self::Deprecated => "deprecated",
            Self::MemoryRetired => "memory_retired",
        }
    }
}

impl fmt::Display for UpgradeCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A move from `from` to the cluster default `to`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EnvironmentMove {
    pub from: EnvironmentReference,
    pub to: EnvironmentReference,
    pub cause: UpgradeCause,
}

/// A disk boot during ordinary restore. Unlike an environment move, this
/// doesn't authorize a worker upgrade or carry an upgrade operation ID.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ColdBootRestore {
    pub from: EnvironmentReference,
    pub to: EnvironmentReference,
}

/// What an activation does about its runtime.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimePlan {
    /// Start or restore under the recorded environment.
    AsRecorded,
    /// Restore as usual; a memory edge lets the node load the checkpoint
    /// under the default.
    RestoreOnDefault(EnvironmentMove),
    /// Restore the selected checkpoint's disk without loading RAM or VM state.
    ColdBootRestore(ColdBootRestore),
    /// Drop checkpoint memory under the restore lease and pin the disk artifact,
    /// parking `suspended` (`503`) until disk-only cold boot lands.
    DropMemoryAndColdBoot(EnvironmentMove),
    /// Cold-boot the disk under the default by the node's runtime upgrade.
    ColdBootUpgrade(EnvironmentMove),
    /// No certified edge reaches the default from an environment that may not
    /// execute: refuse the activation.
    Stranded(EnvironmentMove),
}

impl RuntimePlan {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AsRecorded => "as_recorded",
            Self::RestoreOnDefault(_) => "restore_on_default",
            Self::ColdBootRestore(_) => "cold_boot_restore",
            Self::DropMemoryAndColdBoot(_) => "drop_memory_and_cold_boot",
            Self::ColdBootUpgrade(_) => "cold_boot_upgrade",
            Self::Stranded(_) => "stranded",
        }
    }
}

impl RuntimeUpgradeAtActivation {
    /// Plan an automatic activation. Retirement is mandatory even when
    /// automatic upgrades are disabled. Never widen a pair to a new default.
    pub fn plan(
        self,
        policy: &RuntimeEnvironmentPolicy,
        retired: &BTreeSet<EnvironmentReference>,
        activation: UpgradeActivation,
        from: EnvironmentReference,
        catalog: Option<&CatalogEnvironment>,
    ) -> RuntimePlan {
        if self == Self::Enabled
            || (activation == UpgradeActivation::Restore && retired.contains(&from))
        {
            return decide(policy, retired, activation, from, catalog);
        }
        if let Self::RestoreOnly { from: source, to } = self
            && activation == UpgradeActivation::Restore
            && from == source
            && policy.default_environment == Some(to)
            && policy.environments.get(&from) == Some(&RuntimeEnvironmentState::Deprecated)
            && policy.environments.get(&to) == Some(&RuntimeEnvironmentState::Allowed)
            && catalog.is_some_and(|row| row.reference == from && row.upgrade_edges.contains(&to))
        {
            return RuntimePlan::ColdBootRestore(ColdBootRestore { from, to });
        }
        RuntimePlan::AsRecorded
    }
}

/// Decide what `activation` does about a sandbox that last ran under `from`.
/// `from_catalog` is `from`'s catalog row, whose edges are the certified ones;
/// an environment missing from the catalog has none.
pub fn decide(
    policy: &RuntimeEnvironmentPolicy,
    memory_retired_environments: &BTreeSet<EnvironmentReference>,
    activation: UpgradeActivation,
    from: EnvironmentReference,
    from_catalog: Option<&CatalogEnvironment>,
) -> RuntimePlan {
    // Without a default the policy narrows nothing on any node.
    let Some(to) = policy.default_environment else {
        return RuntimePlan::AsRecorded;
    };
    let is_memory_retired = memory_retired_environments.contains(&from);
    // The default is always `allowed`, which the store and the policy's
    // foreign key both enforce, so a sandbox on it stays.
    let cause = match policy.environments.get(&from) {
        Some(RuntimeEnvironmentState::Allowed) => return RuntimePlan::AsRecorded,
        // A deprecated environment still executes: a suspended sandbox
        // restores on it, keeping its memory, until an operator retires that
        // environment's memory.
        Some(RuntimeEnvironmentState::Deprecated) if activation == UpgradeActivation::Restore => {
            if !is_memory_retired {
                return RuntimePlan::AsRecorded;
            }
            UpgradeCause::MemoryRetired
        }
        Some(RuntimeEnvironmentState::Deprecated) => UpgradeCause::Deprecated,
        Some(RuntimeEnvironmentState::Blocked)
            if activation == UpgradeActivation::Restore && is_memory_retired =>
        {
            UpgradeCause::MemoryRetired
        }
        Some(RuntimeEnvironmentState::Blocked) => UpgradeCause::Blocked,
        None => UpgradeCause::Unlisted,
    };
    let to_default = EnvironmentMove { from, to, cause };
    let memory_edge =
        from_catalog.is_some_and(|environment| environment.memory_edges.contains(&to));
    let upgrade_edge =
        from_catalog.is_some_and(|environment| environment.upgrade_edges.contains(&to));
    // Only a non-memory-retired environment can restore checkpoint memory onto
    // `default` via a `memory_edge`; `memory_retired` sheds VM memory instead.
    if activation == UpgradeActivation::Restore
        && cause != UpgradeCause::MemoryRetired
        && memory_edge
    {
        RuntimePlan::RestoreOnDefault(to_default)
    } else if upgrade_edge
        && activation == UpgradeActivation::Restore
        && cause == UpgradeCause::MemoryRetired
    {
        RuntimePlan::DropMemoryAndColdBoot(to_default)
    } else if upgrade_edge
        // A cold boot discards a suspended sandbox's memory, which only an
        // operator's block of the environment consents to. Without one, the
        // sandbox is stranded until the operator allows its environment or
        // blocks it.
        && (activation == UpgradeActivation::Start || cause == UpgradeCause::Blocked)
    {
        RuntimePlan::ColdBootUpgrade(to_default)
    } else if cause == UpgradeCause::Deprecated {
        // Still executes; without an edge it starts where it is.
        RuntimePlan::AsRecorded
    } else {
        RuntimePlan::Stranded(to_default)
    }
}

/// Names one upgrade so a retry reuses it: the same sandbox, move, cause and
/// activation subject always name the same operation, and anything that
/// changes what is upgraded (a newer checkpoint, a later execution) or the
/// authorization it runs under names a new one.
const OPERATION_NAMESPACE: uuid::Uuid = uuid::uuid!("2f1d8f0e-6c0b-4c4b-9a37-9c4f1d3b7e52");

impl EnvironmentMove {
    /// What the upgrade runs under: the environment's state. A suspended
    /// sandbox's memory may be lost under a block or memory retirement.
    pub fn authorization(
        &self,
        activation: UpgradeActivation,
    ) -> pplx_space_sbx_mgr_client::proto::RuntimeUpgradeAuthorization {
        let state = match self.cause {
            UpgradeCause::MemoryRetired => "memory retired",
            _ => self.cause.as_str(),
        };
        pplx_space_sbx_mgr_client::proto::RuntimeUpgradeAuthorization {
            authorization_id: format!("runtime-environment-{}:{}", self.cause, self.from),
            reason: format!(
                "environment {} is {state}; {} moves to the cluster default {}",
                self.from,
                activation.as_str(),
                self.to
            ),
            memory_loss: activation == UpgradeActivation::Restore
                && matches!(
                    self.cause,
                    UpgradeCause::Blocked | UpgradeCause::MemoryRetired
                ),
        }
    }

    /// The operation id for upgrading `sandbox_id` at `activation`, where
    /// `subject` identifies what is booted: the checkpoint for a restore,
    /// the recorded execution for a start. The upgrade leaves the sandbox
    /// started; one that leaves it stopped names a fresh operation per
    /// decision (`DecidedUpgrade::pod_upgrade`).
    pub fn operation_id(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        subject: &str,
    ) -> uuid::Uuid {
        self.operation_id_at_epoch(sandbox_id, activation, subject, 0)
    }

    /// [`Self::operation_id`] at `fence_epoch`. Epoch `0` preserves the exact
    /// pre-fence UUIDv5 derivation; each fence abandonment (`fence_epoch > 0`)
    /// folds `/fence:{fence_epoch}` into the subject so the next retry mints a
    /// deterministic fresh operation ID without losing retry idempotence within
    /// the new epoch.
    pub fn operation_id_at_epoch(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        subject: &str,
        fence_epoch: u64,
    ) -> uuid::Uuid {
        if fence_epoch == 0 {
            self.named_operation(sandbox_id, activation.as_str(), subject)
        } else {
            self.named_operation(
                sandbox_id,
                activation.as_str(),
                &format!("{subject}/fence:{fence_epoch}"),
            )
        }
    }

    fn named_operation(&self, sandbox_id: SandboxId, label: &str, subject: &str) -> uuid::Uuid {
        uuid::Uuid::new_v5(
            &OPERATION_NAMESPACE,
            // The cause names the authorization, which a retry must repeat.
            format!(
                "{sandbox_id}/{label}/{}/{}/{}/{subject}",
                self.cause, self.from, self.to
            )
            .as_bytes(),
        )
    }
}

/// Whether `policy` currently retires checkpoint memory for any environment.
pub fn has_memory_retired_environment(policy: &RuntimeEnvironmentPolicyRecord) -> bool {
    !policy.memory_retired_environments.is_empty()
}

/// Refusal for an unattributed restore while any environment has
/// `memory_retired = true` (nodes can still load retired memory via
/// `memory_edges`).
pub fn unattributed_memory_retired_error(
    sandbox_id: SandboxId,
    policy: &RuntimeEnvironmentPolicyRecord,
) -> super::SubstrateError {
    let retired = policy
        .memory_retired_environments
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    super::SubstrateError::FailedPrecondition {
        message: format!(
            "sandbox {sandbox_id} cannot restore because its checkpoint cannot be attributed to a \
             catalog environment while environment(s) [{retired}] have retired checkpoint memory; \
             unretire with PUT /admin/api/v1/runtime-environments/{{env}}/memory \
             (action: \"unretire\", moving the environment to deprecated first if blocked)"
        ),
    }
}

/// The refusal for a stranded sandbox. Not retryable: it holds until an
/// operator allows or unretires the environment, certifies an edge or changes
/// the default.
pub fn stranded_error(sandbox_id: SandboxId, stranded: EnvironmentMove) -> super::SubstrateError {
    let (state, remedy) = match stranded.cause {
        UpgradeCause::MemoryRetired => (
            "memory retired",
            format!(
                "an operator must unretire its memory with \
                 PUT /admin/api/v1/runtime-environments/{}/memory (action: \"unretire\", \
                 moving a blocked environment back to deprecated first if needed) \
                 or certify an upgrade edge",
                stranded.from
            ),
        ),
        _ => (
            stranded.cause.as_str(),
            "an operator must allow the environment or certify an edge".to_owned(),
        ),
    };
    super::SubstrateError::FailedPrecondition {
        message: format!(
            "sandbox {sandbox_id} last ran under execution environment {}, which is {state} and has \
             no certified upgrade edge to the cluster default {}; {remedy}",
            stranded.from, stranded.to
        ),
    }
}

/// Outcome of an inline restore-time memory drop under an owned restore lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RestoreMemoryDropOutcome {
    Dropped,
    AlreadyDropped,
    NotEligible { reason: String, retryable: bool },
}

/// Converts a `restoring` sandbox's full checkpoint into a `disk` `stop` pin.
///
/// `Dropped` atomically parks the row back in `suspended` and clears
/// `restore_lease_token` (`AlreadyDropped` reports a row already parked on a
/// `disk` pin); `NotEligible` and `Err` leave lease parking or release to the
/// caller.
#[tonic::async_trait]
pub trait RestoreMemoryDrop: Send + Sync {
    async fn drop_for_restore(
        &self,
        db: &pplx_space_postgres_pool::Db,
        sandbox_id: SandboxId,
        restore_lease_token: uuid::Uuid,
        retiring_environment: Option<EnvironmentReference>,
    ) -> Result<RestoreMemoryDropOutcome, super::SubstrateError>;
}

/// What [`super::SubstrateAdapter::upgrade_stopped_runtime`] did to a stopped
/// sandbox, which it leaves stopped either way.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoppedRuntimeUpgrade {
    /// The decision keeps the sandbox on the environment it last ran under:
    /// nothing was placed or booted.
    AsRecorded,
    /// The node booted the sandbox's disk under the cluster default and
    /// stopped it again, or found it already there. The sandbox then records
    /// that environment, so a retry decides to keep it and answers
    /// [`Self::AsRecorded`], placing nothing.
    Upgraded {
        target: EnvironmentReference,
        operation_id: uuid::Uuid,
    },
}

/// How long a policy read is reused. Activations read the policy on every
/// resume and start, which a short reuse keeps off the database; a policy
/// change reaches activations within this long, and nodes enforce it on
/// their own regardless.
pub const POLICY_CACHE_TTL: Duration = Duration::from_secs(5);

/// A policy record and when it was read.
type CachedPolicy = (tokio::time::Instant, Arc<RuntimeEnvironmentPolicyRecord>);

#[derive(Debug, Default)]
struct RuntimePolicyCacheInner {
    invalidation_epoch: AtomicU64,
    cached: tokio::sync::Mutex<(u64, Option<CachedPolicy>)>,
}

/// Process-local [`RuntimeEnvironmentPolicyRecord`] cache shared across clones.
#[derive(Clone, Debug, Default)]
pub struct RuntimePolicyCache {
    inner: Arc<RuntimePolicyCacheInner>,
}

impl RuntimePolicyCache {
    /// Return a cached policy within [`POLICY_CACHE_TTL`], or read and cache a fresh one.
    pub async fn get<F, Fut, E>(&self, read: F) -> Result<Arc<RuntimeEnvironmentPolicyRecord>, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<RuntimeEnvironmentPolicyRecord, E>>,
    {
        // Held across the read, so concurrent activations share one.
        let mut guard = self.inner.cached.lock().await;
        let epoch_before = self.inner.invalidation_epoch.load(Ordering::Acquire);
        if guard.0 == epoch_before
            && let Some((read_at, policy)) = guard.1.as_ref()
            && read_at.elapsed() < POLICY_CACHE_TTL
        {
            return Ok(Arc::clone(policy));
        }
        let policy = Arc::new(read().await?);
        if self.inner.invalidation_epoch.load(Ordering::Acquire) == epoch_before {
            *guard = (
                epoch_before,
                Some((tokio::time::Instant::now(), Arc::clone(&policy))),
            );
        }
        Ok(policy)
    }

    /// Read a fresh policy without holding the mutex across I/O, caching monotonic updates.
    pub async fn refresh<F, Fut, E>(
        &self,
        read: F,
    ) -> Result<Arc<RuntimeEnvironmentPolicyRecord>, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<RuntimeEnvironmentPolicyRecord, E>>,
    {
        let epoch_before = self.inner.invalidation_epoch.load(Ordering::Acquire);
        let policy = Arc::new(read().await?);
        let mut guard = self.inner.cached.lock().await;
        if self.inner.invalidation_epoch.load(Ordering::Acquire) == epoch_before
            && (guard.0 != epoch_before
                || guard.1.as_ref().is_none_or(|(_, existing)| {
                    policy.policy.generation >= existing.policy.generation
                }))
        {
            *guard = (
                epoch_before,
                Some((tokio::time::Instant::now(), Arc::clone(&policy))),
            );
        }
        Ok(policy)
    }

    /// Clear the cached policy synchronously so the next activation reads the
    /// store directly.
    pub fn invalidate(&self) {
        let epoch = self
            .inner
            .invalidation_epoch
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);
        if let Ok(mut guard) = self.inner.cached.try_lock() {
            *guard = (epoch, None);
        }
    }
}
