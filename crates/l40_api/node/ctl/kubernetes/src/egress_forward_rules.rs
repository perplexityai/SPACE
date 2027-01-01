//! Publishes [`EGRESS_FORWARD_RULES_NODE_LABEL`] on this worker's Node while
//! the node can run sandboxes whose policies carry egress forward rules: the
//! installed shim lists [`SHIM_EGRESS_FORWARD_RULES_CAPABILITY`] in its
//! `--print-capabilities` answer, and Sandbox Manager serves guarded lifecycle
//! v2, accepts forward rules and has a gateway that enforces them. Otherwise
//! the label is removed. The label is re-checked every poll interval, by a
//! task of its own.
//!
//! [`ManagerAssumption::ForwardRules`] takes Sandbox Manager's two forward
//! rules answers as served whenever its read answers in time; the shim's
//! answer and guarded lifecycle v2 are still read.

use std::path::{Path, PathBuf};
use std::time::Duration;

use futures_util::future::BoxFuture;
use k8s_openapi::api::core::v1::Node;
use kube::api::{Patch, PatchParams};
use kube::{Api, Client};
use pplx_space_capability_probe::{BinaryIdentity, binary_identity, probe_capabilities};
use pplx_space_sandbox_pod::{
    EGRESS_FORWARD_RULES_NODE_LABEL, EGRESS_FORWARD_RULES_NODE_LABEL_VALUE as LABEL_VALUE,
};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use super::node_watch;

/// Whether node-ctl publishes the label. Off by default.
pub const PUBLISH_LABEL_ENV: &str = "SPACE_NODECTL_PUBLISH_EGRESS_FORWARD_RULES_LABEL";
/// The shim binary whose `--print-capabilities` answer is read.
pub const SHIM_PATH_ENV: &str = "SPACE_NODECTL_SHIM_CAPABILITIES_PATH";
/// Where the shim is installed on a worker.
pub const DEFAULT_SHIM_PATH: &str = "/usr/local/lib/space/containerd-shim-space-v2";
/// The shim capability that says it delivers forward rules through guarded
/// calls only, and for an annotated Pod wakes with GuardedWake and names
/// kubelet's pod UID when it prepares a teardown.
pub const SHIM_EGRESS_FORWARD_RULES_CAPABILITY: &str = "egress_forward_rules_v2";

const FIELD_MANAGER: &str = "space-node-ctl-egress-forward-rules";

/// How long the shim check may take, binary identity included.
const SHIM_CHECK_TIMEOUT: Duration = Duration::from_secs(2);
/// How long Sandbox Manager's three health answers may take together.
const MANAGER_READ_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the Node write may take, a merge patch removal included.
const APPLY_TIMEOUT: Duration = Duration::from_secs(10);

/// What Sandbox Manager's health service says it serves. A service that
/// isn't reported serving, or no answer, is `false`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ManagerAnswer {
    pub guarded_lifecycle_v2: bool,
    pub accepts_forward_rules: bool,
    pub enforces_forward_rules: bool,
}

impl ManagerAnswer {
    /// This answer with both forward rules services taken as served.
    fn assuming_forward_rules(self) -> Self {
        Self {
            accepts_forward_rules: true,
            enforces_forward_rules: true,
            ..self
        }
    }
}

/// What the label decision takes from Sandbox Manager's answer as read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ManagerAssumption {
    /// Every input as read.
    #[default]
    None,
    /// `accepts_forward_rules` and `enforces_forward_rules` as served when
    /// the read answers within its bound; `guarded_lifecycle_v2` as read.
    ForwardRules,
}

/// Reads [`ManagerAnswer`] from Sandbox Manager.
pub trait ManagerServices: Send + Sync + 'static {
    fn read(&self) -> BoxFuture<'_, ManagerAnswer>;
}

/// Whether the installed shim delivers forward rules.
trait ShimCapabilities: Send {
    fn delivers_forward_rules(&mut self) -> BoxFuture<'_, bool>;
}

/// The label on this worker's Node.
trait NodeLabel: Send + Sync {
    /// The label's value on the cached Node: `None` while the cache has no
    /// Node, `Some(None)` when the cached Node has no label.
    fn cached(&self) -> Option<Option<String>>;
    /// Apply the label (`set`) or an apply without it, which removes the
    /// label only where no other field manager also set it. Returns the
    /// label's value on the Node the apply returned.
    fn apply(&self, set: bool) -> BoxFuture<'_, Result<Option<String>, String>>;
    /// Remove the label whichever field managers set it, with a merge patch
    /// that sets it to null. Returns the label's value on the Node the patch
    /// returned.
    fn remove(&self) -> BoxFuture<'_, Result<Option<String>, String>>;
}

/// The label on the Node `node_name`, written with its own field manager.
pub struct KubeNodeLabel {
    kube: Client,
    node_name: String,
    node_cache: node_watch::NodeMetadataCache,
}

impl KubeNodeLabel {
    pub(crate) fn new(
        kube: Client,
        node_name: String,
        node_cache: node_watch::NodeMetadataCache,
    ) -> Self {
        Self {
            kube,
            node_name,
            node_cache,
        }
    }

    /// The Node the label is written on.
    pub fn node_name(&self) -> &str {
        &self.node_name
    }
}

impl NodeLabel for KubeNodeLabel {
    fn cached(&self) -> Option<Option<String>> {
        self.node_cache.metadata().map(|metadata| {
            metadata
                .labels
                .get(EGRESS_FORWARD_RULES_NODE_LABEL)
                .cloned()
        })
    }

    fn apply(&self, set: bool) -> BoxFuture<'_, Result<Option<String>, String>> {
        Box::pin(async move {
            let nodes: Api<Node> = Api::all(self.kube.clone());
            nodes
                .patch(
                    &self.node_name,
                    &PatchParams::apply(FIELD_MANAGER).force(),
                    &Patch::Apply(label_apply(&self.node_name, set)),
                )
                .await
                .map(|node| label_on(&node))
                .map_err(|error| error.to_string())
        })
    }

    fn remove(&self) -> BoxFuture<'_, Result<Option<String>, String>> {
        Box::pin(async move {
            let nodes: Api<Node> = Api::all(self.kube.clone());
            let params = PatchParams {
                field_manager: Some(FIELD_MANAGER.to_owned()),
                ..PatchParams::default()
            };
            nodes
                .patch(&self.node_name, &params, &Patch::Merge(label_removal()))
                .await
                .map(|node| label_on(&node))
                .map_err(|error| error.to_string())
        })
    }
}

fn label_on(node: &Node) -> Option<String> {
    node.metadata
        .labels
        .as_ref()?
        .get(EGRESS_FORWARD_RULES_NODE_LABEL)
        .cloned()
}

fn label_removal() -> serde_json::Value {
    serde_json::json!({
        "metadata": {
            "labels": { EGRESS_FORWARD_RULES_NODE_LABEL: null },
        }
    })
}

fn label_apply(node_name: &str, set: bool) -> serde_json::Value {
    let labels: serde_json::Map<String, serde_json::Value> = set
        .then(|| {
            (
                EGRESS_FORWARD_RULES_NODE_LABEL.to_owned(),
                LABEL_VALUE.into(),
            )
        })
        .into_iter()
        .collect();
    serde_json::json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": node_name,
            "labels": labels,
        }
    })
}

/// The shim at a path, and its last answer, kept while the file the path
/// resolves to is unchanged. Only an answer is kept: a probe that gave none
/// runs again on the next check.
struct InstalledShim {
    program: PathBuf,
    answered: Option<(BinaryIdentity, bool)>,
}

impl InstalledShim {
    fn new(program: PathBuf) -> Self {
        Self {
            program,
            answered: None,
        }
    }
}

impl ShimCapabilities for InstalledShim {
    fn delivers_forward_rules(&mut self) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let Some(before) = binary_identity(&self.program).await else {
                self.answered = None;
                return false;
            };
            if let Some((identity, delivers)) = &self.answered
                && *identity == before
            {
                return *delivers;
            }
            self.answered = None;
            let capabilities = probe_capabilities(before.path()).await;
            // An answer counts only for the file it came from.
            if binary_identity(&self.program).await.as_ref() != Some(&before) {
                return false;
            }
            let Some(capabilities) = capabilities else {
                return false;
            };
            let delivers = capabilities.contains(SHIM_EGRESS_FORWARD_RULES_CAPABILITY);
            self.answered = Some((before, delivers));
            delivers
        })
    }
}

/// The first input that keeps the label off, in the order they're checked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Missing {
    ShimForwardRules,
    GuardedLifecycleV2,
    AcceptsForwardRules,
    EnforcesForwardRules,
}

impl Missing {
    fn as_str(self) -> &'static str {
        match self {
            Self::ShimForwardRules => "shim_egress_forward_rules",
            Self::GuardedLifecycleV2 => "sandbox_manager_guarded_lifecycle_v2",
            Self::AcceptsForwardRules => "sandbox_manager_accepts_forward_rules",
            Self::EnforcesForwardRules => "sandbox_manager_enforces_forward_rules",
        }
    }
}

fn first_missing(shim: bool, manager: ManagerAnswer) -> Option<Missing> {
    [
        (shim, Missing::ShimForwardRules),
        (manager.guarded_lifecycle_v2, Missing::GuardedLifecycleV2),
        (manager.accepts_forward_rules, Missing::AcceptsForwardRules),
        (
            manager.enforces_forward_rules,
            Missing::EnforcesForwardRules,
        ),
    ]
    .into_iter()
    .find_map(|(holds, missing)| (!holds).then_some(missing))
}

/// This task's last write. Only a write that returned success is `Set` or
/// `Removed`; one that failed or timed out may or may not have applied, and a
/// removal after which the Node still has the label failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LastWrite {
    Never,
    Set,
    Removed,
    Unknown,
}

/// Whether to apply `set` this pass. A write is skipped only when the cached
/// Node already shows the desired label and this task's last write, if it
/// made one, was that same write. With no cached Node, a removal waits while
/// publishing is off; otherwise the write is sent.
fn needs_write(publish: bool, set: bool, cached: Option<&Option<String>>, last: LastWrite) -> bool {
    let Some(label) = cached else {
        return publish;
    };
    if set {
        !(label.as_deref() == Some(LABEL_VALUE)
            && matches!(last, LastWrite::Never | LastWrite::Set))
    } else {
        !(label.is_none() && matches!(last, LastWrite::Never | LastWrite::Removed))
    }
}

/// One worker's label publisher: the inputs it reads, the Node it writes and
/// what it last did.
struct Publisher<S, M, N> {
    publish: bool,
    assumption: ManagerAssumption,
    shim: S,
    manager: M,
    node: N,
    last_write: LastWrite,
    decision: Option<Option<Missing>>,
    last_error: Option<String>,
}

impl<S: ShimCapabilities, M: ManagerServices, N: NodeLabel> Publisher<S, M, N> {
    fn new(publish: bool, assumption: ManagerAssumption, shim: S, manager: M, node: N) -> Self {
        Self {
            publish,
            assumption,
            shim,
            manager,
            node,
            last_write: LastWrite::Never,
            decision: None,
            last_error: None,
        }
    }

    /// Whether the label should be on: all four inputs hold. Off, nothing is
    /// read and the answer is no.
    async fn wanted(&mut self) -> bool {
        if !self.publish {
            return false;
        }
        let (shim, manager) = tokio::join!(
            tokio::time::timeout(SHIM_CHECK_TIMEOUT, self.shim.delivers_forward_rules()),
            tokio::time::timeout(MANAGER_READ_TIMEOUT, self.manager.read()),
        );
        let manager = match (manager, self.assumption) {
            (Ok(answer), ManagerAssumption::None) => answer,
            (Ok(answer), ManagerAssumption::ForwardRules) => answer.assuming_forward_rules(),
            (Err(_), _) => ManagerAnswer::default(),
        };
        let missing = first_missing(shim.unwrap_or(false), manager);
        if self.decision != Some(missing) {
            match missing {
                None => tracing::info!("egress forward rules node label wanted"),
                Some(missing) => tracing::info!(
                    missing = missing.as_str(),
                    "egress forward rules node label not wanted"
                ),
            }
            self.decision = Some(missing);
        } else {
            tracing::debug!(
                missing = missing.map(Missing::as_str),
                "egress forward rules node label decision unchanged"
            );
        }
        missing.is_none()
    }

    /// Apply `set`. A removal whose apply returns a Node that still has the
    /// label, because another field manager also set it, is finished with a
    /// merge patch; if the Node that returns still has it, the write failed.
    async fn write(&self, set: bool) -> Result<(), String> {
        let label = self.node.apply(set).await?;
        if set || label.is_none() {
            return Ok(());
        }
        tracing::info!(
            "egress forward rules node label kept by another field manager; removing it with a merge patch"
        );
        match self.node.remove().await? {
            None => Ok(()),
            Some(_) => Err("the Node still has the label after a merge patch removal".to_owned()),
        }
    }

    async fn pass(&mut self) {
        let set = self.wanted().await;
        let cached = self.node.cached();
        if !needs_write(self.publish, set, cached.as_ref(), self.last_write) {
            return;
        }
        let result = match tokio::time::timeout(APPLY_TIMEOUT, self.write(set)).await {
            Ok(result) => result,
            Err(_) => Err(format!("timed out after {}s", APPLY_TIMEOUT.as_secs())),
        };
        match result {
            Ok(()) => {
                let written = if set {
                    LastWrite::Set
                } else {
                    LastWrite::Removed
                };
                if self.last_write == written {
                    tracing::debug!(set, "egress forward rules node label applied again");
                } else {
                    tracing::info!(set, "egress forward rules node label applied");
                }
                self.last_write = written;
                self.last_error = None;
            }
            Err(error) => {
                if self.last_error.as_deref() == Some(error.as_str()) {
                    tracing::debug!(set, %error, "egress forward rules node label apply failed again");
                } else {
                    tracing::warn!(set, %error, "egress forward rules node label apply failed");
                }
                self.last_write = LastWrite::Unknown;
                self.last_error = Some(error);
            }
        }
    }
}

/// Run `publisher`'s pass at once and then every `interval`, until
/// `shutdown`, which stops it wherever it is. Shutdown leaves the label as
/// it is.
async fn run<S: ShimCapabilities, M: ManagerServices, N: NodeLabel>(
    mut publisher: Publisher<S, M, N>,
    interval: Duration,
    shutdown: CancellationToken,
) {
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            _ = ticks.tick() => {}
        }
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            () = publisher.pass() => {}
        }
    }
}

/// Spawn the label task. With `publish` off it reads no input and only
/// removes a label the cached Node still shows; it returns only once
/// `shutdown` is cancelled.
pub fn spawn(
    publish: bool,
    assumption: ManagerAssumption,
    shim_path: &Path,
    manager: impl ManagerServices,
    node: KubeNodeLabel,
    interval: Duration,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let publisher = Publisher::new(
        publish,
        assumption,
        InstalledShim::new(shim_path.to_path_buf()),
        manager,
        node,
    );
    tokio::spawn(run(publisher, interval, shutdown))
}

#[cfg(test)]
mod tests;
