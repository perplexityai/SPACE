use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::{SandboxLifecycle, is_tombstone};

/// What the admin response's `lifecycle` and `status` and the ECW sandbox
/// state are rendered from: the row's stored lifecycle and the status its node
/// last observed, kept apart so each surface decides how the two combine.
/// Native `/v1` state does not read it: it renders the stored lifecycle alone
/// (`public_sandbox_projection`).
///
/// Both stay raw strings. Rows carry lifecycles outside `SandboxLifecycle`
/// (`deleted`, or stray text), and the renders read padded, mixed-case
/// and unknown node statuses as they come.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SandboxStateInput {
    stored_lifecycle: Option<String>,
    observed_status: Option<String>,
    observation: Observation,
}

/// Whether the observed status describes the row's current execution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Observation {
    #[default]
    CurrentExecution,
    /// Published by a node other than the row's route node, such as the
    /// node the sandbox left or the one it was lost on.
    OtherNode,
}

/// Whether a terminal row reads as failed, or as stopped or deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalSandboxState {
    Failed,
    Stopped,
}

impl SandboxStateInput {
    /// `stored_lifecycle` is absent for a sandbox only a node reports;
    /// `observed_status` is absent without an observed record or when the
    /// record carries no status. The observation is taken to describe the
    /// row's current execution.
    pub fn new(stored_lifecycle: Option<String>, observed_status: Option<String>) -> Self {
        Self {
            stored_lifecycle,
            observed_status,
            observation: Observation::CurrentExecution,
        }
    }

    /// A row read with the status `observed_node` last published for it. The
    /// observation describes the row's current execution only when that node
    /// is `route_node`; the record carries no execution generation to
    /// compare. `route_node` is the node `Sandbox.active_node_id` names: the
    /// direct route's current node when the sandbox has one, otherwise the
    /// row's `active_node_id` column (the response row coalesces the two).
    /// Where those differ, the row is usually `failed` or `suspended`, which
    /// the stored lifecycle decides anyway.
    pub fn observed_on(
        stored_lifecycle: String,
        route_node: Option<NodeId>,
        observed_status: Option<String>,
        observed_node: Option<NodeId>,
    ) -> Self {
        let observation = match (route_node, observed_node) {
            (Some(route), Some(observed)) if route == observed => Observation::CurrentExecution,
            _ => Observation::OtherNode,
        };
        Self {
            stored_lifecycle: Some(stored_lifecycle),
            observed_status,
            observation,
        }
    }

    /// A row read without its node's observation.
    pub fn stored(lifecycle: impl Into<String>) -> Self {
        Self::new(Some(lifecycle.into()), None)
    }

    pub fn stored_lifecycle(&self) -> Option<&str> {
        self.stored_lifecycle.as_deref()
    }

    pub fn observed_status(&self) -> Option<&str> {
        self.observed_status.as_deref()
    }

    /// The lifecycle the admin response reports, in both `lifecycle` and
    /// `status`.
    pub fn reported_lifecycle(&self) -> Option<String> {
        // The node's observed status wins over the stored lifecycle.
        self.observed_status()
            .or(self.stored_lifecycle())
            .map(str::to_string)
    }

    /// Whether the row is a delete tombstone, `deleted`: terminal, and outside
    /// `SandboxLifecycle`.
    pub fn is_tombstone(&self) -> bool {
        self.stored_lifecycle()
            .is_some_and(|stored| is_tombstone(&stored.trim().to_ascii_lowercase()))
    }

    /// The lifecycle both ECW renders read, trimmed and lowercased, so the
    /// list, get and connect paths agree on every terminal and at-rest row.
    pub fn normalized_lifecycle(&self) -> String {
        // A sandbox with neither a stored lifecycle nor an observed status
        // reads as started.
        self.rendered_lifecycle()
            .unwrap_or("started")
            .trim()
            .to_ascii_lowercase()
    }

    /// Whether the row is terminal, and if so whether ECW reports it as failed
    /// or as stopped or deleted and so not found. `None` for every sandbox
    /// ECW and the native timeout still serve.
    pub fn terminal_state(&self) -> Option<TerminalSandboxState> {
        if self.is_tombstone() {
            return Some(TerminalSandboxState::Stopped);
        }
        match self.normalized_lifecycle().as_str() {
            "failed" | "quarantined" => Some(TerminalSandboxState::Failed),
            "stopped" => Some(TerminalSandboxState::Stopped),
            _ => None,
        }
    }

    /// The lifecycle the ECW renders read. The stored lifecycle decides every
    /// terminal and at-rest state (see `stored_lifecycle_decides`); the
    /// observed status refines any other state only when it describes the
    /// row's current execution, that is, when the row's route node published
    /// it.
    pub fn rendered_lifecycle(&self) -> Option<&str> {
        let stored = self.stored_lifecycle();
        if stored.is_some_and(stored_lifecycle_decides) {
            return stored;
        }
        match self.observation {
            Observation::CurrentExecution => self.observed_status().or(stored),
            Observation::OtherNode => stored,
        }
    }
}

/// Whether the stored lifecycle decides what ECW callers see, whatever the
/// node last observed: the terminal states (`failed`, `quarantined` and the
/// `deleted` tombstone) and the at-rest ones (`stopped`, `suspended`). The
/// control plane writes these, so the row is the authority for them, and a
/// node still reporting a running execution is usually behind it. When the
/// row is the one behind, for example a `failed` row whose VM still runs or a
/// start that left the row at its pre-start lifecycle, callers see the stored
/// value until whichever writer owns the row corrects it. In-flight
/// lifecycles, `deleting` and `stopping` included, keep following the route
/// node's observation.
fn stored_lifecycle_decides(stored: &str) -> bool {
    let normalized = stored.trim().to_ascii_lowercase();
    match normalized.parse::<SandboxLifecycle>() {
        Ok(
            SandboxLifecycle::Failed
            | SandboxLifecycle::Quarantined
            | SandboxLifecycle::Stopped
            | SandboxLifecycle::Suspended,
        ) => true,
        Ok(
            SandboxLifecycle::Created
            | SandboxLifecycle::Creating
            | SandboxLifecycle::Starting
            | SandboxLifecycle::Started
            | SandboxLifecycle::Restoring
            | SandboxLifecycle::Pausing
            | SandboxLifecycle::Paused
            | SandboxLifecycle::Resuming
            | SandboxLifecycle::Suspending
            | SandboxLifecycle::Stopping
            | SandboxLifecycle::Deleting
            | SandboxLifecycle::Checkpointing,
        ) => false,
        // An unknown value keeps reading the node.
        Err(_) => is_tombstone(&normalized),
    }
}

#[cfg(test)]
mod tests;
