use clap::builder::TypedValueParser;
use clap::{Parser, Subcommand, ValueEnum};
use pplx_space_admin_protocol::AdminNodeSort;
use pplx_space_execution_spec::EnvironmentReference;
use std::str::FromStr;
use uuid::Uuid;

/// Operator-facing SPACE CLI. The current command set is a thin wrapper over
/// the `/admin/api/v1/...` surface (node drain / terminate / list); more SPACE
/// subcommands can grow under the same binary over time.
#[derive(Parser)]
#[command(
    name = "space-admin-cli",
    about = "SPACE operator CLI",
    version,
    disable_version_flag = true
)]
pub(crate) struct Cli {
    /// Print version.
    #[arg(short = 'v', long = "version", action = clap::ArgAction::Version)]
    pub(crate) _version: (),

    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(Subcommand)]
pub(crate) enum Commands {
    /// Log in using SPACE_API_URL and verify admin access.
    Login(LoginArgs),
    /// Start draining a node (POST /admin/api/v1/nodes/{node}:drain)
    #[command(name = "drain-node")]
    Drain {
        /// Node UUID (must be a single full UUID when `--engine v2` is set;
        /// legacy v1 drains also accept a unique short prefix or exact node
        /// name).
        node: String,
        /// Tell the cluster controller NOT to ask the ASG to auto-replace
        /// this instance on termination. Sets `replace_after_terminate=false`
        /// in the request body, which persists `terminate_decrement_capacity=true`
        /// on the node row. Use for two-MNG blue-green rollouts where the
        /// incumbent ASG must shrink monotonically. Default behavior
        /// (flag omitted) keeps single-node-drain semantics: the ASG
        /// auto-replaces the terminated instance.
        ///
        /// Only honoured on the call that *starts* a drain. A drain's
        /// replacement intent is fixed for its lifetime, so passing this against
        /// a node that is already draining is a 409 if it disagrees with what
        /// that drain was started with — omit it to escalate on the existing
        /// terms, or `undrain-node` and start a fresh drain to change them.
        #[arg(long)]
        no_replace_after_terminate: bool,
        /// Evacuate resident sandboxes immediately instead of waiting for them
        /// to leave on their own. Sets `mode=forced` in the request body.
        ///
        /// The default drain is gentle: the node is cordoned, resident
        /// sandboxes keep serving traffic, and the node advances to `drained`
        /// once they have all suspended on inactivity, been suspended by their
        /// user, or been deleted. Forced instead suspends and migrates every
        /// resident `started`/`paused` sandbox right away and 409s user calls
        /// against them for the whole drain window — faster, but per-node
        /// disruption is proportional to how many live sandboxes it hosts.
        ///
        /// Also escalates a drain already in flight. Re-running this against a
        /// node that is already draining gently switches it to forced in place:
        /// the node stays cordoned throughout, and the drain keeps the start
        /// time it already had. Use this rather than `undrain-node` +
        /// `drain-node --forced`, which uncordons the node between the two
        /// calls and lets fresh sandboxes land on it. Downgrading the other way
        /// (`drain-node` without `--forced`, against a forced drain) is refused
        /// — abort with `undrain-node` instead.
        ///
        /// Escalating also re-enables the stale-transient sweep, which is
        /// forced-only. Any resident wedged in a non-evacuable transient
        /// lifecycle (creating, starting, resuming, and similar) past the
        /// cluster's abandon age is flipped to `failed`, unrecoverably.
        ///
        /// There is no grace period. The age is measured from the sandbox's own
        /// last lifecycle change, not from the escalation, so a resident that
        /// has been wedged for longer than the abandon age while the node
        /// drained gently is already past it and is flipped on the **first**
        /// tick after the write.
        ///
        /// Before escalating a drain that has been sitting, read **both**
        /// `node_drain.sandboxes_remaining{node}` and
        /// `node_drain.drain_blockers{node}`. Neither one is a superset of what
        /// the sweep destroys — they differ in both the lifecycles and the
        /// node-pinning column they count — so two zeros is the only
        /// reassuring answer, and a non-zero in either is a prompt to look at
        /// the rows rather than proof something will be lost.
        #[arg(long)]
        forced: bool,
        /// Start a new drain on the v2 engine. Requires `--hold-seconds` and a
        /// single full node UUID, sets `require_undrained=true` automatically
        /// (start-only: refuses to modify a node that is already draining),
        /// and conflicts with `--forced`. Omit `--engine` for legacy v1 drains
        /// and in-flight escalation.
        #[arg(long, value_enum, requires = "hold_seconds", conflicts_with = "forced")]
        engine: Option<DrainEngineArg>,
        /// Seconds from the v2 drain's start to keep running sandboxes alive
        /// before evacuating them (`0` evacuates them immediately; max
        /// `31536000`, one year). Requires `--engine v2` and conflicts with
        /// `--forced`.
        #[arg(
            long,
            value_name = "SECONDS",
            value_parser = clap::value_parser!(u64).range(..=MAX_V2_HOLD_SECONDS),
            requires = "engine",
            conflicts_with = "forced"
        )]
        hold_seconds: Option<u64>,
    },
    /// Terminate a drained node (POST /admin/api/v1/nodes/{node}:terminate)
    #[command(name = "terminate-node")]
    Terminate {
        /// Node UUID
        node: String,
    },
    /// Cancel an in-flight drain (POST /admin/api/v1/nodes/{node}:undrain)
    #[command(name = "undrain-node")]
    Undrain {
        /// Node UUID
        node: String,
    },
    /// List nodes (GET /admin/api/v1/nodes), optionally filtered by drain phase or role
    #[command(name = "list-nodes")]
    ListNodes(ListNodesArgs),
    /// Show a single node (GET /admin/api/v1/nodes/{node})
    #[command(name = "get-node")]
    GetNode {
        /// Node UUID
        node: String,
        /// Compute occupancy and drainability diagnostics (may be slow).
        #[arg(long)]
        diagnostics: bool,
        /// Emit the raw JSON response instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
    /// Manage cluster warm-pool configs.
    #[command(name = "warm-pool")]
    WarmPool {
        #[command(subcommand)]
        command: WarmPoolCommands,
    },
    /// Build SPACE system templates through the Admin API.
    Template {
        #[command(subcommand)]
        command: TemplateCommands,
    },
    /// Manage the cluster's execution environments.
    Runtime {
        #[command(subcommand)]
        command: RuntimeCommands,
    },
    /// Operate on individual sandboxes.
    Sandbox {
        #[command(subcommand)]
        command: SandboxCommands,
    },
    /// Read firewall rules and run their rollouts.
    Firewall {
        #[command(subcommand)]
        command: FirewallCommands,
    },
}

#[derive(Subcommand)]
pub(crate) enum SandboxCommands {
    /// Drop a suspended sandbox's memory offline
    /// (POST /admin/api/v1/sandboxes/{sandbox}:drop-memory).
    ///
    /// The sandbox stays suspended, repinned to a disk-only copy of its
    /// suspend snapshot; the full snapshot is retained. Only a Kubernetes
    /// sandbox suspended off a node that's gone is eligible. Prints the
    /// enqueued operation; the cluster controller runs it.
    #[command(name = "drop-memory")]
    DropMemory {
        /// Sandbox id (sbx_<uuid>, a UUID, or its pod name).
        sandbox: String,
        /// Why the memory is dropped; recorded in the operation and the audit
        /// event.
        #[arg(long)]
        reason: String,
        /// Idempotency key. Defaults to a fresh one; pass the key a previous
        /// attempt printed to retry it without enqueueing a second drop.
        #[arg(long)]
        idempotency_key: Option<String>,
    },
}

#[derive(Subcommand)]
pub(crate) enum RuntimeCommands {
    /// Read and set the execution environment policy
    /// (/admin/api/v1/runtime-environments).
    Env {
        #[command(subcommand)]
        command: RuntimeEnvCommands,
    },
    /// Start, pause, resume, abort and inspect runtime upgrade campaigns
    /// (/admin/api/v1/runtime-upgrade-campaigns).
    Campaign {
        #[command(subcommand)]
        command: RuntimeCampaignCommands,
    },
    /// Verify runtime upgrade readiness, manage local per-cluster rollback
    /// state, and run 0-day containment (`block`, `watch-population`).
    Upgrade {
        #[command(subcommand)]
        command: RuntimeUpgradeCommands,
    },
    /// Show, enable or pause the cluster's restore-upgrade switch: whether a
    /// suspended sandbox may restore onto a newer environment. Nothing on the
    /// restore path reads it yet, so enabling it changes no restore
    /// (/admin/api/v1/runtime-environments/restore-upgrade).
    RestoreUpgrade {
        #[command(subcommand)]
        command: RuntimeRestoreUpgradeCommands,
    },
}

#[derive(Subcommand)]
pub(crate) enum RuntimeRestoreUpgradeCommands {
    /// Show whether restore upgrades are enabled, the policy generation to
    /// pass as `--if-generation`, and the last policy change.
    Status {
        /// Emit the raw JSON response instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
    /// Enable restore upgrades for the cluster.
    Enable {
        /// Why, recorded with you on the policy.
        #[arg(long)]
        reason: String,
        /// Apply only if the policy is still at this generation (the one
        /// `runtime restore-upgrade status` showed). Required: an enable
        /// from a stale read could undo someone else's pause.
        #[arg(long, value_name = "GENERATION")]
        if_generation: u64,
        /// Emit the raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// Pause restore upgrades for the cluster. Pausing an already-paused
    /// cluster succeeds and still advances the generation.
    Pause {
        /// Why, recorded with you on the policy.
        #[arg(long)]
        reason: String,
        /// Apply only if the policy is still at this generation. Optional, so
        /// an urgent pause doesn't need a fresh read first.
        #[arg(long, value_name = "GENERATION")]
        if_generation: Option<u64>,
        /// Emit the raw JSON response.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
pub(crate) enum RuntimeUpgradeCommands {
    /// Inspect, capture or reset the local `0600` per-cluster rollback state
    /// file.
    State {
        /// Save the cluster's baseline runtime environment policy into the
        /// rollback state file if none is saved yet.
        #[arg(long, conflicts_with = "reset")]
        capture: bool,
        /// Bind the rollback state file to this target environment (requires
        /// `--capture`). Refuses if the file is already bound to another target.
        #[arg(long, value_name = "ENVIRONMENT", requires = "capture")]
        target: Option<EnvironmentReference>,
        /// Remove this cluster's rollback state file. Refuses if the file
        /// belongs to another cluster.
        #[arg(long)]
        reset: bool,
        /// Override the local rollback state file path. Defaults to
        /// `$XDG_STATE_HOME/space-admin-cli/runtime-upgrade/<cluster-id>.json`
        /// (or `$HOME/.local/state/space-admin-cli/runtime-upgrade/<cluster-id>.json`).
        #[arg(long, value_name = "FILE")]
        state_file: Option<std::path::PathBuf>,
        /// Preview `--capture` or `--reset` without writing or deleting the
        /// state file.
        #[arg(long)]
        dry_run: bool,
        /// Emit structured JSON instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
    /// Read-only readiness check over `/admin/api/v1/runtime-environments`,
    /// `/nodes` and `/population`.
    Preflight {
        /// Source environment work moves off.
        #[arg(long = "from", value_name = "ENVIRONMENT")]
        from: EnvironmentReference,
        /// Target environment work moves to.
        #[arg(long = "to", value_name = "ENVIRONMENT")]
        to: EnvironmentReference,
        /// Exit 0 even when gate checks fail, reporting every failure in the
        /// output.
        #[arg(long)]
        report_only: bool,
        /// Emit structured JSON instead of a formatted report.
        #[arg(long)]
        json: bool,
    },
    /// Manage rollback guard tags, warm-pool snapshots, candidate pool fences
    /// and drill release cleanup.
    Guards(crate::runtime::upgrade::guards::RuntimeUpgradeGuardsArgs),
    /// Block one or more vulnerable environments in cluster policy, capture
    /// rollback baseline state, and verify runtime-node convergence.
    Block(crate::runtime::upgrade::block::RuntimeUpgradeBlockArgs),
    /// Poll `/admin/api/v1/runtime-environments/population` until watched
    /// environments reach the target population threshold.
    #[command(name = "watch-population")]
    WatchPopulation(crate::runtime::upgrade::watch_population::RuntimeUpgradeWatchPopulationArgs),
}

#[derive(Subcommand)]
pub(crate) enum RuntimeCampaignCommands {
    /// Start a campaign that moves one kind of subject from one environment
    /// to another.
    Start {
        /// What the campaign upgrades.
        #[arg(long, value_enum)]
        kind: RuntimeCampaignKindArg,
        /// The environment subjects move off.
        #[arg(long = "from", value_name = "ENVIRONMENT")]
        from: EnvironmentReference,
        /// The environment subjects move to.
        #[arg(long = "to", value_name = "ENVIRONMENT")]
        to: EnvironmentReference,
        /// Subjects upgraded before the campaign waits for a resume: 1 (the
        /// server's default) or 0 to start rolling. Only 0 and 1 are
        /// accepted, since a canary upgrades exactly one subject.
        #[arg(long, value_parser = clap::value_parser!(u64).range(0..=1))]
        canary_size: Option<u64>,
        /// Items in flight at once across the cluster: at least 1.
        #[arg(long, value_name = "N", value_parser = clap::value_parser!(u64).range(1..))]
        wave_size: u64,
        /// Items in flight at once on any one node, for `sandboxes`: from 1 to
        /// the wave size (the server defaults to 1; `templates` and
        /// `sandbox_memory_drops` ignore it).
        #[arg(long, value_name = "N", value_parser = clap::value_parser!(u64).range(1..))]
        per_node: Option<u64>,
        /// Failed items at which the campaign pauses itself: at least 1.
        #[arg(long, value_name = "N", value_parser = clap::value_parser!(u64).range(1..))]
        failure_budget: u64,
        /// For a `sandboxes` campaign, also take running and paused sandboxes,
        /// as the sandbox driver defines it. The server refuses it for every
        /// other kind.
        #[arg(long)]
        include_running: bool,
        /// Why, recorded with you on the campaign.
        #[arg(long)]
        reason: String,
        /// Emit the raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// Pause a canary or rolling campaign.
    Pause(PhaseChange),
    /// Resume a paused campaign, or move a canary whose item is done on to
    /// rolling. A campaign with no done item goes back to canary.
    Resume {
        #[command(flatten)]
        change: PhaseChange,
        /// Return failed items to pending first, so a campaign at its
        /// failure budget can resume.
        #[arg(long)]
        retry_failed: bool,
    },
    /// Abort a canary, rolling or paused campaign for good. Nothing already
    /// upgraded is undone; items in flight stop at their next lease renewal
    /// unless they finish first, and the source is free for a new campaign at
    /// once.
    Abort(PhaseChange),
    /// Show one campaign: its settings, phase, generation and item counts.
    Show {
        id: uuid::Uuid,
        /// Emit the raw JSON response instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
    /// List every campaign in creation order, following each page.
    List {
        /// Only canary, rolling and paused campaigns.
        #[arg(long)]
        unfinished: bool,
        /// Emit JSON: every page's campaigns in one `campaigns` array.
        #[arg(long)]
        json: bool,
    },
}

/// What a pause, resume or abort takes.
#[derive(clap::Args)]
pub(crate) struct PhaseChange {
    pub(crate) id: uuid::Uuid,
    /// Why, recorded with you in the audit log.
    #[arg(long)]
    pub(crate) reason: String,
    /// Apply only if the campaign is still at this generation (the one
    /// `runtime campaign show` showed).
    #[arg(long, value_name = "GENERATION")]
    pub(crate) if_generation: Option<u64>,
    /// Emit the raw JSON response.
    #[arg(long)]
    pub(crate) json: bool,
}

/// The kinds `POST /runtime-upgrade-campaigns` accepts. The server owns the
/// vocabulary; this copy lists them in `--help` and refuses a misspelled one
/// before anything is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RuntimeCampaignKindArg {
    Templates,
    Sandboxes,
    #[value(name = "sandbox_memory_drops")]
    SandboxMemoryDrops,
}

impl RuntimeCampaignKindArg {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Templates => "templates",
            Self::Sandboxes => "sandboxes",
            Self::SandboxMemoryDrops => "sandbox_memory_drops",
        }
    }
}

impl std::fmt::Display for RuntimeCampaignKindArg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Subcommand)]
pub(crate) enum FirewallCommands {
    /// Read the adopted default and stored revisions
    /// (/admin/api/v1/firewall-rules).
    Rules {
        #[command(subcommand)]
        command: FirewallRulesCommands,
    },
    /// Push, watch, pause, resume, promote, abort and roll back rollouts
    /// (/admin/api/v1/firewall-rollouts).
    Rollout {
        #[command(subcommand)]
        command: FirewallRolloutCommands,
    },
}

#[derive(Subcommand)]
pub(crate) enum FirewallRulesCommands {
    /// Show the adopted revision, the default a push is reviewed against.
    Show {
        /// Emit the raw JSON response instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
    /// Show one stored revision, or write its document to a file.
    Revision {
        id: uuid::Uuid,
        /// Write the document to FILE, which must not exist yet;
        /// `firewall rollout push --file` takes it as it is.
        #[arg(long, value_name = "FILE", conflicts_with = "json")]
        out: Option<std::path::PathBuf>,
        /// Emit the raw JSON response instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
pub(crate) enum FirewallRolloutCommands {
    /// Store a complete revision document and start rolling it out, if the
    /// adopted default is still the one it was reviewed against.
    Push {
        /// The revision document, sent as written: the server judges it.
        #[arg(long, value_name = "FILE")]
        file: std::path::PathBuf,
        /// The adopted revision the document was reviewed against (the one
        /// `firewall rules show` showed), or `none` when nothing is adopted.
        #[arg(long, value_name = "REVISION")]
        expected_default: ExpectedDefault,
        /// Why, recorded with you on the rollout.
        #[arg(long)]
        reason: String,
        /// Emit the raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// Pause a canary or rolling rollout.
    Pause(RolloutChange),
    /// Resume a paused rollout: to rolling once more than one item has been
    /// issued, otherwise back to canary.
    Resume(RolloutChange),
    /// Promote a canary whose node is done to rolling.
    Promote(RolloutChange),
    /// Abort a canary, rolling or paused rollout for good. Nodes may still
    /// be assigned its revision: `items --json` shows their current_assignment.
    Abort(RolloutChange),
    /// Roll a former default out again as an ordinary rollout, from a canary
    /// to completion, which adopts it. It never aborts an unfinished rollout.
    Rollback {
        /// The former default to roll back to. Without it, the default from
        /// before the latest rollout: after an aborted push, the adopted
        /// default; after a completed rollout, the default it replaced.
        #[arg(long, value_name = "REVISION")]
        to: Option<uuid::Uuid>,
        /// The adopted revision the rollback was decided on (the one
        /// `firewall rules show` showed), or `none` when nothing is adopted.
        #[arg(long, value_name = "REVISION")]
        expected_default: ExpectedDefault,
        /// Why, recorded with you on the rollout.
        #[arg(long)]
        reason: String,
        /// Emit the raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// Show one rollout: its phase, generation, targets, item counts, and
    /// whether it is adopted or ready to promote.
    Show {
        id: uuid::Uuid,
        /// Emit the raw JSON response instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
    /// List every rollout, newest first, following each page.
    List {
        /// Only canary, rolling and paused rollouts.
        #[arg(long)]
        unfinished: bool,
        /// Emit JSON: every page's rollouts in one `rollouts` array.
        #[arg(long)]
        json: bool,
    },
    /// List a rollout's items in node order, following each page.
    Items {
        id: uuid::Uuid,
        /// Only items in this phase.
        #[arg(long, value_enum)]
        phase: Option<FirewallItemPhaseArg>,
        /// Emit JSON: every page's items in one `items` array.
        #[arg(long)]
        json: bool,
    },
}

/// What a pause, resume, promote or abort takes.
#[derive(clap::Args)]
pub(crate) struct RolloutChange {
    pub(crate) id: uuid::Uuid,
    /// Why, recorded with you in the audit log.
    #[arg(long)]
    pub(crate) reason: String,
    /// Apply only if the rollout is still at this generation (the one
    /// `firewall rollout show` showed). Required: the server refuses a change
    /// without it.
    #[arg(long, value_name = "GENERATION")]
    pub(crate) if_generation: u64,
    /// Emit the raw JSON response.
    #[arg(long)]
    pub(crate) json: bool,
}

/// `--expected-default`: a revision id, or `none` for no adopted revision.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExpectedDefault(pub(crate) Option<uuid::Uuid>);

impl FromStr for ExpectedDefault {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value == "none" {
            return Ok(Self(None));
        }
        value
            .parse()
            .map(|id| Self(Some(id)))
            .map_err(|_| "expected a revision id or `none`".to_string())
    }
}

/// The phases `GET .../items?phase=` accepts. The server owns the vocabulary;
/// this copy lists them in `--help` and refuses a misspelled one before
/// anything is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum FirewallItemPhaseArg {
    Pending,
    #[value(name = "in_flight")]
    InFlight,
    Done,
    Failed,
}

impl FirewallItemPhaseArg {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::InFlight => "in_flight",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }
}

#[derive(Subcommand)]
pub(crate) enum RuntimeEnvCommands {
    /// Show the policy: generation, default, and each environment's state.
    List {
        /// Emit the raw JSON response instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
    /// Make an environment the cluster default. It becomes allowed if it
    /// isn't, and the previous default stays allowed. The first default also
    /// stops every environment with no state, so mark the ones to keep first.
    Default {
        environment: EnvironmentReference,
        /// Why, recorded with you on the policy.
        #[arg(long)]
        reason: String,
        /// Set the cluster's first default even though work may depend on
        /// an environment it stops (one with no state, or one whose state
        /// doesn't execute), or on a sandbox or in-use template release
        /// whose environment can't be told.
        /// Without it, such a write is refused and the counts are shown.
        /// Later defaults also refuse memory-retired environments lacking a certified upgrade edge unless `--strand` is set.
        #[arg(long)]
        strand: bool,
        /// Apply only if the policy is still at this generation (the one
        /// `runtime env list` showed), so a write from a stale read is
        /// refused instead of undoing someone else's change.
        #[arg(long, value_name = "GENERATION")]
        if_generation: Option<u64>,
        /// Emit the raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// Set an environment's state. The default must stay allowed.
    State {
        environment: EnvironmentReference,
        state: RuntimeEnvironmentStateArg,
        /// Why, recorded with you on the policy.
        #[arg(long)]
        reason: String,
        /// Block even though work may still depend on the environment:
        /// sandboxes or in-use template releases bound to it, or ones whose
        /// environment can't be told (no binding, an unreadable one, or no
        /// record). Without it, such a block is refused and the counts are
        /// shown. A block of an environment that already doesn't execute
        /// needs none.
        #[arg(long)]
        strand: bool,
        /// Apply only if the policy is still at this generation (the one
        /// `runtime env list` showed), so a write from a stale read is
        /// refused instead of undoing someone else's change.
        #[arg(long, value_name = "GENERATION")]
        if_generation: Option<u64>,
        /// Emit the raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// Retire or unretire a deprecated environment's checkpoint memory.
    Memory {
        environment: EnvironmentReference,
        action: RuntimeEnvironmentMemoryActionArg,
        /// Why, recorded with you on the policy.
        #[arg(long)]
        reason: String,
        /// Retire (`retire` only) despite unattributed runnable sandboxes or
        /// unattributed in-use template releases; never waives attributed ones.
        #[arg(long)]
        strand: bool,
        /// Apply only if the policy is still at this generation.
        #[arg(long, value_name = "GENERATION")]
        if_generation: Option<u64>,
        /// Emit the raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// Show each node's enforced policy and whether it matches the cluster's.
    Nodes {
        /// Start after this node id (the previous page's next_after).
        #[arg(long, conflicts_with = "all")]
        after: Option<uuid::Uuid>,
        /// Follow next_after through every page.
        #[arg(long)]
        all: bool,
        /// Emit the raw JSON response; with --all, a JSON array of pages.
        #[arg(long)]
        json: bool,
    },
    /// Count sandboxes and template releases per environment.
    Population {
        /// Emit the raw JSON response instead of a formatted table.
        #[arg(long)]
        json: bool,
    },
}

/// The states `PUT .../{environment}/state` accepts. The server owns the
/// vocabulary and rejects anything else; this copy lists them in `--help` and
/// refuses a misspelled one before anything is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum RuntimeEnvironmentStateArg {
    Allowed,
    Deprecated,
    Blocked,
}

impl RuntimeEnvironmentStateArg {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Allowed => "allowed",
            Self::Deprecated => "deprecated",
            Self::Blocked => "blocked",
        }
    }
}

/// The actions `PUT .../{environment}/memory` accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum RuntimeEnvironmentMemoryActionArg {
    Retire,
    Unretire,
}

impl RuntimeEnvironmentMemoryActionArg {
    pub(crate) fn as_str(self) -> &'static str {
        if matches!(self, Self::Retire) {
            "retire"
        } else {
            "unretire"
        }
    }
}

#[derive(clap::Args)]
pub(crate) struct LoginArgs {
    /// Print only the verified session token to stdout.
    #[arg(long)]
    pub(crate) print_token: bool,
    /// Admin API origin.
    #[arg(long, env = "SPACE_API_URL")]
    pub(crate) api_url: String,
    /// Authentication origin when it differs from the admin API.
    #[arg(long)]
    pub(crate) auth_url: Option<String>,
    /// Account email (prompted when omitted).
    #[arg(long)]
    pub(crate) email: Option<String>,
    /// Read the password from stdin instead of the terminal.
    #[arg(long, requires = "email")]
    pub(crate) password_stdin: bool,
}

#[derive(Subcommand)]
pub(crate) enum TemplateCommands {
    /// Build the deployed seed or code-runtime recipe and wait for publication.
    Build {
        template: pplx_space_template_model::SystemTemplate,
        /// Seed reference for code-runtime (default: seed:latest).
        #[arg(long)]
        base: Option<pplx_space_template_model::TemplateReference>,
        /// Exact qualified runtime/kernel pair for the build.
        #[arg(long)]
        environment: Option<pplx_space_execution_spec::EnvironmentReference>,
        /// Assign a release tag, such as latest, after a successful build.
        #[arg(long = "publish-tag")]
        publish_tags: Vec<pplx_space_template_model::TemplateTag>,
        /// Return the job ID immediately.
        #[arg(long = "async")]
        async_mode: bool,
    },
    /// Inspect a submitted build, including publication failures.
    Status {
        template: pplx_space_template_model::SystemTemplate,
        job_id: pplx_space_template_model::BuildRunId,
    },
}

/// Accepted `--sort` values, taken from [`AdminNodeSort::ALL`] rather than
/// written out again. Two things follow from that, both of which a hand-written
/// `value_name` gave up: `--help` and shell completion list the real set, and a
/// variant added to the shared enum shows up here without a second edit — the
/// shared type's own docs give single-sourcing as the reason its parse error is
/// rendered from `ALL`, and a CLI placeholder that mirrored the set by hand
/// reintroduced exactly the drift that avoids.
///
/// `PossibleValuesParser` screens the value before `FromStr` sees it, so the
/// `try_map` only ever re-derives a variant clap has already accepted; the
/// vocabulary is still the shared enum's, not a local copy.
fn sort_parser() -> impl clap::builder::TypedValueParser<Value = AdminNodeSort> {
    clap::builder::PossibleValuesParser::new(
        AdminNodeSort::ALL
            .iter()
            .map(|sort| sort.as_str())
            .collect::<Vec<_>>(),
    )
    .try_map(|value: String| AdminNodeSort::from_str(&value))
}

#[derive(clap::Args)]
pub(crate) struct ListNodesArgs {
    /// Only show nodes in this drain phase. `none` matches nodes with no
    /// drain in progress (`drain_phase IS NULL` server-side).
    #[arg(long, value_enum)]
    pub(crate) drain_phase: Option<DrainPhaseFilter>,
    /// Only show nodes with this role. Required with `--sort drainability`:
    /// the ranking has no role term, and builders and cluster nodes host no
    /// sandboxes, so they win every count and would lead an unfiltered ranked
    /// listing — the first "best candidate" offered would be a builder. Ranking
    /// is only meaningful within one role, so the CLI makes the caller name it
    /// rather than leaving a misread one keystroke away.
    // `required_if_eq` compares clap's *raw* argument token, not the parsed
    // `AdminNodeSort`, so this literal has to stay equal to
    // `AdminNodeSort::Drainability.as_str()` — and any future variant whose
    // `needs_drainability()` is true needs its own arm. That coupling is
    // invisible to the compiler, so
    // `list_nodes_requires_a_role_for_every_ranking_variant` walks
    // `AdminNodeSort::ALL` and fails if a variant escapes it.
    #[arg(long, value_enum, required_if_eq("sort", "drainability"))]
    pub(crate) role: Option<RoleFilter>,
    /// Include rows soft-deleted from `node_direct`.
    #[arg(long)]
    pub(crate) include_deleted: bool,
    /// Ordering: `name` (default) or `drainability`. The latter ranks the
    /// nodes whose residents will actually leave first, and adds the VISIBLE,
    /// LIVE SBX, LONG RUNNERS, GATE BLOCKERS and TERM BLOCKERS columns.
    /// Whether those counts discount sandbox rows the node itself no longer
    /// reports depends on the cluster's residency policy — `space-admin-cli get-node --diagnostics`
    /// prints it as `Residency Policy`, and under the `lifecycle_only` default
    /// nothing is discounted, so the counts include phantom rows.
    #[arg(long, value_parser = sort_parser())]
    pub(crate) sort: Option<AdminNodeSort>,
    /// Age past which a live sandbox counts as a long-runner, in hours.
    /// Left unset, the server picks the threshold. Only meaningful with
    /// `--sort drainability`.
    #[arg(long)]
    pub(crate) long_runner_age_hours: Option<u32>,
    /// Add extra columns: substrate k8s node name, inventory state,
    /// and any drain reconciler error.
    #[arg(long, short = 'v')]
    pub(crate) verbose: bool,
    /// Emit the raw JSON response instead of a formatted table.
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Subcommand)]
pub(crate) enum WarmPoolCommands {
    /// Create or update a cluster warm-pool config.
    #[command(name = "create", visible_alias = "add")]
    Create(WarmPoolConfigArgs),
    /// Update an exact cluster warm-pool config.
    #[command(name = "update")]
    Update(WarmPoolUpdateArgs),
    /// List cluster warm-pool configs.
    #[command(name = "list")]
    List {
        /// Emit the raw JSON response instead of a formatted table.
        #[arg(long)]
        json: bool,
    },
    /// Show a warm-pool config by UUID prefix or template reference.
    #[command(name = "get")]
    Get {
        /// Pool UUID/prefix or template reference, e.g. my-template or my-template@sha256:...
        pool: String,
        /// Emit the raw JSON response instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
    /// Disable a warm-pool config by its full UUID.
    ///
    /// ID prefixes and template references are refused. When the config belongs
    /// to a release in its build's original environment, disabling it also
    /// disables same-shape configs across its twins; use `warm-pool retire` to
    /// retire one config without cascading to twins.
    #[command(name = "disable")]
    Disable {
        /// Full pool config UUID, as printed by `warm-pool get --json` or
        /// `warm-pool list --json`.
        pool: String,
        /// Emit the raw JSON response instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
    /// Retire one warm-pool config by its full UUID without cascading to twins.
    ///
    /// Disables only the named config (`enabled = false`, `target_ready_slots = 0`,
    /// preserving `managed_by`), leaving active twin configs for the same shape
    /// untouched while the retired release drains.
    #[command(name = "retire")]
    Retire {
        /// Full pool config UUID, as printed by `warm-pool get --json` or
        /// `warm-pool list --json`.
        pool: String,
        /// Emit the raw JSON response instead of a formatted view.
        #[arg(long)]
        json: bool,
    },
}

#[derive(clap::Args)]
pub(crate) struct WarmPoolConfigArgs {
    /// Template name, e.g. my-template.
    #[arg(long)]
    pub(crate) template: String,
    /// Exact template release content hash. Omit to use the template's latest tag.
    #[arg(long)]
    pub(crate) content_hash: Option<String>,
    /// Exact template release UUID to target (a twin UUID updates only that twin; an original UUID also mirrors to the resolved twin).
    #[arg(long)]
    pub(crate) template_release_id: Option<Uuid>,
    /// Sandbox vCPU count for slots in this pool.
    #[arg(long)]
    pub(crate) vcpu: u32,
    /// Sandbox memory in MiB for slots in this pool.
    #[arg(long)]
    pub(crate) memory_mib: u32,
    /// Sandbox rootfs size override in MiB. Omit to keep an existing override or template default.
    #[arg(long, conflicts_with = "reset_disk_to_template_default")]
    pub(crate) disk_mib: Option<u32>,
    /// Clear an existing `disk_mib` override back to the template default.
    #[arg(long)]
    pub(crate) reset_disk_to_template_default: bool,
    /// Desired number of ready slots.
    #[arg(long)]
    pub(crate) target_ready_slots: u32,
    /// Maximum new warming slots created per reconciler tick.
    #[arg(long)]
    pub(crate) refill_per_tick: u32,
    /// Maximum concurrent warming slots for this pool.
    #[arg(long)]
    pub(crate) max_warming_slots: u32,
    /// Optional request namespace field (the Kubernetes substrate persists its configured sandbox namespace).
    #[arg(long)]
    pub(crate) namespace: Option<String>,
    /// Create/update the config as disabled.
    #[arg(long)]
    pub(crate) disabled: bool,
    /// Request an encryptable pool config (currently fenced server-side).
    #[arg(long)]
    pub(crate) encryptable: bool,
    /// Emit the raw JSON response instead of a formatted view.
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(clap::Args)]
pub(crate) struct WarmPoolUpdateArgs {
    /// Exact template reference (`my-template@sha256:...`), or bare `my-template` when `--template-release-id` is set.
    #[arg(long)]
    pub(crate) template: String,
    /// Exact template release UUID to target (a twin UUID updates only that twin; an original UUID also mirrors to the resolved twin).
    #[arg(long)]
    pub(crate) template_release_id: Option<Uuid>,
    /// Sandbox vCPU count for slots in this pool.
    #[arg(long)]
    pub(crate) vcpu: u32,
    /// Sandbox memory in MiB for slots in this pool.
    #[arg(long)]
    pub(crate) memory_mib: u32,
    /// Sandbox rootfs size override in MiB. Omit to keep an existing override or template default.
    #[arg(long, conflicts_with = "reset_disk_to_template_default")]
    pub(crate) disk_mib: Option<u32>,
    /// Clear an existing `disk_mib` override back to the template default.
    #[arg(long)]
    pub(crate) reset_disk_to_template_default: bool,
    /// Desired number of ready slots.
    #[arg(long)]
    pub(crate) target_ready_slots: u32,
    /// Maximum new warming slots created per reconciler tick.
    #[arg(long)]
    pub(crate) refill_per_tick: u32,
    /// Maximum concurrent warming slots for this pool.
    #[arg(long)]
    pub(crate) max_warming_slots: u32,
    /// Optional request namespace field (the Kubernetes substrate persists its configured sandbox namespace).
    #[arg(long)]
    pub(crate) namespace: Option<String>,
    /// Update the config as disabled.
    #[arg(long)]
    pub(crate) disabled: bool,
    /// Request an encryptable pool config (currently fenced server-side).
    #[arg(long)]
    pub(crate) encryptable: bool,
    /// Emit the raw JSON response instead of a formatted view.
    #[arg(long)]
    pub(crate) json: bool,
}

/// Maximum v2 drain hold accepted by the admin API (`365 * 24 * 60 * 60`, one
/// year; matches `routes::admin::nodes::drain_v2::MAX_HOLD_SECONDS`).
pub(crate) const MAX_V2_HOLD_SECONDS: u64 = 365 * 24 * 60 * 60;

/// Drain engine accepted by `drain-node --engine`. Only `v2` is exposed so
/// legacy v1 drains and in-flight escalation stay on the omitted-engine path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum DrainEngineArg {
    V2,
}

/// Mirrors the values accepted by the admin API's `drain_phase` query
/// parameter (see `ListAdminNodesFilters` in
/// `crates/l40_api/api/src/routes/admin/node_store.rs`).
#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum DrainPhaseFilter {
    Draining,
    Drained,
    Terminating,
    /// `drain_phase IS NULL` server-side (no drain in progress).
    None,
}

impl DrainPhaseFilter {
    pub(crate) fn as_query_value(self) -> &'static str {
        match self {
            Self::Draining => "draining",
            Self::Drained => "drained",
            Self::Terminating => "terminating",
            Self::None => "none",
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum RoleFilter {
    Worker,
    Builder,
    Cluster,
}

impl RoleFilter {
    pub(crate) fn as_query_value(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::Builder => "builder",
            Self::Cluster => "cluster",
        }
    }
}

#[cfg(test)]
mod tests;

/// Connection settings read from the environment so the CLI matches the
/// existing `scripts/tests/smoke-spaced-rest.sh` interface operators already
/// use.
pub(crate) struct EnvConfig {
    pub(crate) api_url: String,
    pub(crate) api_token: String,
}

impl EnvConfig {
    pub(crate) fn from_env() -> Result<Self, String> {
        let api_url = std::env::var("SPACE_API_URL").map_err(|error| {
            format!("failed to read SPACE_API_URL (e.g. http://127.0.0.1:8080): {error}")
        })?;
        let api_token = std::env::var("SPACE_API_TOKEN")
            .map_err(|error| format!("failed to read SPACE_API_TOKEN: {error}"))?;
        if api_url.trim().is_empty() {
            return Err("SPACE_API_URL must not be empty".to_string());
        }
        if api_token.trim().is_empty() {
            return Err("SPACE_API_TOKEN must not be empty".to_string());
        }
        Ok(Self { api_url, api_token })
    }
}
