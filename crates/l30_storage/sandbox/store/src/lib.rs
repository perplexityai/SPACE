//! Data access for the sandbox control-plane row (`sandboxes`).
//!
//! Much of the row's SQL is still written inline in the control-plane crates
//! that use it. This crate consolidates that access one CRUD verb at a time,
//! following the per-table store convention: executor-generic free functions,
//! a typed record, `sql!` locators, and a small error enum. Verbs
//! so far: [`get`], [`update_desired_state`], [`user_sandbox_rows`],
//! [`org_has_sandbox_rows`], [`any_undescribed_artifact_owner`],
//! [`network_policy_inputs_placed_on`], [`snapshot_storage_placed_on`].
//!
//! # Boundaries
//!
//! * **Every write of the row belongs here.** archcheck's
//!   `pattern_ratchet.sandbox_writes` rule (`ARCHITECTURE.toml`) counts the
//!   statements still written elsewhere; each move into this crate lowers its
//!   cap in `architecture-baseline.toml`. The plain write verbs
//!   ([`insert_unplaced`], [`insert_pooled`], [`update_desired_state`],
//!   [`set_auto_lifecycle_policy`]) touch `sandboxes` only and re-check
//!   nothing in their `WHERE` beyond the row's id. A write whose caller
//!   answers with a joined row, such as the api's response row
//!   ([`direct::sandbox_listing::Sandbox`]), still moves here as its own
//!   verb: the caller reads that row after the verb in the same transaction,
//!   as the pooled create does with [`direct::sandbox_listing::by_id`] after
//!   [`action_stamp::stamp_pooled_post_wake`].
//! * **Column writes respect the row's triggers.** `sandboxes` carries five
//!   `BEFORE UPDATE` triggers. `updated_at` is trigger-maintained, so verbs
//!   here leave it to the trigger, except
//!   [`ingest::prune_census_absent_sandboxes`] and
//!   [`repair::recover_quarantined_publication_to_suspended`], whose
//!   statements moved unchanged; and because two of the triggers have no
//!   change guard, no verb may promise it touches only the columns it names.
//!   See [`update_desired_state`].
//!
//! * **Guarded transitions and the delete are modules, not CRUD.** Statements
//!   whose `WHERE` re-checks a lifecycle/lease/generation precondition (the
//!   wake-completion CAS, the restore claims) are correctness mechanisms, not
//!   row updates, and no plain `update` verb here may absorb one. Each moves
//!   here as its own module, named for its transition or for the path that
//!   issues it, as [`lost`], [`delete`], [`ingest`], [`repair`],
//!   [`restore_pin`] and [`sweeper`] have; the ratchet above counts the ones
//!   still elsewhere. The
//!   caller keeps its locks and its transaction: each function runs on the
//!   transaction or executor its caller passes, and none begins or commits a
//!   transaction. [`delete::delete_with_dependents`] reaches past the row:
//!   some rows that do not cascade from it (observed state, reconcile state,
//!   claimed warm-pool slots) have to be deleted, and snapshot storage
//!   locations detached, in the same transaction. It calls
//!   `pplx-space-sandbox-teardown` for the observed-state and
//!   reconcile-state rows and `pplx-space-cluster-pool` for the slots; the
//!   snapshot-storage detach is written inline, although
//!   `snapshot_storage_locations` belongs to `pplx-space-snapshot-store`.
//!   [`lost::write_off_lost_sandboxes`] reaches past the row too: it deletes
//!   the gone node's backup-queue rows and retires the active execution of
//!   the sandboxes it unplaces.
//!   A transition that is one statement whose CTEs also write a sibling
//!   table, as several in [`ingest`] do, stays one statement: splitting it
//!   would change what it does. Two of them also write
//!   `pplx-space-sandbox-teardown`'s tables under temporary co-writer grants:
//!   [`ingest::recover_published_pause_failed`] clears the observed row's
//!   failure reason, and [`ingest::prune_census_absent_sandboxes`] deletes
//!   the observed rows and their network-policy facet rows.
//! * **Locking reads are not gets.** `SELECT ... FOR UPDATE` acquires a row
//!   lock inside a caller's transaction; converting one to [`get`] would drop
//!   the lock. One moves here only as a lock verb: the statement verbatim, on
//!   the caller's transaction, named and documented as a lock. The plain
//!   by-id row locks that several paths share live in [`row_locks`]; a lock
//!   that carries a guard, joins another table or serves one path lives in a
//!   module named for that path (as [`fork_source_lifecycle`] is for its
//!   advisory lock, [`snapshot_retention_claim`] for retention's claim,
//!   [`snapshot_retention_finalize`] for its finalizer's row lock,
//!   [`ready_suspend_projection`] for the published suspend projection,
//!   [`sweeper::lock_placement_changed_at`] for the sweeper's revert,
//!   [`restore_lease::lock_restore_claim`] for the restore revert,
//!   [`restore_lease::lock_restore_lease_token`] for the create-claim
//!   cleanup, [`restore_dispatch_fence::lock_dispatch_ownership`] for the
//!   restore's Wake dispatch and [`suspend::lock_committed_artifact`] for
//!   the suspend's pod retirement). The caller keeps its transaction, its
//!   lock settings and errors, and the re-checks it runs under the lock.
//! * **The node-local SQLite `sandboxes` table**
//!   (`crates/l30_storage/sbx/mgr/store`) is a different database on a
//!   different machine and is out of scope.
//!
//! * **Composed predicates are in scope, on terms.** Most verbs here are row
//!   CRUD, but [`any_undescribed_artifact_owner`] is a question rather than a
//!   row: it LEFT JOINs `sandbox_direct_route_identities`, probes `snapshots`
//!   through `pplx-space-sandbox-portability`'s shared fragments, and returns
//!   a bare [`SandboxId`]. It belongs here anyway, because the alternative was
//!   inline SQL at the caller, which the repository contract routes through
//!   the owning store, and because reusing [`get`] per candidate would be one
//!   round trip each inside a publish transaction. The terms: the predicate's
//!   SQL is *composed* from portability fragments rather than spelled out, so
//!   the census and the drain cannot drift on what the shared parts mean; and
//!   the caller keeps the domain logic that decides which ids to ask about.
//!   A predicate that is neither shared nor latency-bound is still better off
//!   as a `get` plus a filter.
//! * **A pure verdict over one composed read may sit beside the predicate
//!   it must agree with.** [`drain_terminate::evacuation_verdict`] decides
//!   whether a v2 drain records a reported evacuation next to the release it
//!   answers for, and its controller caller only maps the answer.
//! * **Aggregate reads are modules too.** [`stuck`] counts the rows in each
//!   transient lifecycle by age for a gauge; it reads the row's own clock and
//!   writes nothing. [`node_holds`] lists the rows the node-release gates
//!   count against one node, each with the gate terms that count it, composed
//!   from the residency and portability fragments those gates read.
//!   [`node_placements`] pages one node's placement history, every lifecycle
//!   included. [`k8s_node_attribution`] lists the registered nodes the
//!   sandbox's placement, latest execution and a named snapshot attribute to
//!   it, for scoping the storage credentials a node may receive.
//!   [`spaced_version_counts`] groups the rows and the observed states nodes
//!   publish by the template, `spaced` version and status the admin list
//!   shows. [`drain_gate_blockers`] counts the rows that block one node's
//!   release, and [`node_residents`] the rows node drain's resident scan and
//!   termination-blocking gate count against it.
//! * **So are single-question reads.** A read of the `sandboxes` row that
//!   callers made inline moves here whole, as a module named for the question
//!   it answers, such as [`restore_pod_owners`],
//!   [`stale_suspended_executions`], [`stopped_replacements`],
//!   [`placement_gate`] or [`template_usage`]
//!   (node drain's are [`evacuation_candidates`], [`evacuation_restores`],
//!   [`pinned_local_only`], [`pod_less_giveup`] and
//!   [`stopped_evacuations`]), and so does one
//!   that joins the row to what it references, as [`row_reads::owner`]
//!   (its organization) and [`debug_reads::record`] (its nodes) do.
//!   The two restore-lease reads the Direct restore takes before and after
//!   its claim stay beside that claim in [`direct`].
//!   Some such modules also read tables another store owns. For example,
//!   [`active_quarantines`], [`quarantine_recovery_authority`],
//!   [`quarantine_recovery_candidates`] and the locks in
//!   [`quarantine_publication`] join `sandbox_quarantine_state`, which
//!   belongs to `pplx-space-sandbox-quarantine-store`, and
//!   [`quarantine_publication::lock_pause_failed_recovery_candidates`] also
//!   locks the joined episode rows (`FOR UPDATE OF s, qs`).
//!   [`debug_reads::record`] joins `nodes` and `node_k8s`, which belong to
//!   `pplx-space-node-registration-store`; [`stopped_evacuations`] reads
//!   `nodes` too, and `snapshots`, which belongs to
//!   `pplx-space-snapshot-store`. [`pod_less_giveup`], the give-up's
//!   guards, reads `nodes`' drain columns, and `sandbox_observed_states`,
//!   which belongs to `pplx-space-sandbox-teardown`;
//!   [`drain_terminate::evacuation_verdict`], a v2 drain's evacuation
//!   record, reads `node_k8s` for the node's Kubernetes name. Both read the snapshot tables through
//!   `pplx-space-sandbox-portability`'s fragments.
//!   [`org_storage`] joins the owning organization's row in `organizations`,
//!   which no store owns yet, for its configured snapshot storage.
//! * **The api's response row and list pages live in
//!   [`direct::sandbox_listing`].** They read a sandbox's node from its
//!   Direct route, and the admin list filters on the node the response
//!   reports, so they moved there whole; the module shares only its
//!   projection and join constants, private to it and its children, and
//!   writes everything else, the page walk included, whole in each
//!   statement. They also read
//!   tables this crate does not declare: `users`, `organizations`,
//!   `templates`, `template_releases`, `template_release_tags`, `nodes`,
//!   `node_k8s`, `node_direct`, `sandbox_direct_route_identities` and
//!   `node_facet_observed_status`.
//! * **Sibling tables get a module each.** The unlocked reads and the
//!   unguarded steps that callers ran on the sandbox-scoped tables this
//!   crate declares, mostly inside a larger transaction, move into modules
//!   named for the table: [`port_exposures`],
//!   [`snapshot_inventory`], [`node_local_backup_pending`],
//!   [`ecw_credential_epochs`], [`runtime_upgrade_dispatches`] and
//!   [`k8s_executions`]. [`k8s_executions`]
//!   holds the table's unlocked reads; its submodules, named for the
//!   transition or the path that issues them, hold the execution-ownership
//!   transitions and lock verbs, such as [`k8s_executions::activation_fence`],
//!   and the callers keep their transactions, lock order and outcome
//!   decisions (see the [`k8s_executions`] module docs). A step that is part
//!   of a transition statement stays in that transition's module. The other
//!   sibling-table modules also hold the guarded writes confined to their
//!   table, each a statement of its own with its guard whole, such as
//!   [`port_exposures::record_apply_states`],
//!   [`port_exposures::mark_applied`] and [`port_exposures::mark_failed`],
//!   and a step that more than one transition runs, such as
//!   [`port_exposures::invalidate_open_observations`]. The node-observation
//!   cache, `sandbox_observed_states` and its facet rows, is
//!   `pplx-space-sandbox-teardown`'s. [`snapshot_inventory`]'s rows, which
//!   cascade from the observed rows, stay here. A read of the
//!   `sandboxes` row alone, such as [`runtime_access`], gets a module named
//!   for the question it answers.
//! * **Statements that join a Direct table live under [`direct`].** A
//!   statement whose main table this crate declares, but which also joins
//!   one of the Direct substrate's tables (the ones archcheck's
//!   `pattern_ratchet.direct_tables` names), moves whole into a module
//!   under [`direct`] named for the question it answers, not into the
//!   table's module above: that rule lets a storage crate name those
//!   tables only in its `direct` module. Their callers aren't only the
//!   Direct substrate: [`direct::route_reads`] serves the api's sandbox
//!   responses and internal-api-server's data-plane sessions, and
//!   [`direct::service_route_reset`] internal-api-server's service routes.
//!   A statement whose main table is `sandbox_observed_states` lives in
//!   `pplx-space-sandbox-teardown`'s `direct` module instead, as the api's
//!   observed-state reads and internal-api-server's node publication do.
//!   [`any_undescribed_artifact_owner`] and
//!   [`auto_lifecycle_execution`], in this file, are the rule's baselined
//!   exceptions.
//!
//! # Fact kinds
//!
//! Where a write's doc names the kind of fact it writes, the kinds are: an
//! **intent** records what a caller asked for; an **operation step** claims,
//! advances or ends in-flight work, such as a lease, a marker or a
//! compensation; an **observed projection** copies what a node reported onto
//! the row; and an **inference** is the control plane concluding something on
//! its own, such as a sweeper's age limit, a repair or a drain give-up.
//!
//! # Growth policy
//!
//! [`SandboxRecord`] carries the row's identity/state core, not every column.
//! Columns join the record when a migrated caller needs them; the `SELECT`
//! list stays explicit so adding one is a reviewed change, not a `*`. Verbs
//! are added the same way — with their first migrated caller, never
//! speculatively — and so are transition modules, which arrive with their
//! first moved statement.
//!
//! The placement, lifecycle, and external lifecycle timestamps, the
//! evacuation restore target, the restore lease, the command-ready flag, the
//! local artifact's kind, origin and preserve flag, and the next restore
//! attempt and attempt count are the exception: they joined the record before
//! any production caller read them, so that tests can read them through [`get`]
//! instead of with raw SQL.
//!
//! Keep the module declarations below sorted.

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_snapshot_model::LocalArtifactId;

use std::collections::BTreeMap;
use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::{
    artifact_has_durable_copy, capture_rank, capture_registered_at, latest_full_snapshot_ready,
    restore_retry_source_snapshot_exists, sandbox_attached_anywhere, sandbox_attached_to_node,
    snapshot_durable_for_source_release,
};
use pplx_space_sql_locator::sql;
use serde::{Deserialize, Serialize};
use sqlx::types::JsonValue;
use time::OffsetDateTime;
use uuid::Uuid;

pub mod action_stamp;
pub mod active_quarantines;
pub mod admin_occupancy;
pub mod artifact_marker;
pub mod attribute_runtime;
pub mod auto_lifecycle_delete_completion;
pub mod create;
pub mod debug_reads;
pub mod delete;
pub mod deleted_rows;
pub mod direct;
pub mod drain;
pub mod drain_admission;
pub mod drain_gate_blockers;
pub mod drain_terminate;
pub mod ecw_credential_epochs;
pub mod evacuation_candidates;
pub mod evacuation_restores;
pub mod external_lifecycle_timestamps;
pub mod fork_source_lifecycle;
pub mod idle_delete;
pub mod ingest;
pub mod intent;
pub mod k8s_executions;
pub mod k8s_node_attribution;
mod lifecycle;
pub mod lost;
pub mod memory_drop;
pub mod node_desired_state;
pub mod node_holds;
pub mod node_local_backup_pending;
pub mod node_placements;
pub mod node_residents;
pub mod org_storage;
pub mod orphan;
pub mod pinned_local_only;
pub mod placement_gate;
pub mod pod_less_giveup;
pub mod pod_tracking;
pub mod port_exposures;
pub mod published_quarantine_candidates;
pub mod quarantine;
pub mod quarantine_publication;
pub mod quarantine_recovery_authority;
pub mod quarantine_recovery_candidates;
pub mod ready_suspend_projection;
pub mod repair;
pub mod restore_dispatch_fence;
pub mod restore_lease;
pub mod restore_pin;
pub mod restore_pod_owners;
pub mod restore_source;
pub mod row_locks;
pub mod row_reads;
pub mod runtime_access;
pub mod runtime_population;
pub mod runtime_upgrade_dispatches;
pub mod sandbox_id_bounds;
pub mod snapshot_capture_fields;
pub mod snapshot_inventory;
pub mod snapshot_retention_claim;
pub mod snapshot_retention_finalize;
pub mod spaced_version_counts;
pub mod stale_suspended_executions;
pub mod started_recovery_source;
pub mod stopped_evacuations;
pub mod stopped_replacement_claim;
pub mod stopped_replacements;
pub mod stuck;
pub mod suspend;
pub mod suspend_reads;
pub mod suspended_environment_pins;
pub mod sweeper;
pub mod template_usage;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
pub mod tombstone;
pub mod wake;

pub use create::{SandboxCreate, insert_pooled, insert_unplaced};
pub use lifecycle::StoredSandboxLifecycle;

/// The `sandboxes.metadata` document: caller-supplied labels, untyped by
/// design. Distinct from the validated `SandboxMetadata` newtype in
/// `pplx-space-sandbox-model` — that one enforces a key/value vocabulary,
/// this one is whatever a caller already stored. Unifying them is its own
/// change.
pub type SandboxMetadata = BTreeMap<String, SandboxMetadataValue>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SandboxMetadataValue {
    String(String),
    Number(i64),
    Bool(bool),
}

/// A sandbox-store operation failed. A malformed stored row surfaces as a
/// [`DbError`] that wraps the driver's decode error, like every other typed
/// column.
#[derive(Debug, thiserror::Error)]
pub enum SandboxStoreError {
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Lets a verb's `?` turn the driver's error into this one, losslessly,
/// through [`DbError`]'s own conversion.
impl From<sqlx::Error> for SandboxStoreError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(DbError::from(error))
    }
}

/// Migration scaffolding: callers converted to the store one statement at a
/// time still sit in functions whose error type is `sqlx::Error`, and `?`
/// needs this conversion until their surrounding transaction moves in too.
/// Lossless while the enum has one transparent variant; delete it when the
/// last such caller is gone rather than letting it harden into API.
impl From<SandboxStoreError> for sqlx::Error {
    fn from(error: SandboxStoreError) -> Self {
        match error {
            SandboxStoreError::Database(source) => sqlx::Error::from(source),
        }
    }
}

/// The identity/state core of one `sandboxes` row.
///
/// `lifecycle` and `placement` stay `String` deliberately: the stored values
/// are a wider vocabulary than any one caller's enum, and today's probe
/// callers compare against `as_str()` forms. Typing them changes how garbage
/// rows fail and is its own change, not a side effect of consolidation.
#[derive(Clone, Debug, sqlx::FromRow)]
pub struct SandboxRecord {
    pub id: SandboxId,
    pub name: Option<String>,
    pub user_id: UserId,
    pub org_id: OrgId,
    pub managed_by: SubstrateKind,
    pub lifecycle: String,
    pub placement: String,
    pub active_node_id: Option<NodeId>,
    pub target_node_id: Option<NodeId>,
    pub template_id: Option<String>,
    /// The node-local artifact the sandbox would restore from. Joined the
    /// record with the drain-promotion caller (its first migrated reader),
    /// per the growth policy above.
    pub current_local_artifact_id: Option<LocalArtifactId>,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
    // The fields below joined ahead of any production caller; see the
    // crate's growth policy. Stored vocabularies
    // (`evacuation_restore_target`, `current_local_artifact_kind`,
    // `current_local_artifact_origin`) stay raw, as `lifecycle` does.
    pub placement_changed_at: Option<OffsetDateTime>,
    pub lifecycle_changed_at: OffsetDateTime,
    pub evacuation_restore_target: Option<String>,
    pub restore_lease_token: Option<Uuid>,
    pub restore_lease_expires_at: Option<OffsetDateTime>,
    pub command_ready_pending: bool,
    pub current_local_artifact_kind: Option<String>,
    pub current_local_artifact_origin: Option<String>,
    pub preserve_local_artifact_on_restore_failure: bool,
    pub next_restore_attempt_at: Option<OffsetDateTime>,
    pub restore_attempt_count: i32,
    pub last_external_stopped_at: Option<OffsetDateTime>,
    pub last_external_activated_at: Option<OffsetDateTime>,
}

/// Fetch one sandbox row by id. `None` when no row exists.
///
/// Accepts a pool for a plain read or a transaction connection for a read
/// inside a caller's transaction (without taking a lock — see the crate docs
/// for why `FOR UPDATE` reads are not this verb).
pub async fn get(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<SandboxRecord>, SandboxStoreError> {
    let record = sqlx::query_as::<_, SandboxRecord>(sql!(
        "SELECT id, name, user_id, org_id, managed_by, lifecycle, placement,
                active_node_id, target_node_id, template_id,
                current_local_artifact_id, created_at, updated_at,
                placement_changed_at, lifecycle_changed_at,
                evacuation_restore_target, restore_lease_token,
                restore_lease_expires_at, command_ready_pending,
                current_local_artifact_kind, current_local_artifact_origin,
                preserve_local_artifact_on_restore_failure,
                next_restore_attempt_at, restore_attempt_count,
                last_external_stopped_at, last_external_activated_at
         FROM sandboxes
         WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(record)
}

/// How long a deleted sandbox's row is kept, measured from its last update,
/// before the cluster-controller's tombstone retention removes it. Until then
/// the row still holds `sandboxes`' foreign keys, such as the one to its user.
/// The same retention applies to deleted templates' rows.
pub const DELETED_SANDBOX_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// What `user_id`'s `sandboxes` rows are, as far as deleting the user goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UserSandboxRows {
    /// The user has no sandbox rows.
    None,
    /// At least one of them is not deleted.
    Live,
    /// Every one is deleted; retention removes the last around this time.
    DeletedOnly { retained_until: OffsetDateTime },
}

/// Classify `user_id`'s sandbox rows; see [`UserSandboxRows`].
pub async fn user_sandbox_rows(
    executor: impl Executor<'_>,
    user_id: UserId,
) -> Result<UserSandboxRows, SandboxStoreError> {
    let (live, retained_until) = sqlx::query_as::<_, (Option<bool>, Option<OffsetDateTime>)>(sql!(
        "SELECT bool_or(lifecycle <> 'deleted'),
                MAX(COALESCE(updated_at, created_at)) + make_interval(secs => $2)
         FROM sandboxes
         WHERE user_id = $1"
    ))
    .bind(user_id)
    .bind(DELETED_SANDBOX_RETENTION.as_secs_f64())
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(match (live, retained_until) {
        (Some(true), _) => UserSandboxRows::Live,
        (Some(false), Some(retained_until)) => UserSandboxRows::DeletedOnly { retained_until },
        _ => UserSandboxRows::None,
    })
}

/// Whether `org_id` has any `sandboxes` row, deleted ones kept for retention
/// included: the rows `sandboxes_org_id_fkey` holds the organization by.
pub async fn org_has_sandbox_rows(
    executor: impl Executor<'_>,
    org_id: OrgId,
) -> Result<bool, SandboxStoreError> {
    let exists = sqlx::query_scalar(sql!(
        "SELECT EXISTS (SELECT 1 FROM sandboxes WHERE org_id = $1)"
    ))
    .bind(org_id)
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(exists)
}

/// The network-policy inputs of one sandbox placed on a node: its own
/// override, its generation, and the policy of its template.
///
/// Both documents are returned untyped: this crate does not own the
/// network-policy schema, so the caller that does decodes them at its
/// boundary.
#[derive(Clone, Debug, sqlx::FromRow)]
pub struct SandboxNetworkPolicyInputs {
    pub sandbox_id: SandboxId,
    pub template_id: Option<String>,
    /// `sandboxes.network_policy_override_json`; `None` when the sandbox
    /// inherits its template's policy.
    pub network_policy_json: Option<JsonValue>,
    pub network_policy_generation: i64,
    /// `templates.network_policy_json` of the sandbox's template, when the
    /// template exists and has one.
    pub template_network_policy_json: Option<JsonValue>,
}

/// The network-policy inputs for those of `sandbox_ids` that are placed on
/// `node_id`, active or as the target of a pending migration. A requested id
/// that is not placed there is absent from the result, not an error: the
/// caller is a node asking about its own set.
pub async fn network_policy_inputs_placed_on(
    executor: impl Executor<'_>,
    node_id: NodeId,
    sandbox_ids: &[SandboxId],
) -> Result<Vec<SandboxNetworkPolicyInputs>, SandboxStoreError> {
    if sandbox_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as::<_, SandboxNetworkPolicyInputs>(sql!(
        "SELECT s.id AS sandbox_id,
                s.template_id,
                s.network_policy_override_json AS network_policy_json,
                s.network_policy_generation,
                t.network_policy_json AS template_network_policy_json
         FROM sandboxes s
         LEFT JOIN templates t ON t.name = s.template_id
         WHERE s.id = ANY($1)
           AND (s.active_node_id = $2 OR s.target_node_id = $2)"
    ))
    .bind(sandbox_ids)
    .bind(node_id)
    .fetch_all(executor.into_sqlx())
    .await?;
    Ok(rows)
}

/// The snapshot storage of one sandbox's organization, read by the node that
/// holds the sandbox. `org_storage_uri` is `None` when the organization has
/// no override and the deployment default applies.
#[derive(Clone, Debug, sqlx::FromRow)]
pub struct SandboxSnapshotStorage {
    pub org_storage_uri: Option<String>,
}

/// The organization snapshot storage of `sandbox_id`, when that sandbox is
/// placed on one of `node_ids`: active there, or the target of a pending
/// migration or restore. A sandbox placed elsewhere is `None`, not an error:
/// the caller is a node asking about its own set.
pub async fn snapshot_storage_placed_on(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    node_ids: &[NodeId],
) -> Result<Option<SandboxSnapshotStorage>, SandboxStoreError> {
    let row = sqlx::query_as::<_, SandboxSnapshotStorage>(sql!(
        "SELECT o.snapshot_base_object_storage_uri AS org_storage_uri
         FROM sandboxes s
         JOIN organizations o ON o.id = s.org_id
         WHERE s.id = $1
           AND (s.active_node_id = ANY($2) OR s.target_node_id = ANY($2))"
    ))
    .bind(sandbox_id)
    .bind(node_ids)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row)
}

/// One of `candidates` that this node may still be holding local bytes for, if
/// any: it has a local-artifact marker, that artifact has no durable copy, and
/// it has not *demonstrably* left this node. `None` when every candidate is
/// accounted for.
///
/// **Which one is unspecified.** The statement is `LIMIT 1` with no
/// `ORDER BY`, so the row is whichever the planner reaches first. Today's
/// caller only asks whether the set is empty. A caller that needs a stable
/// answer — naming the sandbox that blocked a census, or iterating to drain
/// the set — must add an ordering rather than assume one.
///
/// "Demonstrably left" is the exclusion, and it is narrow: at least one
/// residency signal names some node **and** none of them names this one. A
/// sandbox whose signals disagree — one naming this node, another naming a
/// different one — is still returned, because one of them still says the
/// bytes could be here.
///
/// Used by the pending-backup census mirror to decide whether a node's report
/// may be trusted when it omits a sandbox the control plane thinks is holding
/// something. A wrong answer here lets a drain retire the host of an
/// artifact's only copy, so the residency test is a **union** of every signal
/// that can name a node — `active_node_id`, `target_node_id`, and a
/// direct-route sandbox's `current_node_id` — rather than a preference among
/// them. A sandbox counts as departed only when no signal names this node and
/// at least one names another.
///
/// **Why the union, when the publish path prefers instead.**
/// `publish_sandbox_states` scopes its observed-state write with
/// `COALESCE(direct_route.current_node_id, s.active_node_id)`
/// (`internal/api/server/src/published_state.rs:2259`) — the route *over*
/// `active_node_id`. That is right for choosing whose observation to record,
/// where picking wrong drops one status row. It is wrong here, where picking
/// wrong certifies a census for the node whose disk holds the artifact. The
/// two columns can only disagree in one direction: the receipt upsert moves
/// `current_node_id` to a different node only when `sandboxes.active_node_id`
/// already names it
/// (`crates/l30_storage/direct/store/src/route_identities.rs:144-152`), and
/// the restore path writes route and placement in one transaction that rolls
/// back unless the placement update matches
/// (`crates/l40_api/substrate/direct/src/lib.rs:1343-1363`). So on a
/// disagreement `active_node_id` is the later writer, and preferring the route
/// would read a sandbox still resident here as departed.
///
/// **What is shared with the drain, and what is not.** The durability
/// fragment — `artifact_has_durable_copy` — comes from
/// `pplx-space-sandbox-portability` rather than being spelled here, because
/// the drain that reads the queue has to agree with the census that wrote it
/// about what makes an artifact durable, and a second spelling is how the two
/// drift. Residency is deliberately **not** shared: this predicate unions the
/// direct route, and `queued_artifact_recoverable_without_node` — the delete
/// guard — reads only the two `sandboxes` columns. That divergence is
/// intentional and documented at the delete guard; do not "repair" it by
/// unioning the route there, which would open its departed-marker arm for a
/// sandbox the `sandboxes` columns place nowhere. This verb shares no notion
/// of "recoverable" with that guard and never calls it.
///
/// Being a composition rather than a column list is also why this is a
/// predicate verb rather than a row `get`.
pub async fn any_undescribed_artifact_owner(
    executor: impl Executor<'_>,
    node_id: NodeId,
    candidates: &[SandboxId],
) -> Result<Option<SandboxId>, SandboxStoreError> {
    if candidates.is_empty() {
        return Ok(None);
    }
    /// Built once: every input is a literal or a bind placeholder.
    static ANY_UNDESCRIBED_ARTIFACT_OWNER: LazyLock<String> = LazyLock::new(|| {
        let attached_here = format!(
            "(\n\
                 {}\n\
                 OR direct_route.current_node_id IS NOT DISTINCT FROM $2\n\
             )",
            sandbox_attached_to_node("sandboxes", "$2")
        );
        let attached_anywhere = format!(
            "(\n\
                 {}\n\
                 OR direct_route.current_node_id IS NOT NULL\n\
             )",
            sandbox_attached_anywhere("sandboxes")
        );
        let marker_durable = artifact_has_durable_copy(
            "sandboxes.id",
            "sandboxes.current_local_artifact_id",
            "sandboxes.current_local_artifact_kind",
        );
        sql!(
            format!(
                "SELECT sandboxes.id
                   FROM sandboxes
                   LEFT JOIN sandbox_direct_route_identities direct_route
                     ON direct_route.sandbox_id = sandboxes.id
                  WHERE sandboxes.id = ANY($1)
                    AND sandboxes.current_local_artifact_id IS NOT NULL
                    AND NOT {marker_durable}
                    AND NOT ({attached_anywhere} AND NOT {attached_here})
                  LIMIT 1"
            )
            .as_str()
        )
    });
    let holding: Option<Uuid> =
        sqlx::query_scalar(sqlx::AssertSqlSafe(ANY_UNDESCRIBED_ARTIFACT_OWNER.as_str()))
            .bind(candidates)
            .bind(node_id.as_uuid())
            .fetch_optional(executor.into_sqlx())
            .await?;
    Ok(holding.map(SandboxId::from_uuid))
}

/// Whether `sandbox_id` is durably restorable from a ready snapshot the
/// restore would select. A `restoring` row needs a source in its retry window
/// ([`restore_retry_source_snapshot_exists`]). Any other row must pass both
/// the marker-aware test the node-drain source release uses
/// ([`snapshot_durable_for_source_release`]) and the newest-snapshot test
/// ([`latest_full_snapshot_ready`]): a sandbox marked to a local artifact
/// needs that artifact's ready backup with no newer full suspend upload in
/// flight, an evacuation-marked one a ready newest
/// full snapshot, and any other unmarked one a ready full snapshot fresher
/// than its last placement change with no newer full row in any state. That
/// last rule is stricter than the user restore selector, which would still
/// pick the fresh ready snapshot under a newer failed row; erring that way
/// only holds a release. An older ready snapshot the restore wouldn't select
/// doesn't count. `false` for a missing sandbox.
pub async fn durably_restorable(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, SandboxStoreError> {
    /// Built once: every input is a literal or a bind placeholder.
    static DURABLY_RESTORABLE: LazyLock<String> = LazyLock::new(|| {
        let durable = snapshot_durable_for_source_release("s");
        let newest_ready = latest_full_snapshot_ready("s");
        let retry_source = restore_retry_source_snapshot_exists("s");
        let (pinned_rank, inflight_rank) = (capture_rank("pinned"), capture_rank("inflight"));
        let (pinned_reg, inflight_reg) = (
            capture_registered_at("pinned"),
            capture_registered_at("inflight"),
        );
        let newer_inflight = format!(
            "s.current_local_artifact_id IS NOT NULL AND EXISTS (\
            SELECT 1 FROM snapshots inflight \
            CROSS JOIN LATERAL (SELECT {inflight_rank} AS r, {inflight_reg} AS reg) ir \
            WHERE inflight.sandbox_id = s.id \
              AND inflight.type = 'full' \
              AND inflight.state = 'creating' \
              AND COALESCE(inflight.artifact_origin, 'suspend') = 'suspend' \
              AND inflight.local_artifact_id IS DISTINCT FROM s.current_local_artifact_id \
              AND NOT EXISTS (\
                  SELECT 1 FROM snapshots pinned \
                  JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = pinned.id \
                  CROSS JOIN LATERAL (SELECT {pinned_rank} AS r) pr \
                  WHERE pinned.sandbox_id = s.id \
                    AND ssl.orphaned_at IS NULL \
                    AND pinned.local_artifact_id = s.current_local_artifact_id \
                    AND pinned.artifact_kind = s.current_local_artifact_kind \
                    AND pinned.type = 'full' \
                    AND pinned.state = 'ready' \
                    AND ((pr.r IS NOT NULL AND ir.r IS NOT NULL AND pr.r > ir.r) \
                         OR ((pr.r IS NULL OR ir.r IS NULL OR pr.r = ir.r) AND {pinned_reg} > ir.reg))))"
        );
        sql!(
            format!(
                "SELECT COALESCE((
                     SELECT CASE
                                WHEN s.lifecycle = 'restoring' THEN {retry_source}
                                ELSE ({durable}) AND ({newest_ready}) AND NOT ({newer_inflight})
                            END
                       FROM sandboxes s
                      WHERE s.id = $1
                 ), FALSE)"
            )
            .as_str()
        )
    });
    Ok(
        sqlx::query_scalar(sqlx::AssertSqlSafe(DURABLY_RESTORABLE.as_str()))
            .bind(sandbox_id)
            .fetch_one(executor.into_sqlx())
            .await?,
    )
}

/// A three-state patch for one column.
///
/// `Option` cannot express this: it collapses "leave the column alone" and
/// "write NULL" onto the same value. Both are reachable states for a
/// nullable column, and on the resource columns `NULL` is meaningful — it
/// means "inherit the template default", the same semantics
/// `SandboxNetworkPolicyPatch::InheritTemplateDefault` carries on the api's
/// network-policy patch.
///
/// Columns declared `NOT NULL` take a plain `Option` instead; there is no
/// third state for the schema to represent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldPatch<T> {
    /// Leave the stored value alone.
    Unchanged,
    /// Overwrite with this value.
    Set(T),
    /// Write `NULL`.
    Clear,
}

/// Written out rather than derived: `#[derive(Default)]` would add a
/// `T: Default` bound, but `Unchanged` holds no `T`, so the default is
/// available for every `T`. The bound would otherwise propagate to
/// `SandboxDesiredStatePatch`'s own derive the first time a field's type is
/// not itself `Default`, and report there rather than here.
impl<T> Default for FieldPatch<T> {
    fn default() -> Self {
        Self::Unchanged
    }
}

impl<T> FieldPatch<T> {
    /// `(write?, value)` — the pair each `CASE WHEN` arm binds.
    fn binds(self) -> (bool, Option<T>) {
        match self {
            FieldPatch::Unchanged => (false, None),
            FieldPatch::Set(value) => (true, Some(value)),
            FieldPatch::Clear => (true, None),
        }
    }
}

/// The plain, unguarded desired-configuration columns of a `sandboxes` row.
///
/// Deliberately excludes anything whose write is a correctness mechanism
/// rather than a field assignment: the placement/lifecycle columns (see the
/// boundary rules above), and `network_policy_override_json`, whose write
/// re-checks a generation.
#[derive(Debug, Default, Clone, Copy)]
pub struct SandboxDesiredStatePatch<'a> {
    /// `NOT NULL` column — two states are all the schema permits.
    pub metadata: Option<&'a SandboxMetadata>,
    pub vcpu: FieldPatch<i32>,
    pub memory_mib: FieldPatch<i32>,
}

/// Apply a desired-configuration patch. `false` when no row has this id —
/// an outcome, not an error, exactly as for a guarded write that loses.
///
/// `updated_at` is deliberately not assigned here. The
/// `sandboxes_set_updated_at` trigger stamps it, and only when a column
/// outside `{updated_at, last_used_at, last_access_at, last_command_at,
/// next_auto_event_at}` actually changed; writing it explicitly makes the
/// trigger return early and defeats that no-op detection.
///
/// This row carries four further `BEFORE UPDATE` triggers, two of which
/// (`sandboxes_clear_restore_lease` and
/// `sandboxes_clear_evacuation_restore_target`) have no column-change guard. They
/// fire on any update regardless of which columns this sets, so an
/// all-`Unchanged` patch is still not a database no-op.
pub async fn update_desired_state(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    patch: SandboxDesiredStatePatch<'_>,
) -> Result<bool, SandboxStoreError> {
    let (write_vcpu, vcpu) = patch.vcpu.binds();
    let (write_memory_mib, memory_mib) = patch.memory_mib.binds();
    let result = sqlx::query(sql!(
        "UPDATE sandboxes
            SET metadata   = COALESCE($2, metadata),
                vcpu       = CASE WHEN $3 THEN $4 ELSE vcpu END,
                memory_mib = CASE WHEN $5 THEN $6 ELSE memory_mib END
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(patch.metadata.map(sqlx::types::Json))
    .bind(write_vcpu)
    .bind(vcpu)
    .bind(write_memory_mib)
    .bind(memory_mib)
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected() > 0)
}

#[cfg(test)]
mod tests;

/// Observe restore ownership using the database clock; this never claims work.
pub async fn restore_owner_active(
    executor: impl Executor<'_>,
    id: SandboxId,
) -> Result<bool, SandboxStoreError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT COALESCE(restore_lease_expires_at > NOW(), false) FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(executor.into_sqlx())
    .await?
    .unwrap_or(false))
}

/// A sandbox's stored lifecycle and policy, and whether something is about to
/// activate it.
#[derive(Clone, Debug, sqlx::FromRow)]
pub struct SandboxActivationObservation {
    /// The stored value, a `String` as on [`SandboxRecord::lifecycle`].
    pub lifecycle: String,
    /// An operation that brings the sandbox back to running (start, resume,
    /// restore or wake) is queued or running for it.
    pub activation_pending: bool,
    /// The sandbox's stored lifecycle policy, read with the lifecycle.
    #[sqlx(json)]
    pub auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy,
}

/// Observe the org's sandbox's lifecycle, policy and pending activation, the
/// sandbox also named by its operation `target_id`. One statement, so an
/// activation that finishes meanwhile is seen with the lifecycle it left
/// behind, never as an old lifecycle with no activation coming. `None` when
/// the org has no such sandbox. Observation only: it never claims the work.
pub async fn activation_observation(
    executor: impl Executor<'_>,
    org_id: OrgId,
    sandbox_id: SandboxId,
    target_id: &str,
) -> Result<Option<SandboxActivationObservation>, SandboxStoreError> {
    Ok(sqlx::query_as::<_, SandboxActivationObservation>(sql!(
        "SELECT s.lifecycle,
                s.auto_lifecycle_json AS auto_lifecycle,
                EXISTS (
                    SELECT 1
                      FROM public_operations
                     WHERE org_id = s.org_id
                       AND target_type = 'sandbox'
                       AND target_id = $3
                       AND kind IN ('start_sandbox', 'resume_sandbox', 'restore_sandbox', 'wake_sandbox')
                       AND state IN ('queued', 'running')
                ) AS activation_pending
           FROM sandboxes s
          WHERE s.id = $1
            AND s.org_id = $2"
    ))
    .bind(sandbox_id)
    .bind(org_id)
    .bind(target_id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// Replace desired lifecycle policy and clear its stale published observation.
pub async fn set_auto_lifecycle_policy(
    executor: impl Executor<'_>,
    id: SandboxId,
    policy: &pplx_space_auto_lifecycle::AutoLifecyclePolicy,
) -> Result<bool, SandboxStoreError> {
    Ok(sqlx::query(sql!(
        "UPDATE sandboxes SET auto_lifecycle_json = $1,
            auto_lifecycle_state_json = '{}'::jsonb, next_auto_event_at = NULL WHERE id = $2"
    ))
    .bind(sqlx::types::Json(policy))
    .bind(id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        == 1)
}

/// Desired policy for an execution whose ownership has already been acquired.
/// Read after the claim, so a policy-only update accepted before that claim is
/// included even when the caller's original sandbox snapshot predates it.
pub async fn auto_lifecycle_policy(
    executor: impl Executor<'_>,
    id: SandboxId,
) -> Result<Option<pplx_space_auto_lifecycle::AutoLifecyclePolicy>, SandboxStoreError> {
    let policy =
        sqlx::query_scalar::<_, sqlx::types::Json<pplx_space_auto_lifecycle::AutoLifecyclePolicy>>(
            sql!("SELECT auto_lifecycle_json FROM sandboxes WHERE id = $1"),
        )
        .bind(id)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(policy.map(|policy| policy.0))
}

/// Ownership evidence for deciding whether a timeout needs a live mutation.
/// A caller that persists a policy, or that concludes a `started` row has no
/// runtime, must lock the sandbox row before this read and hold the lock
/// through persistence. A read without the lock sees only committed state; a
/// caller that writes nothing may act on it only if being ordered before any
/// writer still holding the row lock is acceptable. A missing route alone is
/// not absence.
#[derive(Debug, sqlx::FromRow)]
pub struct AutoLifecycleExecution {
    pub managed_by: SubstrateKind,
    pub lifecycle: String,
    pub placement: String,
    pub active_node_id: Option<NodeId>,
    pub target_node_id: Option<NodeId>,
    pub execution_generation: Option<i64>,
    pub has_direct_route: bool,
    pub has_activation_lease: bool,
    #[sqlx(json)]
    pub policy: pplx_space_auto_lifecycle::AutoLifecyclePolicy,
}

impl AutoLifecycleExecution {
    /// A row with no placement, no active or target node, no execution
    /// generation, no direct route and no activation lease has no execution,
    /// but only if its substrate
    /// [proves execution absence](SubstrateKind::proves_execution_absence).
    pub fn proves_no_execution(&self) -> bool {
        self.managed_by.proves_execution_absence()
            && self.placement == "unplaced"
            && self.active_node_id.is_none()
            && self.target_node_id.is_none()
            && self.execution_generation.is_none()
            && !self.has_direct_route
            && !self.has_activation_lease
    }
}

pub async fn auto_lifecycle_execution(
    executor: impl Executor<'_>,
    id: SandboxId,
) -> Result<Option<AutoLifecycleExecution>, SandboxStoreError> {
    Ok(sqlx::query_as::<_, AutoLifecycleExecution>(sql!(
        "SELECT s.managed_by, s.lifecycle, s.placement,
                s.active_node_id, s.target_node_id,
                COALESCE(e.generation, r.execution_generation) AS execution_generation,
                r.sandbox_id IS NOT NULL AS has_direct_route,
                s.restore_lease_token IS NOT NULL AS has_activation_lease,
                s.auto_lifecycle_json AS policy
         FROM sandboxes s
         LEFT JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id AND e.active
         LEFT JOIN sandbox_direct_route_identities r ON r.sandbox_id = s.id
         WHERE s.id = $1"
    ))
    .bind(id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// Immutable operator profile names selected at create.
/// Tenant policy replacements never write this column.
pub async fn egress_profiles(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<Vec<String>>, SandboxStoreError> {
    Ok(
        sqlx::query_scalar(sql!("SELECT egress_profiles FROM sandboxes WHERE id = $1"))
            .bind(sandbox_id)
            .fetch_optional(executor.into_sqlx())
            .await?,
    )
}
