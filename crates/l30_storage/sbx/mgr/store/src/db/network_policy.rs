//! Network-policy columns, the live-gateway check, and the node dirty-ref outbox.

use super::*;

const RECONCILE_FACET_NETWORK_POLICY: i32 = 1;

const RECONCILE_FACET_SANDBOX_INVENTORY: i32 = 2;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NetworkPolicyAppliedSource {
    #[default]
    Unknown,
    Template,
    Override,
}

impl NetworkPolicyAppliedSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "",
            Self::Template => "template",
            Self::Override => "override",
        }
    }

    pub(super) fn parse(value: &str) -> Self {
        value.parse().unwrap_or(Self::Unknown)
    }

    pub fn as_proto(self) -> i32 {
        match self {
            Self::Unknown => NetworkPolicySource::Unspecified as i32,
            Self::Template => NetworkPolicySource::Template as i32,
            Self::Override => NetworkPolicySource::Override as i32,
        }
    }
}

impl fmt::Display for NetworkPolicyAppliedSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for NetworkPolicyAppliedSource {
    type Err = NetworkPolicyAppliedSourceParseError;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value {
            "" => Ok(Self::Unknown),
            "template" => Ok(Self::Template),
            "override" => Ok(Self::Override),
            _ => Err(NetworkPolicyAppliedSourceParseError),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
#[error("network policy applied source must be template or override")]
pub struct NetworkPolicyAppliedSourceParseError;

pub fn set_network_policy_fields(
    conn: &Connection,
    id: &str,
    network_policy_override: Option<&NetworkPolicy>,
    network_policy_generation: u64,
    network_policy_authority: PolicyAuthority,
) -> Result<()> {
    let network_policy_override_json = network_policy_override
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    conn.execute(
        "UPDATE sandboxes
         SET network_policy_override_json = ?1,
             network_policy_generation = ?2,
             network_policy_authority = ?3,
             updated_at = ?4
         WHERE id = ?5",
        params![
            network_policy_override_json.as_deref(),
            u64_to_sql_i64(network_policy_generation),
            network_policy_authority.as_str(),
            now()?,
            id
        ],
    )?;
    Ok(())
}

/// [`set_network_policy_fields`] for a pool adoption, unless `forward_rules`
/// refuses replacing the donor's stored override with
/// `network_policy_override`. Answers whether it wrote. Run it in the
/// adoption's transaction, so the refusal is decided against the override the
/// write replaces.
pub fn adopt_network_policy_fields(
    conn: &Connection,
    id: &str,
    network_policy_override: Option<&NetworkPolicy>,
    network_policy_generation: u64,
    network_policy_authority: PolicyAuthority,
    forward_rules: ForwardRulesWrite,
) -> Result<bool> {
    let stored_json = conn.query_row(
        "SELECT network_policy_override_json FROM sandboxes WHERE id = ?1",
        params![id],
        |row| row.get::<_, Option<String>>(0),
    )?;
    if forward_rules.refuses(stored_json.as_deref(), network_policy_override) {
        return Ok(false);
    }
    set_network_policy_fields(
        conn,
        id,
        network_policy_override,
        network_policy_generation,
        network_policy_authority,
    )?;
    Ok(true)
}

/// Whether a write may change a sandbox's policy when forward rules are
/// involved.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ForwardRulesWrite {
    /// The request names the policy it expects, so any write may proceed.
    Guarded,
    /// The request has no expected policy reference, so a write that replaces
    /// or installs forward rules is refused. `template_default_has_rules`
    /// says whether the template default the sandbox inherits, or would
    /// inherit after the write, has them.
    Unguarded { template_default_has_rules: bool },
}

impl ForwardRulesWrite {
    /// Whether replacing the stored override (`None` inherits) with
    /// `requested` is refused. A stored override that doesn't decode is read
    /// as having no rules: writers reject rules until they accept them, and
    /// refusing it would block the update that repairs the row.
    fn refuses(self, stored_json: Option<&str>, requested: Option<&NetworkPolicy>) -> bool {
        let Self::Unguarded {
            template_default_has_rules,
        } = self
        else {
            return false;
        };
        let stored_has_rules = match stored_json {
            None => template_default_has_rules,
            Some(json) => serde_json::from_str::<NetworkPolicy>(json)
                .is_ok_and(|policy| policy.has_egress_forward_rules()),
        };
        stored_has_rules
            || requested.map_or(
                template_default_has_rules,
                NetworkPolicy::has_egress_forward_rules,
            )
    }
}

const REFUSED_UNGUARDED: NetworkPolicyOverrideUpdateOutcome = NetworkPolicyOverrideUpdateOutcome {
    decision: NetworkPolicyOverrideUpdate::RefusedUnguarded,
    queued_live_gateway: false,
    queued_dirty_ref: false,
};

/// Write a sandbox's override when the request's generation and authority
/// allow it. A write that [`ForwardRulesWrite`] refuses is left undone and
/// the answer is `RefusedUnguarded`, decided in the same transaction as the
/// write. A request that changes nothing isn't refused.
#[allow(
    clippy::too_many_arguments,
    reason = "the write, its precondition and what it queues"
)]
pub fn update_network_policy_override(
    conn: &Connection,
    id: &str,
    network_policy_override: Option<&NetworkPolicy>,
    network_policy_generation: u64,
    authority: PolicyAuthority,
    enqueue_live_gateway: bool,
    mark_dirty: bool,
    forward_rules: ForwardRulesWrite,
) -> Result<NetworkPolicyOverrideUpdateOutcome> {
    let network_policy_override_json = network_policy_override
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let generation = u64_to_sql_i64(network_policy_generation);
    let tx = immediate_transaction(conn)?;
    let (existing_json, existing_generation, existing_authority) = tx.query_row(
        "SELECT network_policy_override_json, network_policy_generation, network_policy_authority
         FROM sandboxes
         WHERE id = ?1",
        params![id],
        |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, i64>(1)?,
                parse_policy_authority(row.get::<_, String>(2)?.as_str(), 2)?,
            ))
        },
    )?;

    let mut queued_live_gateway = false;
    let mut queued_dirty_ref = false;
    let plan = decide_network_policy_override_update(
        NetworkPolicyOverrideExisting {
            json: existing_json.as_deref(),
            generation: existing_generation,
            authority: existing_authority,
        },
        NetworkPolicyOverrideRequested {
            json: network_policy_override_json.as_deref(),
            generation,
            authority,
        },
    );
    let decision = match plan {
        NetworkPolicyOverrideUpdatePlan::Apply {
            generation,
            authority,
        } => {
            if forward_rules.refuses(existing_json.as_deref(), network_policy_override) {
                return Ok(REFUSED_UNGUARDED);
            }
            tx.execute(
                "UPDATE sandboxes
             SET network_policy_override_json = ?1,
                 network_policy_generation = ?2,
                 network_policy_authority = ?3,
                 updated_at = ?4
             WHERE id = ?5",
                params![
                    network_policy_override_json.as_deref(),
                    generation,
                    authority.as_str(),
                    now()?,
                    id
                ],
            )?;
            if enqueue_live_gateway {
                queued_live_gateway = has_live_network_policy_gateway(&tx, id)?;
            }
            if mark_dirty {
                queued_dirty_ref = enqueue_node_dirty_network_policy_sandbox_tx(&tx, id)?;
            }
            NetworkPolicyOverrideUpdate::Apply
        }
        NetworkPolicyOverrideUpdatePlan::RepairIfLiveGateway => {
            if enqueue_live_gateway {
                queued_live_gateway = has_live_network_policy_gateway(&tx, id)?;
            }
            if queued_live_gateway {
                NetworkPolicyOverrideUpdate::Repair
            } else {
                NetworkPolicyOverrideUpdate::Skip
            }
        }
        NetworkPolicyOverrideUpdatePlan::Skip => NetworkPolicyOverrideUpdate::Skip,
        NetworkPolicyOverrideUpdatePlan::Conflict => NetworkPolicyOverrideUpdate::Conflict,
    };
    tx.commit()?;
    Ok(NetworkPolicyOverrideUpdateOutcome {
        decision,
        queued_live_gateway,
        queued_dirty_ref,
    })
}

/// Hand a sandbox's local override back to the cluster, refusing what
/// [`ForwardRulesWrite`] refuses as [`update_network_policy_override`] does.
pub fn clear_local_network_policy(
    conn: &Connection,
    id: &str,
    enqueue_live_gateway: bool,
    mark_dirty: bool,
    forward_rules: ForwardRulesWrite,
) -> Result<NetworkPolicyOverrideUpdateOutcome> {
    let tx = immediate_transaction(conn)?;
    let (existing_json, existing_authority) = tx.query_row(
        "SELECT network_policy_override_json, network_policy_authority FROM sandboxes WHERE id = ?1",
        params![id],
        |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                parse_policy_authority(row.get::<_, String>(1)?.as_str(), 1)?,
            ))
        },
    )?;
    let mut queued_live_gateway = false;
    let mut queued_dirty_ref = false;
    let decision = if existing_authority == PolicyAuthority::Cluster {
        if enqueue_live_gateway {
            queued_live_gateway = has_live_network_policy_gateway(&tx, id)?;
        }
        if queued_live_gateway {
            NetworkPolicyOverrideUpdate::Repair
        } else {
            NetworkPolicyOverrideUpdate::Skip
        }
    } else {
        if forward_rules.refuses(existing_json.as_deref(), None) {
            return Ok(REFUSED_UNGUARDED);
        }
        tx.execute(
            "UPDATE sandboxes
             SET network_policy_override_json = NULL,
                 network_policy_generation = 0,
                 network_policy_authority = ?1,
                 updated_at = ?2
             WHERE id = ?3",
            params![PolicyAuthority::Cluster.as_str(), now()?, id],
        )?;
        if enqueue_live_gateway {
            queued_live_gateway = has_live_network_policy_gateway(&tx, id)?;
        }
        if mark_dirty {
            queued_dirty_ref = enqueue_node_dirty_network_policy_sandbox_tx(&tx, id)?;
        }
        NetworkPolicyOverrideUpdate::Apply
    };
    tx.commit()?;
    Ok(NetworkPolicyOverrideUpdateOutcome {
        decision,
        queued_live_gateway,
        queued_dirty_ref,
    })
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum NetworkPolicyOverrideUpdate {
    Skip,
    Apply,
    Repair,
    Conflict,
    /// A request without an expected policy reference would have changed an
    /// override with forward rules, or stored one; nothing was written.
    RefusedUnguarded,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct NetworkPolicyOverrideUpdateOutcome {
    pub decision: NetworkPolicyOverrideUpdate,
    /// The caller was asked to reach a live gateway and the sandbox has one,
    /// so the caller queues its reconcile.
    pub queued_live_gateway: bool,
    pub queued_dirty_ref: bool,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) struct NetworkPolicyOverrideExisting<'a> {
    pub(super) json: Option<&'a str>,
    pub(super) generation: i64,
    pub(super) authority: PolicyAuthority,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) struct NetworkPolicyOverrideRequested<'a> {
    pub(super) json: Option<&'a str>,
    pub(super) generation: i64,
    pub(super) authority: PolicyAuthority,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum NetworkPolicyOverrideUpdatePlan {
    Skip,
    RepairIfLiveGateway,
    Conflict,
    Apply {
        generation: i64,
        authority: PolicyAuthority,
    },
}

pub(super) fn decide_network_policy_override_update(
    existing: NetworkPolicyOverrideExisting<'_>,
    requested: NetworkPolicyOverrideRequested<'_>,
) -> NetworkPolicyOverrideUpdatePlan {
    if requested.authority == PolicyAuthority::Cluster
        && existing.authority == PolicyAuthority::Local
    {
        return NetworkPolicyOverrideUpdatePlan::Skip;
    }

    if requested.authority == PolicyAuthority::Local {
        if existing.authority == PolicyAuthority::Local && existing.json == requested.json {
            return NetworkPolicyOverrideUpdatePlan::RepairIfLiveGateway;
        }
        return NetworkPolicyOverrideUpdatePlan::Apply {
            generation: 0,
            authority: PolicyAuthority::Local,
        };
    }

    if requested.generation < existing.generation {
        return NetworkPolicyOverrideUpdatePlan::Skip;
    }
    if requested.generation == existing.generation {
        if existing.authority == requested.authority && existing.json == requested.json {
            NetworkPolicyOverrideUpdatePlan::RepairIfLiveGateway
        } else {
            NetworkPolicyOverrideUpdatePlan::Conflict
        }
    } else {
        NetworkPolicyOverrideUpdatePlan::Apply {
            generation: requested.generation,
            authority: requested.authority,
        }
    }
}

db_private_outside_tests! {
    /// Whether `sandbox_id` is a non-pool sandbox with a registered network
    /// gateway, so a policy change has a live gateway to reconcile.
    fn has_live_network_policy_gateway(conn: &Connection, sandbox_id: &str) -> Result<bool> {
        conn.query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM sandboxes
                 WHERE id = ?1
                   AND netgtw_pid IS NOT NULL
                   AND pool_template IS NULL
             )",
            params![sandbox_id],
            |row| row.get(0),
        )
    }
}

fn enqueue_node_dirty_network_policy_sandbox_tx(
    tx: &Transaction<'_>,
    sandbox_id: &str,
) -> Result<bool> {
    enqueue_node_dirty_ref_tx(
        tx,
        RECONCILE_FACET_NETWORK_POLICY,
        "network_policy_sandbox",
        sandbox_id,
    )
}

pub fn enqueue_node_dirty_sandbox_inventory(conn: &Connection, sandbox_id: &str) -> Result<bool> {
    let tx = immediate_transaction(conn)?;
    let queued = enqueue_node_dirty_sandbox_inventory_tx(&tx, sandbox_id)?;
    tx.commit()?;
    Ok(queued)
}

fn enqueue_node_dirty_sandbox_inventory_tx(tx: &Transaction<'_>, sandbox_id: &str) -> Result<bool> {
    enqueue_node_dirty_ref_tx(
        tx,
        RECONCILE_FACET_SANDBOX_INVENTORY,
        "sandbox_inventory",
        sandbox_id,
    )
}

fn enqueue_node_dirty_ref_tx(
    tx: &Transaction<'_>,
    facet: i32,
    element_kind: &str,
    element_value: &str,
) -> Result<bool> {
    let ts = now()?;
    let changed = tx.execute(
        "INSERT INTO node_dirty_refs
             (facet, element_kind, element_value, requested_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?4)
         ON CONFLICT(facet, element_kind, element_value) DO UPDATE SET
             requested_at = excluded.requested_at,
             updated_at = excluded.updated_at",
        params![facet, element_kind, element_value, ts],
    )?;
    Ok(changed != 0)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeDirtyRefRow {
    pub facet: i32,
    pub element_kind: String,
    pub element_value: String,
    /// Opaque send witness; timestamps cannot distinguish same-second writes.
    pub revision: i64,
}

db_private_outside_tests! {
    fn list_node_dirty_refs(conn: &Connection, limit: usize) -> Result<Vec<NodeDirtyRefRow>> {
        let mut stmt = conn.prepare(
            "SELECT facet, element_kind, element_value, revision
         FROM node_dirty_refs
         ORDER BY requested_at ASC
         LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit.min(i64::MAX as usize) as i64], |row| {
            Ok(NodeDirtyRefRow {
                facet: row.get(0)?,
                element_kind: row.get(1)?,
                element_value: row.get(2)?,
                revision: row.get(3)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}

/// Acknowledge only the obligations read before sending. A newer enqueue, even
/// for a previously deleted key, remains pending for the worker's next retry.
pub fn delete_node_dirty_refs(conn: &Connection, refs: &[NodeDirtyRefRow]) -> Result<usize> {
    let tx = immediate_transaction(conn)?;
    let mut deleted = 0;
    for reference in refs {
        deleted += tx.execute(
            "DELETE FROM node_dirty_refs
             WHERE facet = ?1
               AND element_kind = ?2
               AND element_value = ?3
               AND revision = ?4",
            params![
                reference.facet,
                reference.element_kind,
                reference.element_value,
                reference.revision
            ],
        )?;
    }
    tx.commit()?;
    Ok(deleted)
}

/// Record a policy the net-gateway confirmed. `netgtw_pid` is the gateway
/// registered when the caller asked it to confirm. A different gateway
/// registered since then hasn't applied the policy, so nothing is recorded.
/// `applied_network_policy_ref` is the reference the gateway installed and
/// checked, or empty, and is recorded with the generation and source it
/// belongs to. A confirmation of an override is recorded only for the override
/// the sandbox has now: its generation and owner. One of the template default
/// is recorded unless the sandbox has an override or the confirmation is of an
/// older generation from the owner already recorded; cluster and local
/// defaults number their generations separately. An orphaned sandbox without
/// an override has a generation-0, locally owned deny-all that isn't
/// inherited, and that confirmation counts as an override's; a locally
/// owned override never has generation 0.
pub fn mark_network_policy_applied(
    conn: &Connection,
    id: &str,
    applied_network_policy_source: NetworkPolicyAppliedSource,
    applied_network_policy_generation: u64,
    applied_network_policy_authority: PolicyAuthority,
    netgtw_pid: Option<u32>,
    applied_network_policy_ref: &str,
) -> Result<bool> {
    let changed = conn.execute(
        "UPDATE sandboxes
         SET applied_network_policy_generation = ?1,
             applied_network_policy_source = ?2,
             applied_network_policy_authority = ?7,
             applied_network_policy_ref = ?6,
             applied_network_policy_ref_netgtw_pid = ?5,
             applied_network_policy_ref_generation = ?1,
             applied_network_policy_ref_source = ?2,
             updated_at = ?3
         WHERE id = ?4
           AND netgtw_pid IS ?5
           AND CASE ?2
               WHEN 'override' THEN CASE
                   WHEN network_policy_override_json IS NULL THEN ?1 = 0 AND ?7 = ?8
                   ELSE network_policy_generation = ?1 AND network_policy_authority = ?7
               END
               ELSE network_policy_override_json IS NULL
                   AND (
                       ?1 >= applied_network_policy_generation
                       OR applied_network_policy_source != ?2
                       OR applied_network_policy_authority != ?7
                   )
           END
           AND (
               ?1 != applied_network_policy_generation
               OR applied_network_policy_source != ?2
               OR applied_network_policy_authority != ?7
               OR applied_network_policy_ref != ?6
               OR applied_network_policy_ref_netgtw_pid IS NOT ?5
               OR applied_network_policy_ref_generation IS NOT ?1
               OR applied_network_policy_ref_source IS NOT ?2
           )",
        params![
            u64_to_sql_i64(applied_network_policy_generation),
            applied_network_policy_source.as_str(),
            now()?,
            id,
            netgtw_pid,
            applied_network_policy_ref,
            applied_network_policy_authority.as_str(),
            PolicyAuthority::Local.as_str()
        ],
    )?;
    Ok(changed != 0)
}
