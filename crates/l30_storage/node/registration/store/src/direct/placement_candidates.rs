//! The Direct substrate's placement reads: the live, registered Direct
//! workers (`nodes` joined to a live `node_direct` row) a create or a pooled
//! claim may be placed on, each with what the environment gate would refuse
//! it for, and how many workers a start could place on.
//!
//! Each candidate statement also joins `node_status_snapshots`
//! (`pplx-space-node-status-store`'s) and the template inventory and runtime
//! tables other stores own. Each interpolates
//! `pplx_space_node_status_store::environment_refusal`, the single definition
//! of why a snapshot doesn't show a node can run an environment, and static
//! SQL fragments parameterized only by placeholder positions; each statement
//! is built once and binds every caller value. They compare against `NOW()`,
//! the database clock, so the caller keeps the executor.
//!
//! The caller keeps the environment gate's decision: what to do with the
//! refusal each row returns, which statement to fall back to and the
//! environment each one binds.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_status_store::environment_refusal;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use sqlx::FromRow;

/// A worker a create may be placed on, with what the environment gate would
/// refuse it for (an `EnvironmentRefusal` wire value); NULL when there's
/// nothing to refuse.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct GatedCandidateRow {
    pub id: NodeId,
    pub node_api_endpoint: String,
    pub environment_refusal: Option<String>,
}

/// A worker whose warm pool a pooled claim may draw on, with the build its
/// inventory row reports and, as [`GatedCandidateRow::environment_refusal`],
/// what the environment gate would refuse it for.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct PooledCandidateRow {
    pub id: NodeId,
    pub node_api_endpoint: String,
    pub content_hash: String,
    pub vcpu: Option<i32>,
    pub memory_mib: Option<i32>,
    pub environment_refusal: Option<String>,
}

/// Compiled environment entries bound as parallel `unnest` arrays so Direct
/// candidate queries distinguish an environment's stock kernel from a pinned
/// custom guest kernel and admit custom-kernel work only when the node's
/// policy allows the environment and another usable environment certifies the
/// same managed runtime release digest.
#[derive(Debug, Clone, Copy, Default)]
pub struct EnvironmentCatalogBinds<'a> {
    pub environment_refs: &'a [String],
    pub runtime_digests: &'a [String],
    pub stock_kernel_digests: &'a [Option<String>],
    pub allows_pinned_kernels: &'a [bool],
}

/// What [`cached_ready_worker_create_candidates`] and
/// [`last_known_worker_create_candidates`] bind.
#[derive(Debug, Clone, Copy)]
pub struct CreateCandidateBinds<'a> {
    /// `$1`: the template.
    pub template: &'a str,
    /// `$2`: the build's content hash, or `None` for any build.
    pub content_hash: Option<&'a str>,
    /// `$3`: the runtime.
    pub runtime: &'a str,
    /// `$4`: whether the create needs a base snapshot.
    pub require_base_snapshot: bool,
    /// `$5`: the substrate whose nodes are read.
    pub managed_by: SubstrateKind,
    /// `$6`: whether the environment gate refuses.
    pub refuse: bool,
    /// `$7`: the release's environment, for an inventory row that names none.
    pub release_environment: Option<&'a str>,
    /// `$8`: the release's guest kernel digest, when the row records no
    /// `sha256:` kernel digest in `node_template_components`.
    pub release_kernel_digest: Option<&'a str>,
    /// `$9..=$12`: compiled environment metadata.
    pub catalog: EnvironmentCatalogBinds<'a>,
}

/// The cached-ready create candidates: workers whose fresh, `ready`
/// snapshot and inventory show they hold the build and can run it, in
/// random order.
pub async fn cached_ready_worker_create_candidates(
    executor: impl Executor<'_>,
    binds: CreateCandidateBinds<'_>,
) -> Result<Vec<GatedCandidateRow>, DbError> {
    static CACHED_READY_WORKER_CREATE_CANDIDATES: LazyLock<String> = LazyLock::new(|| {
        format!(
            "SELECT n.id, nd.node_api_endpoint, environment_gate.refusal AS environment_refusal
             FROM nodes n
             JOIN node_direct nd ON nd.node_id = n.id
             JOIN node_status_snapshots nss ON nss.node_id = n.id
             JOIN node_template_inventory nti ON nti.node_id = n.id
             CROSS JOIN LATERAL (
                 SELECT COALESCE(nti.execution_metadata->>'environment', $7::TEXT) AS environment
             ) bound_env
             LEFT JOIN runtime_environments re ON re.environment_ref = bound_env.environment
             LEFT JOIN runtime_environment_states res ON res.environment_ref = bound_env.environment
             LEFT JOIN LATERAL (
                 SELECT entry.runtime_digest, entry.stock_kernel_digest, entry.allows_pinned_kernel
                 FROM unnest($9::text[], $10::text[], $11::text[], $12::bool[])
                      AS entry(environment_ref, runtime_digest, stock_kernel_digest, allows_pinned_kernel)
                 WHERE entry.environment_ref = bound_env.environment
                 LIMIT 1
             ) catalog_env ON TRUE
             LEFT JOIN LATERAL (
                 {pinned_kernel}
             ) pinned_kernel ON COALESCE(catalog_env.allows_pinned_kernel, FALSE)
             CROSS JOIN LATERAL (
                 {environment_gate}
             ) environment_gate
             WHERE n.managed_by = $5
               AND n.role = 'worker'
               AND nd.deleted_at IS NULL
               AND COALESCE(n.state, 'registered') = 'registered'
               AND nss.reachable IS TRUE
               AND nss.stale_after > NOW()
               AND nss.scheduling_status = 'ready'
               AND (($6::BOOLEAN IS TRUE AND bound_env.environment IS NOT NULL)
                    OR $3 = 'fc' OR (
                    nss.reachable IS TRUE
                    AND nss.scheduling_status = 'ready'
                    AND nss.stale_after > NOW()
                    AND nss.execution_inventory_status = 'complete'
                    AND nss.execution_inventory_received_at + (nss.stale_after - nss.observed_at) > NOW()
                    AND EXISTS (
                        SELECT 1 FROM node_runtime_guests guest
                        WHERE guest.node_id = n.id
                          AND guest.runtime = $3
                          AND guest.guest_os = nti.guest_os
                          AND guest.guest_arch = nti.arch
                    )
               ))
               AND nti.template_name = $1
               AND ($2::TEXT IS NULL OR nti.content_hash = $2)
               AND (($3 = 'fc' AND nti.runtime IS NULL) OR nti.runtime = $3)
               AND (
                    ($6::BOOLEAN IS TRUE AND bound_env.environment IS NOT NULL)
                    OR ($3 = 'fc' AND NOT EXISTS (
                        SELECT 1 FROM node_runtime_installations inventory WHERE inventory.node_id = n.id
                    ))
                    OR EXISTS (
                        SELECT 1 FROM node_runtime_installations runtime
                        WHERE runtime.node_id = n.id AND runtime.runtime = $3
                    )
               )
               AND (
                    $4::BOOLEAN IS FALSE
                    -- The environment gate's match replaces the format
                    -- comparison for bound work on a node with evidence.
                    OR ($6::BOOLEAN IS TRUE AND bound_env.environment IS NOT NULL)
                    OR ($3 = 'fc' AND (
                        nti.state_format_name IS NULL
                        OR NOT EXISTS (
                            SELECT 1 FROM node_runtime_installations inventory WHERE inventory.node_id = n.id
                        )
                    ))
                    OR EXISTS (
                        SELECT 1 FROM node_runtime_state_formats state_format
                        WHERE state_format.node_id = n.id
                          AND state_format.runtime = $3
                          AND state_format.state_format_name = nti.state_format_name
                          AND split_part(state_format.state_format_version, '.', 1) = split_part(nti.state_format_version, '.', 1)
                          AND state_format.can_load IS TRUE
                    )
               )
               AND NOT EXISTS (
                    SELECT 1
                    FROM node_template_components requested
                    WHERE requested.node_id = nti.node_id
                      -- On, environment_gate handles bound stock kernels via
                      -- usable_environment_refs and pinned custom guest kernels
                      -- via node_artifact_components, so gate refusals surface
                      -- through environment_refusal rather than hiding holders.
                      AND {bound_kernel_exempt}
                      AND requested.template_name = nti.template_name
                      AND requested.content_hash = nti.content_hash
                      AND NOT EXISTS (
                          SELECT 1
                          FROM node_artifact_components installed
                          WHERE installed.node_id = n.id
                            AND installed.kind = requested.kind
                            AND installed.role_key = requested.role_key
                            AND (
                                (requested.digest IS NOT NULL AND installed.digest = requested.digest)
                                OR (
                                    requested.digest IS NULL
                                    AND (requested.version IS NULL OR installed.version = requested.version)
                                    AND (requested.format IS NULL OR installed.format = requested.format)
                                )
                            )
                      )
               )
               AND ($4::BOOLEAN IS FALSE OR nti.has_base_snapshot IS TRUE)
             ORDER BY random()",
            pinned_kernel = nti_pinned_kernel_sql("$2", "$7", "$8"),
            environment_gate = environment_gate_sql(
                &environment_refusal("nss", "bound_env.environment"),
                "$9",
                "$10",
            ),
            bound_kernel_exempt = bound_kernel_exempt_sql("$6"),
        )
    });
    Ok(
        sqlx::query_as::<_, GatedCandidateRow>(sqlx::AssertSqlSafe(sql!(
            CACHED_READY_WORKER_CREATE_CANDIDATES.as_str()
        )))
        .bind(binds.template)
        .bind(binds.content_hash)
        .bind(binds.runtime)
        .bind(binds.require_base_snapshot)
        .bind(binds.managed_by)
        .bind(binds.refuse)
        .bind(binds.release_environment)
        .bind(binds.release_kernel_digest)
        .bind(binds.catalog.environment_refs)
        .bind(binds.catalog.runtime_digests)
        .bind(binds.catalog.stock_kernel_digests)
        .bind(binds.catalog.allows_pinned_kernels)
        .fetch_all(executor.into_sqlx())
        .await?,
    )
}

/// The last-known create candidates, one row per worker, in node id order:
/// as [`cached_ready_worker_create_candidates`], but a worker's snapshot may
/// be missing, stale or in any status other than `full`, `draining` or
/// `unavailable`; an unreachable one is excluded. A build for a runtime other
/// than `fc` still needs a reachable, fresh, `ready` snapshot whose complete,
/// current execution inventory lists a matching runtime guest, unless the
/// environment gate refuses and the work is bound to an environment (the
/// row's binding, else the release's). Each worker's row is its most recently
/// observed matching inventory row.
pub async fn last_known_worker_create_candidates(
    executor: impl Executor<'_>,
    binds: CreateCandidateBinds<'_>,
) -> Result<Vec<GatedCandidateRow>, DbError> {
    static LAST_KNOWN_WORKER_CREATE_CANDIDATES: LazyLock<String> = LazyLock::new(|| {
        format!(
            "SELECT DISTINCT ON (n.id) n.id, nd.node_api_endpoint,
                    environment_gate.refusal AS environment_refusal
             FROM nodes n
             JOIN node_direct nd ON nd.node_id = n.id
             JOIN node_template_inventory nti ON nti.node_id = n.id
             LEFT JOIN node_status_snapshots nss ON nss.node_id = n.id
             CROSS JOIN LATERAL (
                 SELECT COALESCE(nti.execution_metadata->>'environment', $7::TEXT) AS environment
             ) bound_env
             LEFT JOIN runtime_environments re ON re.environment_ref = bound_env.environment
             LEFT JOIN runtime_environment_states res ON res.environment_ref = bound_env.environment
             LEFT JOIN LATERAL (
                 SELECT entry.runtime_digest, entry.stock_kernel_digest, entry.allows_pinned_kernel
                 FROM unnest($9::text[], $10::text[], $11::text[], $12::bool[])
                      AS entry(environment_ref, runtime_digest, stock_kernel_digest, allows_pinned_kernel)
                 WHERE entry.environment_ref = bound_env.environment
                 LIMIT 1
             ) catalog_env ON TRUE
             LEFT JOIN LATERAL (
                 {pinned_kernel}
             ) pinned_kernel ON COALESCE(catalog_env.allows_pinned_kernel, FALSE)
             CROSS JOIN LATERAL (
                 {environment_gate}
             ) environment_gate
             WHERE n.managed_by = $5
               AND n.role = 'worker'
               AND nd.deleted_at IS NULL
               AND COALESCE(n.state, 'registered') = 'registered'
               AND COALESCE(nss.reachable, TRUE) IS TRUE
               AND COALESCE(nss.scheduling_status, 'ready') NOT IN ('full', 'draining', 'unavailable')
               AND (($6::BOOLEAN IS TRUE AND bound_env.environment IS NOT NULL)
                    OR $3 = 'fc' OR (
                    nss.reachable IS TRUE
                    AND nss.scheduling_status = 'ready'
                    AND nss.stale_after > NOW()
                    AND nss.execution_inventory_status = 'complete'
                    AND nss.execution_inventory_received_at + (nss.stale_after - nss.observed_at) > NOW()
                    AND EXISTS (
                        SELECT 1 FROM node_runtime_guests guest
                        WHERE guest.node_id = n.id
                          AND guest.runtime = $3
                          AND guest.guest_os = nti.guest_os
                          AND guest.guest_arch = nti.arch
                    )
               ))
               AND nti.template_name = $1
               AND ($2::TEXT IS NULL OR nti.content_hash = $2)
               AND (($3 = 'fc' AND nti.runtime IS NULL) OR nti.runtime = $3)
               AND (
                    ($6::BOOLEAN IS TRUE AND bound_env.environment IS NOT NULL)
                    OR ($3 = 'fc' AND NOT EXISTS (
                        SELECT 1 FROM node_runtime_installations inventory WHERE inventory.node_id = n.id
                    ))
                    OR EXISTS (
                        SELECT 1 FROM node_runtime_installations runtime
                        WHERE runtime.node_id = n.id AND runtime.runtime = $3
                    )
               )
               AND (
                    $4::BOOLEAN IS FALSE
                    -- The environment gate's match replaces the format
                    -- comparison for bound work on a node with evidence.
                    OR ($6::BOOLEAN IS TRUE AND bound_env.environment IS NOT NULL)
                    OR ($3 = 'fc' AND (
                        nti.state_format_name IS NULL
                        OR NOT EXISTS (
                            SELECT 1 FROM node_runtime_installations inventory WHERE inventory.node_id = n.id
                        )
                    ))
                    OR EXISTS (
                        SELECT 1 FROM node_runtime_state_formats state_format
                        WHERE state_format.node_id = n.id
                          AND state_format.runtime = $3
                          AND state_format.state_format_name = nti.state_format_name
                          AND split_part(state_format.state_format_version, '.', 1) = split_part(nti.state_format_version, '.', 1)
                          AND state_format.can_load IS TRUE
                    )
               )
               AND NOT EXISTS (
                    SELECT 1
                    FROM node_template_components requested
                    WHERE requested.node_id = nti.node_id
                      -- On, environment_gate handles bound stock kernels via
                      -- usable_environment_refs and pinned custom guest kernels
                      -- via node_artifact_components, so gate refusals surface
                      -- through environment_refusal rather than hiding holders.
                      AND {bound_kernel_exempt}
                      AND requested.template_name = nti.template_name
                      AND requested.content_hash = nti.content_hash
                      AND NOT EXISTS (
                          SELECT 1
                          FROM node_artifact_components installed
                          WHERE installed.node_id = n.id
                            AND installed.kind = requested.kind
                            AND installed.role_key = requested.role_key
                            AND (
                                (requested.digest IS NOT NULL AND installed.digest = requested.digest)
                                OR (
                                    requested.digest IS NULL
                                    AND (requested.version IS NULL OR installed.version = requested.version)
                                    AND (requested.format IS NULL OR installed.format = requested.format)
                                )
                            )
                      )
               )
               AND ($4::BOOLEAN IS FALSE OR nti.has_base_snapshot IS TRUE)
             ORDER BY n.id, nti.observed_at DESC, nss.observed_at DESC NULLS LAST",
            pinned_kernel = nti_pinned_kernel_sql("$2", "$7", "$8"),
            environment_gate = environment_gate_sql(
                &environment_refusal("nss", "bound_env.environment"),
                "$9",
                "$10",
            ),
            bound_kernel_exempt = bound_kernel_exempt_sql("$6"),
        )
    });
    Ok(
        sqlx::query_as::<_, GatedCandidateRow>(sqlx::AssertSqlSafe(sql!(
            LAST_KNOWN_WORKER_CREATE_CANDIDATES.as_str()
        )))
        .bind(binds.template)
        .bind(binds.content_hash)
        .bind(binds.runtime)
        .bind(binds.require_base_snapshot)
        .bind(binds.managed_by)
        .bind(binds.refuse)
        .bind(binds.release_environment)
        .bind(binds.release_kernel_digest)
        .bind(binds.catalog.environment_refs)
        .bind(binds.catalog.runtime_digests)
        .bind(binds.catalog.stock_kernel_digests)
        .bind(binds.catalog.allows_pinned_kernels)
        .fetch_all(executor.into_sqlx())
        .await?,
    )
}

/// What [`pull_on_create_worker_candidates`] binds.
#[derive(Debug, Clone, Copy)]
pub struct PullOnCreateBinds<'a> {
    /// `$1`: the runtime.
    pub runtime: &'a str,
    /// `$2`: the substrate whose nodes are read.
    pub managed_by: SubstrateKind,
    /// `$3`: the build's environment, for a candidate that doesn't hold it.
    pub build_environment: Option<&'a str>,
    /// `$4`: whether the environment gate refuses.
    pub refuse: bool,
    /// `$5`: the template.
    pub template: &'a str,
    /// `$6`: the build's content hash.
    pub content_hash: Option<&'a str>,
    /// `$7`: the release's environment, for a held row that names none.
    pub release_environment: Option<&'a str>,
    /// `$8`: the release's guest kernel digest, for a non-holder pull candidate
    /// or a held row that records no `sha256:` kernel digest in
    /// `node_template_components`.
    pub release_kernel_digest: Option<&'a str>,
    /// `$9..=$12`: compiled environment metadata.
    pub catalog: EnvironmentCatalogBinds<'a>,
}

/// The workers with a fresh, `ready` snapshot that can pull the build and
/// create from it, holders included, in random order. With the gate
/// refusing, only those it doesn't refuse.
pub async fn pull_on_create_worker_candidates(
    executor: impl Executor<'_>,
    binds: PullOnCreateBinds<'_>,
) -> Result<Vec<GatedCandidateRow>, DbError> {
    static PULL_ON_CREATE_WORKER_CANDIDATES: LazyLock<String> = LazyLock::new(|| {
        format!(
            "SELECT n.id, nd.node_api_endpoint, environment_gate.refusal AS environment_refusal
             FROM nodes n
             JOIN node_direct nd ON nd.node_id = n.id
             JOIN node_status_snapshots nss ON nss.node_id = n.id
             -- A candidate that already holds the digest runs the build it
             -- holds, so it's gated as a cached one is: by its own row's
             -- binding, else the release's. A row that names a binding wins
             -- over one that doesn't, then the exact spelling of the digest.
             LEFT JOIN LATERAL (
                 SELECT COALESCE(held.execution_metadata->>'environment', $7::TEXT) AS environment,
                        held.content_hash AS content_hash,
                        held.execution_metadata->>'environment' AS row_environment,
                        held.execution_metadata->'components' AS execution_components,
                        TRUE AS holds
                 FROM node_template_inventory held
                 WHERE held.node_id = n.id
                   AND held.template_name = $5
                   AND held.content_hash IN ($6, replace($6, 'sha256:', ''), 'sha256:' || replace($6, 'sha256:', ''))
                 ORDER BY held.execution_metadata->>'environment' IS NULL,
                          held.content_hash = $6 DESC
                 LIMIT 1
             ) held ON TRUE
             CROSS JOIN LATERAL (
                 SELECT CASE WHEN held.holds THEN held.environment ELSE $3::TEXT END AS environment
             ) bound_env
             LEFT JOIN runtime_environments re ON re.environment_ref = bound_env.environment
             LEFT JOIN runtime_environment_states res ON res.environment_ref = bound_env.environment
             LEFT JOIN LATERAL (
                 SELECT entry.runtime_digest, entry.stock_kernel_digest, entry.allows_pinned_kernel
                 FROM unnest($9::text[], $10::text[], $11::text[], $12::bool[])
                      AS entry(environment_ref, runtime_digest, stock_kernel_digest, allows_pinned_kernel)
                 WHERE entry.environment_ref = bound_env.environment
                 LIMIT 1
             ) catalog_env ON TRUE
             LEFT JOIN LATERAL (
                 SELECT candidate_kernel.digest, candidate_kernel.role_key
                 FROM (
                     SELECT CASE
                                WHEN catalog_env.stock_kernel_digest IS NULL
                                     OR lower(btrim(requested.digest)) <> catalog_env.stock_kernel_digest
                                THEN lower(btrim(requested.digest))
                            END AS digest,
                            requested.role_key AS role_key,
                            0 AS precedence
                     FROM node_template_components requested
                     WHERE held.holds IS TRUE
                       AND requested.node_id = n.id
                       AND requested.template_name = $5
                       AND requested.content_hash = held.content_hash
                       AND requested.kind = 'kernel'
                       AND NULLIF(btrim(requested.digest), '') IS NOT NULL
                     UNION ALL
                     SELECT CASE
                                WHEN catalog_env.stock_kernel_digest IS NULL
                                     OR meta_kernel.digest <> catalog_env.stock_kernel_digest
                                THEN meta_kernel.digest
                            END AS digest,
                            meta_kernel.role_key AS role_key,
                            1 AS precedence
                     FROM LATERAL (
                         SELECT NULLIF(btrim(lower(comp->>'digest')), '') AS digest,
                                COALESCE(comp->>'role', '') AS role_key
                         FROM jsonb_array_elements(
                             CASE
                                 WHEN jsonb_typeof(held.execution_components) = 'array'
                                 THEN held.execution_components
                                 ELSE '[]'::jsonb
                             END
                         ) AS comp
                         WHERE comp->>'kind' = 'kernel'
                         LIMIT 1
                     ) meta_kernel
                     WHERE held.holds IS TRUE
                       AND meta_kernel.digest IS NOT NULL
                     UNION ALL
                     SELECT CASE
                                WHEN $8::TEXT IS NOT NULL
                                     AND (catalog_env.stock_kernel_digest IS NULL OR $8::TEXT <> catalog_env.stock_kernel_digest)
                                THEN $8::TEXT
                            END AS digest,
                            NULL::TEXT AS role_key,
                            2 AS precedence
                     WHERE held.holds IS TRUE
                       AND (($7::TEXT IS NULL AND $6::TEXT IS NOT NULL)
                            OR held.row_environment IS NULL
                            OR held.row_environment = $7::TEXT)
                     UNION ALL
                     SELECT COALESCE(
                                CASE
                                    WHEN $8::TEXT IS NOT NULL
                                         AND (catalog_env.stock_kernel_digest IS NULL OR $8::TEXT <> catalog_env.stock_kernel_digest)
                                    THEN $8::TEXT
                                END,
                                CASE
                                    WHEN $7::TEXT IS NULL
                                         AND $8::TEXT IS NULL
                                         AND $3::TEXT IS NOT NULL
                                         AND $6::TEXT IS NOT NULL
                                    THEN (
                                        SELECT CASE
                                            WHEN COUNT(*) = 0 THEN 'unverified-holder-kernel'
                                            WHEN COUNT(holder_kernel.digest) = 0 THEN NULL
                                            WHEN COUNT(holder_kernel.digest) = COUNT(*)
                                                 AND COUNT(DISTINCT holder_kernel.digest) = 1
                                            THEN CASE
                                                WHEN catalog_env.stock_kernel_digest IS NULL
                                                     OR MIN(holder_kernel.digest) <> catalog_env.stock_kernel_digest
                                                THEN MIN(holder_kernel.digest)
                                            END
                                            ELSE 'unverified-holder-kernel'
                                        END
                                        FROM node_template_inventory holder
                                        LEFT JOIN node_template_components hk
                                               ON hk.node_id = holder.node_id
                                              AND hk.template_name = holder.template_name
                                              AND hk.content_hash = holder.content_hash
                                              AND hk.kind = 'kernel'
                                        LEFT JOIN LATERAL (
                                            SELECT NULLIF(btrim(lower(comp->>'digest')), '') AS digest
                                            FROM jsonb_array_elements(
                                                CASE
                                                    WHEN jsonb_typeof(holder.execution_metadata->'components') = 'array'
                                                    THEN holder.execution_metadata->'components'
                                                    ELSE '[]'::jsonb
                                                END
                                            ) AS comp
                                            WHERE comp->>'kind' = 'kernel'
                                            LIMIT 1
                                        ) holder_meta ON TRUE
                                        CROSS JOIN LATERAL (
                                            SELECT COALESCE(NULLIF(btrim(lower(hk.digest)), ''), holder_meta.digest) AS digest
                                        ) holder_kernel
                                        WHERE holder.template_name = $5
                                          AND holder.content_hash IN ($6, replace($6, 'sha256:', ''), 'sha256:' || replace($6, 'sha256:', ''))
                                          AND holder.execution_metadata->>'environment' = $3::TEXT
                                    )
                                END
                            ) AS digest,
                            NULL::TEXT AS role_key,
                            3 AS precedence
                     WHERE held.holds IS NOT TRUE
                 ) candidate_kernel
                 ORDER BY candidate_kernel.precedence, candidate_kernel.digest IS NULL
                 LIMIT 1
             ) pinned_kernel ON COALESCE(catalog_env.allows_pinned_kernel, FALSE)
             CROSS JOIN LATERAL (
                 {environment_gate}
             ) environment_gate
             WHERE n.managed_by = $2
               AND n.role = 'worker'
               AND nd.deleted_at IS NULL
               AND COALESCE(n.state, 'registered') = 'registered'
               AND nss.reachable IS TRUE
               AND nss.stale_after > NOW()
               AND nss.scheduling_status = 'ready'
               AND (
                    ($4::BOOLEAN IS TRUE AND bound_env.environment IS NOT NULL)
                    OR ($1 = 'fc' AND NOT EXISTS (
                        SELECT 1 FROM node_runtime_installations inventory WHERE inventory.node_id = n.id
                    ))
                    OR EXISTS (
                        SELECT 1 FROM node_runtime_installations runtime
                        WHERE runtime.node_id = n.id AND runtime.runtime = $1
                    )
               )
               AND (($4::BOOLEAN IS TRUE AND bound_env.environment IS NOT NULL)
                    OR $1 = 'fc' OR (
                    nss.reachable IS TRUE
                    AND nss.scheduling_status = 'ready'
                    AND nss.stale_after > NOW()
                    AND nss.execution_inventory_status = 'complete'
                    AND nss.execution_inventory_received_at + (nss.stale_after - nss.observed_at) > NOW()
                    AND EXISTS (
                        SELECT 1 FROM node_runtime_guests guest
                        WHERE guest.node_id = n.id AND guest.runtime = $1
                    )
               ))
               AND ($4::BOOLEAN IS FALSE OR environment_gate.refusal IS NULL)
             ORDER BY random()",
            environment_gate = environment_gate_sql(
                &environment_refusal("nss", "bound_env.environment"),
                "$9",
                "$10",
            ),
        )
    });
    Ok(
        sqlx::query_as::<_, GatedCandidateRow>(sqlx::AssertSqlSafe(sql!(
            PULL_ON_CREATE_WORKER_CANDIDATES.as_str()
        )))
        .bind(binds.runtime)
        .bind(binds.managed_by)
        .bind(binds.build_environment)
        .bind(binds.refuse)
        .bind(binds.template)
        .bind(binds.content_hash)
        .bind(binds.release_environment)
        .bind(binds.release_kernel_digest)
        .bind(binds.catalog.environment_refs)
        .bind(binds.catalog.runtime_digests)
        .bind(binds.catalog.stock_kernel_digests)
        .bind(binds.catalog.allows_pinned_kernels)
        .fetch_all(executor.into_sqlx())
        .await?,
    )
}

/// What [`pooled_worker_candidates`] binds.
#[derive(Debug, Clone, Copy)]
pub struct PooledCandidateBinds<'a> {
    /// `$1`: the template.
    pub template: &'a str,
    /// `$2`: the build's content hash, or `None` for any build.
    pub content_hash: Option<&'a str>,
    /// `$3`: the runtime.
    pub runtime: &'a str,
    /// `$4`: the substrate whose nodes are read.
    pub managed_by: SubstrateKind,
    /// `$5`: whether the environment gate refuses.
    pub refuse: bool,
    /// `$6`: the release's environment, for an inventory row that names none.
    pub release_environment: Option<&'a str>,
    /// `$7`: the release's guest kernel digest, when the row records no
    /// `sha256:` kernel digest in `node_template_components`.
    pub release_kernel_digest: Option<&'a str>,
    /// `$8..=$11`: compiled environment metadata.
    pub catalog: EnvironmentCatalogBinds<'a>,
}

/// The workers with a fresh, `ready` snapshot whose warm pool of the build
/// has a current member, fullest pool first. With the gate refusing, only
/// those it doesn't refuse.
pub async fn pooled_worker_candidates(
    executor: impl Executor<'_>,
    binds: PooledCandidateBinds<'_>,
) -> Result<Vec<PooledCandidateRow>, DbError> {
    static POOLED_WORKER_CANDIDATES: LazyLock<String> = LazyLock::new(|| {
        format!(
            "SELECT n.id, nd.node_api_endpoint, nti.content_hash, nti.vcpu, nti.memory_mib,
                    environment_gate.refusal AS environment_refusal
             FROM nodes n
             JOIN node_direct nd ON nd.node_id = n.id
             JOIN node_status_snapshots nss ON nss.node_id = n.id
             JOIN node_template_inventory nti ON nti.node_id = n.id
             CROSS JOIN LATERAL (
                 SELECT COALESCE(nti.execution_metadata->>'environment', $6::TEXT) AS environment
             ) bound_env
             LEFT JOIN runtime_environments re ON re.environment_ref = bound_env.environment
             LEFT JOIN runtime_environment_states res ON res.environment_ref = bound_env.environment
             LEFT JOIN LATERAL (
                 SELECT entry.runtime_digest, entry.stock_kernel_digest, entry.allows_pinned_kernel
                 FROM unnest($8::text[], $9::text[], $10::text[], $11::bool[])
                      AS entry(environment_ref, runtime_digest, stock_kernel_digest, allows_pinned_kernel)
                 WHERE entry.environment_ref = bound_env.environment
                 LIMIT 1
             ) catalog_env ON TRUE
             LEFT JOIN LATERAL (
                 {pinned_kernel}
             ) pinned_kernel ON COALESCE(catalog_env.allows_pinned_kernel, FALSE)
             CROSS JOIN LATERAL (
                 {environment_gate}
             ) environment_gate
             WHERE n.managed_by = $4
               AND n.role = 'worker'
               AND nd.deleted_at IS NULL
               AND COALESCE(n.state, 'registered') = 'registered'
               AND nss.reachable IS TRUE
               AND nss.stale_after > NOW()
               AND nss.scheduling_status = 'ready'
               AND (($5::BOOLEAN IS TRUE AND bound_env.environment IS NOT NULL)
                    OR $3 = 'fc' OR (
                    nss.reachable IS TRUE
                    AND nss.scheduling_status = 'ready'
                    AND nss.stale_after > NOW()
                    AND nss.execution_inventory_status = 'complete'
                    AND nss.execution_inventory_received_at + (nss.stale_after - nss.observed_at) > NOW()
                    AND EXISTS (
                        SELECT 1 FROM node_runtime_guests guest
                        WHERE guest.node_id = n.id
                          AND guest.runtime = $3
                          AND guest.guest_os = nti.guest_os
                          AND guest.guest_arch = nti.arch
                    )
               ))
               AND nti.template_name = $1
               AND ($2::TEXT IS NULL OR nti.content_hash = $2)
               AND (($3 = 'fc' AND nti.runtime IS NULL) OR nti.runtime = $3)
               AND (
                    ($5::BOOLEAN IS TRUE AND bound_env.environment IS NOT NULL)
                    OR ($3 = 'fc' AND NOT EXISTS (
                        SELECT 1 FROM node_runtime_installations inventory WHERE inventory.node_id = n.id
                    ))
                    OR EXISTS (
                        SELECT 1 FROM node_runtime_installations runtime
                        WHERE runtime.node_id = n.id AND runtime.runtime = $3
                    )
               )
               AND NOT EXISTS (
                    SELECT 1
                    FROM node_template_components requested
                    WHERE requested.node_id = nti.node_id
                      -- On, environment_gate handles bound stock kernels via
                      -- usable_environment_refs and pinned custom guest kernels
                      -- via node_artifact_components.
                      AND {bound_kernel_exempt}
                      AND requested.template_name = nti.template_name
                      AND requested.content_hash = nti.content_hash
                      AND NOT EXISTS (
                          SELECT 1
                          FROM node_artifact_components installed
                          WHERE installed.node_id = n.id
                            AND installed.kind = requested.kind
                            AND installed.role_key = requested.role_key
                            AND (
                                (requested.digest IS NOT NULL AND installed.digest = requested.digest)
                                OR (
                                    requested.digest IS NULL
                                    AND (requested.version IS NULL OR installed.version = requested.version)
                                    AND (requested.format IS NULL OR installed.format = requested.format)
                                )
                            )
                      )
               )
               AND nti.pool_current > 0
               AND ($5::BOOLEAN IS FALSE OR environment_gate.refusal IS NULL)
             ORDER BY nti.pool_current DESC, random()",
            pinned_kernel = nti_pinned_kernel_sql("$2", "$6", "$7"),
            environment_gate = environment_gate_sql(
                &environment_refusal("nss", "bound_env.environment"),
                "$8",
                "$9",
            ),
            bound_kernel_exempt = bound_kernel_exempt_sql("$5"),
        )
    });
    Ok(
        sqlx::query_as::<_, PooledCandidateRow>(sqlx::AssertSqlSafe(sql!(
            POOLED_WORKER_CANDIDATES.as_str()
        )))
        .bind(binds.template)
        .bind(binds.content_hash)
        .bind(binds.runtime)
        .bind(binds.managed_by)
        .bind(binds.refuse)
        .bind(binds.release_environment)
        .bind(binds.release_kernel_digest)
        .bind(binds.catalog.environment_refs)
        .bind(binds.catalog.runtime_digests)
        .bind(binds.catalog.stock_kernel_digests)
        .bind(binds.catalog.allows_pinned_kernels)
        .fetch_all(executor.into_sqlx())
        .await?,
    )
}

/// How many live, registered Direct workers under `managed_by` a start could
/// place on: those with no snapshot, or one that is reachable and not
/// `full`, `draining` or `unavailable`, however stale.
pub async fn count_start_eligible_workers(
    executor: impl Executor<'_>,
    managed_by: SubstrateKind,
) -> Result<i64, DbError> {
    Ok(sqlx::query_scalar::<_, i64>(
        sql!("SELECT COUNT(*)
             FROM nodes n
             JOIN node_direct nd ON nd.node_id = n.id
             LEFT JOIN node_status_snapshots nss ON nss.node_id = n.id
             WHERE n.managed_by = $1
               AND n.role = 'worker'
               AND nd.deleted_at IS NULL
               AND COALESCE(n.state, 'registered') = 'registered'
               AND COALESCE(nss.reachable, TRUE) IS TRUE
               AND COALESCE(nss.scheduling_status, 'ready') NOT IN ('full', 'draining', 'unavailable')"),
    )
    .bind(managed_by)
    .fetch_one(executor.into_sqlx())
    .await?)
}

fn nti_pinned_kernel_sql(
    content_hash_param: &str,
    release_env_param: &str,
    release_kernel_param: &str,
) -> String {
    format!(
        "SELECT candidate_kernel.digest, candidate_kernel.role_key
         FROM (
             SELECT CASE
                        WHEN catalog_env.stock_kernel_digest IS NULL
                             OR lower(btrim(requested.digest)) <> catalog_env.stock_kernel_digest
                        THEN lower(btrim(requested.digest))
                    END AS digest,
                    requested.role_key AS role_key,
                    0 AS precedence
             FROM node_template_components requested
             WHERE requested.node_id = nti.node_id
               AND requested.template_name = nti.template_name
               AND requested.content_hash = nti.content_hash
               AND requested.kind = 'kernel'
               AND NULLIF(btrim(requested.digest), '') IS NOT NULL
             UNION ALL
             SELECT CASE
                        WHEN catalog_env.stock_kernel_digest IS NULL
                             OR meta_kernel.digest <> catalog_env.stock_kernel_digest
                        THEN meta_kernel.digest
                    END AS digest,
                    meta_kernel.role_key AS role_key,
                    1 AS precedence
             FROM LATERAL (
                 SELECT NULLIF(btrim(lower(comp->>'digest')), '') AS digest,
                        COALESCE(comp->>'role', '') AS role_key
                 FROM jsonb_array_elements(
                     CASE
                         WHEN jsonb_typeof(nti.execution_metadata->'components') = 'array'
                         THEN nti.execution_metadata->'components'
                         ELSE '[]'::jsonb
                     END
                 ) AS comp
                 WHERE comp->>'kind' = 'kernel'
                 LIMIT 1
             ) meta_kernel
             WHERE meta_kernel.digest IS NOT NULL
             UNION ALL
             SELECT CASE
                        WHEN {release_kernel_param}::TEXT IS NOT NULL
                             AND (catalog_env.stock_kernel_digest IS NULL OR {release_kernel_param}::TEXT <> catalog_env.stock_kernel_digest)
                        THEN {release_kernel_param}::TEXT
                    END AS digest,
                    NULL::TEXT AS role_key,
                    2 AS precedence
             WHERE ({release_env_param}::TEXT IS NULL AND {content_hash_param}::TEXT IS NOT NULL)
                OR nti.execution_metadata->>'environment' IS NULL
                OR nti.execution_metadata->>'environment' = {release_env_param}::TEXT
         ) candidate_kernel
         ORDER BY candidate_kernel.precedence, candidate_kernel.digest IS NULL
         LIMIT 1"
    )
}

fn environment_gate_sql(refusal: &str, refs_param: &str, runtime_digests_param: &str) -> String {
    format!(
        "SELECT CASE
                    WHEN pinned_kernel.digest IS NULL
                         OR base_gate.refusal IN ('no_evidence', 'incomplete', 'stale')
                    THEN base_gate.refusal
                    WHEN nss.execution_inventory_received_at IS NULL
                         OR nss.execution_inventory_received_at + (nss.stale_after - nss.observed_at) <= NOW()
                    THEN 'stale'
                    WHEN pinned_kernel.digest !~ '^sha256:[0-9a-f]{{64}}$'
                    THEN 'environment_not_usable'
                    WHEN NOT EXISTS (
                        SELECT 1
                        FROM node_artifact_components installed
                        WHERE installed.node_id = n.id
                          AND installed.kind = 'kernel'
                          AND (
                              (COALESCE(pinned_kernel.role_key, '') IN ('', 'boot') AND installed.role_key IN ('', 'boot'))
                              OR installed.role_key = pinned_kernel.role_key
                          )
                          AND lower(btrim(installed.digest)) = pinned_kernel.digest
                    )
                    THEN 'environment_not_usable'
                    WHEN base_gate.refusal IS NULL
                    THEN NULL
                    WHEN bound_env.environment = ANY(COALESCE(nss.known_environment_refs, ARRAY[]::TEXT[]))
                         AND (to_jsonb(res) ->> 'retired_at') IS NULL
                         AND nss.execution_policy IS NOT NULL
                         AND nss.execution_policy_received_at + (nss.stale_after - nss.observed_at) > NOW()
                         AND nss.execution_policy->'schema_version' IN ('1'::jsonb, '2'::jsonb)
                         AND COALESCE(nss.execution_policy->'cluster_policy_unreadable', 'false'::jsonb) = 'false'::jsonb
                         AND jsonb_typeof(nss.execution_policy->'allowed_environment_references') = 'array'
                         AND nss.execution_policy->'allowed_environment_references' @> jsonb_build_array(bound_env.environment)
                         AND EXISTS (
                             SELECT 1
                             FROM unnest({refs_param}::text[], {runtime_digests_param}::text[]) AS sibling_env(environment_ref, runtime_digest)
                             WHERE sibling_env.runtime_digest = catalog_env.runtime_digest
                               AND sibling_env.environment_ref = ANY(COALESCE(nss.usable_environment_refs, ARRAY[]::TEXT[]))
                         )
                    THEN NULL
                    ELSE 'environment_not_usable'
                END AS refusal
         FROM (SELECT {refusal} AS refusal) base_gate"
    )
}

fn bound_kernel_exempt_sql(refuse_param: &str) -> String {
    format!(
        "(
             {refuse_param}::BOOLEAN IS TRUE
             AND bound_env.environment IS NOT NULL
             AND requested.kind = 'kernel'
             AND (
                 (
                     catalog_env.allows_pinned_kernel IS NULL
                     AND (
                         re.kernel_version IS NULL
                         OR requested.version = re.kernel_version
                     )
                 )
                 OR (
                     NULLIF(btrim(requested.digest), '') IS NULL
                     AND (
                         (
                             pinned_kernel.digest IS NULL
                             AND (re.kernel_version IS NULL OR requested.version = re.kernel_version)
                         )
                         OR (
                             pinned_kernel.digest IS NOT NULL
                             AND requested.role_key IN ('', 'boot')
                         )
                     )
                 )
                 OR lower(btrim(requested.digest)) = catalog_env.stock_kernel_digest
                 OR lower(btrim(requested.digest)) = pinned_kernel.digest
             )
         ) IS NOT TRUE"
    )
}
